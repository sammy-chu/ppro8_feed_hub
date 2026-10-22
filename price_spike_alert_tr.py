"""
短时价格急升/急跌检测 (Price Spike Alert · Redis TOS 逐笔实时版)
============================================================

数据来源: Redis  ppro8:tos:{symbol}  Stream (逐笔成交, 由 ppro8_feed_hub 写入)
    字段: price / size / ts / market_time / condition / tick / mmid / side / bid / ask
    与 tos_trades_writer.py / tos_bar_feed.py 同源, 纯读 Redis, 不碰 PPro8。

核心模型 (第一版实现 4 个指标):
    1. 5秒收益率   ret = (当前价 - 5秒前价) / 5秒前价
    2. Volume Burst  = 当前5秒成交量 / 过去60秒的平均5秒成交量
    3. Delta Ratio   = (BuyVol - SellVol) / (BuyVol + SellVol)   当前5秒窗口
    4. Trade Burst   = 当前5秒成交笔数 / 过去60秒的平均5秒成交笔数

主动买卖判定 (逐笔归类):
    side='B'/'S' 优先 -> 否则 price>=ask 记买, price<=bid 记卖 ->
    否则用中间价 mid 比较 -> 再否则用 tick 'U'/'D' -> 都没有则中性(不计入delta)

急涨 UP_SPIKE:   ret > +ret_th  AND vol_burst > vb_th AND delta_ratio > +dr_th AND trade_burst > tb_th
急跌 DOWN_SPIKE: ret < -ret_th  AND vol_burst > vb_th AND delta_ratio < -dr_th AND trade_burst > tb_th

Spike Score (0~100, 记录用, 权重 40/25/25/10):
    40% Price Move + 25% Volume Burst + 25% Delta + 10% Trade Burst
    每个分量按"触发阈值的2倍=满分"线性归一(delta_ratio 本身已是0~1)。
    <50 正常 / 50-70 异常 / 70-85 急涨跌 / >85 极端

用法:
    python price_spike_alert_tr.py --file TR.txt
    python price_spike_alert_tr.py --file TR.txt --ret-threshold 0.005 --vol-burst 3 \
        --delta-ratio 0.7 --trade-burst 2 --interval 1

依赖:
    pip install redis psycopg2-binary
    需 ppro8_feed_hub.py 正在运行, Redis/PostgreSQL 可达。
"""

import os, sys, time, signal, logging, argparse, threading
from collections import defaultdict, deque
from datetime import datetime, date

try:
    import psycopg2, psycopg2.extras
except ImportError:
    print("错误: pip install psycopg2-binary")
    sys.exit(1)

try:
    import redis
except ImportError:
    print("错误: pip install redis")
    sys.exit(1)

# ══════════════════════════════════════════════
# 参数
# ══════════════════════════════════════════════
p = argparse.ArgumentParser(description='短时价格急升/急跌检测(逐笔实时)')
p.add_argument('--file', type=str, required=True, help='白名单')
p.add_argument('--interval', type=float, default=1.0, help='轮询间隔秒(需 < 窗口, 默认1s)')
p.add_argument('--window-secs', type=float, default=5.0, help='短时窗口秒(默认5)')
p.add_argument('--baseline-secs', type=float, default=60.0, help='基线窗口秒(默认60)')
p.add_argument('--ret-threshold', type=float, default=0.005, help='5秒涨跌幅阈值(默认0.005=0.5%%)')
p.add_argument('--vol-burst', type=float, default=3.0, help='Volume Burst 阈值(默认3)')
p.add_argument('--trade-burst', type=float, default=2.0, help='Trade Burst 阈值(默认2)')
p.add_argument('--delta-ratio', type=float, default=0.7, help='Delta Ratio 阈值(默认0.7)')
p.add_argument('--min-window-trades', type=int, default=3, help='当前窗口最少成交笔数(防噪)')
p.add_argument('--min-baseline-trades', type=int, default=5, help='基线最少成交笔数(否则burst无意义)')
p.add_argument('--cooldown-secs', type=float, default=15.0, help='同股票再次告警的冷却秒数')
p.add_argument('--truncate-on-start', action='store_true', help='启动时清空表')
p.add_argument('--market-open-hour', type=int, default=14, help='开盘小时(本地时间>=该值才检测)')
# Redis
p.add_argument('--redis-host', type=str, default=os.getenv('REDIS_HOST', '127.0.0.1'))
p.add_argument('--redis-port', type=int, default=int(os.getenv('REDIS_PORT', '6379')))
p.add_argument('--redis-db', type=int, default=0)
p.add_argument('--redis-password', type=str, default=os.getenv('REDIS_PASSWORD', None))
p.add_argument('--key-prefix', type=str, default='ppro8', help='Redis key 前缀')
p.add_argument('--batch-size', type=int, default=500, help='单次 pipeline XRANGE 的股票数')
p.add_argument('--xrange-count', type=int, default=5000, help='单只单次 XRANGE 最多条数')
args = p.parse_args()

PFX = args.key_prefix
RETENTION = args.window_secs + args.baseline_secs + 10.0   # 保留多久的逐笔
N_WIN = args.baseline_secs / args.window_secs              # 基线里有多少个"窗口"

DB_CONFIG = {
    'host': os.getenv('DB_HOST', 'localhost'),
    'port': int(os.getenv('DB_PORT', '5432')),
    'dbname': os.getenv('DB_NAME', 'ppro8_market_data'),
    'user': os.getenv('DB_USER', 'postgres'),
    'password': os.getenv('DB_PASSWORD', 'postgres'),
    'connect_timeout': 10
}

logging.basicConfig(level=logging.INFO, stream=sys.stdout,
                    format='%(asctime)s [%(threadName)s] [%(levelname)s] %(message)s')
logger = logging.getLogger('price_spike_alert')

_stop = threading.Event()
def _sig(s, _f):
    logger.info("收到退出信号")
    _stop.set()
signal.signal(signal.SIGINT, _sig)
signal.signal(signal.SIGTERM, _sig)

# ══════════════════════════════════════════════
# DB
# ══════════════════════════════════════════════
_conn = None
_db_lock = threading.Lock()

def get_db_conn():
    global _conn
    with _db_lock:
        if _conn is not None:
            try:
                if not _conn.closed:
                    with _conn.cursor() as c: c.execute('SELECT 1')
                    return _conn
            except Exception:
                try: _conn.close()
                except Exception: pass
                _conn = None
        try:
            _conn = psycopg2.connect(**DB_CONFIG)
            _conn.autocommit = False
            logger.info("DB 连接成功: %s/%s", DB_CONFIG['host'], DB_CONFIG['dbname'])
            return _conn
        except Exception as e:
            logger.error("DB 连接失败: %s", e)
            return None

CREATE_SQL = """
CREATE SCHEMA IF NOT EXISTS market_data;
CREATE TABLE IF NOT EXISTS market_data.price_spike_alert_tr (
    symbol TEXT NOT NULL,
    trade_date DATE NOT NULL,
    spike_time TIMESTAMPTZ NOT NULL,
    spike_type TEXT NOT NULL,
    last_price NUMERIC, ref_price NUMERIC, ret_pct NUMERIC,
    window_vol BIGINT, avg_win_vol NUMERIC, vol_burst NUMERIC,
    trade_count INT, avg_win_trades NUMERIC, trade_burst NUMERIC,
    buy_vol BIGINT, sell_vol BIGINT, delta BIGINT, delta_ratio NUMERIC,
    spike_score NUMERIC,
    detected_at TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (symbol, spike_time)
);
"""

def ensure_table_exists(conn):
    with conn.cursor() as c:
        c.execute(CREATE_SQL)
    conn.commit()
    logger.info("目标表就绪: market_data.price_spike_alert_tr")

def clear_table(conn):
    with conn.cursor() as c:
        c.execute("TRUNCATE TABLE market_data.price_spike_alert_tr")
    conn.commit()
    logger.info("表已清空 (truncate-on-start)")

INSERT_SQL = """
INSERT INTO market_data.price_spike_alert_tr (
    symbol, trade_date, spike_time, spike_type,
    last_price, ref_price, ret_pct,
    window_vol, avg_win_vol, vol_burst,
    trade_count, avg_win_trades, trade_burst,
    buy_vol, sell_vol, delta, delta_ratio, spike_score
) VALUES %s
ON CONFLICT (symbol, spike_time) DO NOTHING
"""

# ══════════════════════════════════════════════
# Redis
# ══════════════════════════════════════════════
_redis_client = None
def get_redis():
    global _redis_client
    if _redis_client is None:
        _redis_client = redis.Redis(
            host=args.redis_host, port=args.redis_port, db=args.redis_db,
            password=args.redis_password, decode_responses=True,
            socket_keepalive=True,
        )
    return _redis_client

# ══════════════════════════════════════════════
# 逐笔滚动缓冲
# ══════════════════════════════════════════════
# symbol -> deque[(ts, price, size, dir)]   dir: 1=主动买 -1=主动卖 0=中性
_ticks = defaultdict(lambda: deque(maxlen=50000))
_cursor = {}                       # symbol -> 上次读到的 entry-id
_last_alert = {}                   # symbol -> 上次告警时间(冷却)
_stats = defaultdict(int)

def _init_cursor(sym):
    if sym not in _cursor:
        ms = int((time.time() - RETENTION) * 1000)
        _cursor[sym] = f"{max(ms, 0)}-0"

def _classify(price, bid, ask, side, tick):
    """逐笔主动买卖归类。"""
    if side == 'B': return 1
    if side == 'S': return -1
    if ask > 0 and price >= ask: return 1
    if bid > 0 and price <= bid: return -1
    if bid > 0 and ask > 0:
        mid = (bid + ask) / 2.0
        if price > mid: return 1
        if price < mid: return -1
    if tick == 'U': return 1
    if tick == 'D': return -1
    return 0

def poll_ticks(symbols):
    """增量读取逐笔, 追加到各股票缓冲。返回本轮有新成交的股票集合。"""
    r = get_redis()
    touched = set()
    for i in range(0, len(symbols), args.batch_size):
        chunk = symbols[i:i + args.batch_size]
        for s in chunk:
            _init_cursor(s)
        pipe = r.pipeline(transaction=False)
        for s in chunk:
            last = _cursor[s]
            start = '0' if last == '0' else f"{int(last.split('-')[0])}-{int(last.split('-')[1]) + 1}"
            pipe.xrange(f"{PFX}:tos:{s}", min=start, max='+', count=args.xrange_count)
        try:
            results = pipe.execute()
        except Exception as e:
            logger.error("读取 TOS 失败: %s", e)
            continue
        for s, entries in zip(chunk, results):
            if not entries:
                continue
            dq = _ticks[s]
            for _eid, f in entries:
                try:
                    price = float(f.get('price', 0) or 0)
                except (ValueError, TypeError):
                    continue
                if price <= 0:
                    continue
                try:
                    size = int(float(f.get('size', 0) or 0))
                except (ValueError, TypeError):
                    size = 0
                try:
                    ts = float(f.get('ts', 0) or 0)
                except (ValueError, TypeError):
                    ts = 0.0
                if ts <= 0:
                    ts = time.time()
                def _fx(k):
                    try: return float(f.get(k, 0) or 0)
                    except (ValueError, TypeError): return 0.0
                d = _classify(price, _fx('bid'), _fx('ask'),
                              (f.get('side') or '').strip().upper(),
                              (f.get('tick') or '').strip().upper())
                dq.append((ts, price, size, d))
                _stats['entries'] += 1
            _cursor[s] = entries[-1][0]
            touched.add(s)
    return touched

def _compute(sym, now):
    """计算某股票在 now 时刻的四指标特征; 数据不足返回 None。"""
    dq = _ticks[sym]
    # 清理过期
    floor = now - RETENTION
    while dq and dq[0][0] < floor:
        dq.popleft()
    if not dq:
        return None

    w_start = now - args.window_secs                 # 当前窗口 [w_start, now]
    b_start = w_start - args.baseline_secs           # 基线 [b_start, w_start)
    last_ts, last_price = dq[-1][0], dq[-1][1]
    if last_ts < w_start:                            # 当前窗口无成交
        return None

    win_vol = win_cnt = buy = sell = 0
    base_vol = base_cnt = 0
    ref_price = None
    for ts, price, size, d in dq:
        if ts < w_start:
            ref_price = price                        # 窗口起点前最近一笔 = "5秒前价"
            if b_start <= ts:
                base_vol += size
                base_cnt += 1
        else:
            win_vol += size
            win_cnt += 1
            if d > 0: buy += size
            elif d < 0: sell += size

    if ref_price is None or ref_price <= 0:
        return None
    if win_cnt < args.min_window_trades or base_cnt < args.min_baseline_trades:
        return None

    ret = (last_price - ref_price) / ref_price
    avg_win_vol = base_vol / N_WIN
    avg_win_cnt = base_cnt / N_WIN
    vol_burst = (win_vol / avg_win_vol) if avg_win_vol > 0 else 0.0
    trade_burst = (win_cnt / avg_win_cnt) if avg_win_cnt > 0 else 0.0
    denom = buy + sell
    delta = buy - sell
    delta_ratio = (delta / denom) if denom > 0 else 0.0

    return {
        'last_price': last_price, 'ref_price': ref_price, 'ret': ret,
        'win_vol': win_vol, 'avg_win_vol': avg_win_vol, 'vol_burst': vol_burst,
        'win_cnt': win_cnt, 'avg_win_cnt': avg_win_cnt, 'trade_burst': trade_burst,
        'buy': buy, 'sell': sell, 'delta': delta, 'delta_ratio': delta_ratio,
    }

def _score(m):
    """0~100 综合评分, 权重 40/25/25/10, 阈值2倍=满分。"""
    def clamp(x): return 0.0 if x < 0 else (1.0 if x > 1 else x)
    pm = clamp(abs(m['ret']) / (args.ret_threshold * 2))
    vb = clamp(m['vol_burst'] / (args.vol_burst * 2))
    dl = clamp(abs(m['delta_ratio']))
    tb = clamp(m['trade_burst'] / (args.trade_burst * 2))
    return 100.0 * (0.40 * pm + 0.25 * vb + 0.25 * dl + 0.10 * tb)

def _detect(sym, now):
    m = _compute(sym, now)
    if m is None:
        return None
    up = (m['ret'] > args.ret_threshold and m['vol_burst'] > args.vol_burst
          and m['delta_ratio'] > args.delta_ratio and m['trade_burst'] > args.trade_burst)
    down = (m['ret'] < -args.ret_threshold and m['vol_burst'] > args.vol_burst
            and m['delta_ratio'] < -args.delta_ratio and m['trade_burst'] > args.trade_burst)
    if not (up or down):
        return None
    # 冷却
    last = _last_alert.get(sym, 0.0)
    if now - last < args.cooldown_secs:
        return None
    _last_alert[sym] = now
    m['spike_type'] = 'UP_SPIKE' if up else 'DOWN_SPIKE'
    m['spike_score'] = _score(m)
    m['spike_ts'] = now
    m['symbol'] = sym
    return m

def _insert(hits):
    if not hits:
        return
    values = []
    for h in hits:
        st = datetime.fromtimestamp(h['spike_ts'])
        values.append((
            h['symbol'], st.date(), st, h['spike_type'],
            round(h['last_price'], 6), round(h['ref_price'], 6), round(h['ret'] * 100, 4),
            int(h['win_vol']), round(h['avg_win_vol'], 3), round(h['vol_burst'], 3),
            int(h['win_cnt']), round(h['avg_win_cnt'], 3), round(h['trade_burst'], 3),
            int(h['buy']), int(h['sell']), int(h['delta']), round(h['delta_ratio'], 4),
            round(h['spike_score'], 2),
        ))
    conn = get_db_conn()
    if conn is None:
        return
    try:
        with conn.cursor() as cur:
            psycopg2.extras.execute_values(cur, INSERT_SQL, values, page_size=100)
        conn.commit()
        for h in hits:
            _stats['alerts'] += 1
            logger.warning("HIT %s | %s | 5s涨跌%.2f%% 量比%.1fx 笔比%.1fx ΔR%.2f | score=%.0f | price=%.4f -> %.4f",
                           h['symbol'], h['spike_type'], h['ret'] * 100, h['vol_burst'],
                           h['trade_burst'], h['delta_ratio'], h['spike_score'],
                           h['ref_price'], h['last_price'])
    except Exception as e:
        logger.error("写入告警失败: %s", e)
        conn.rollback()

# ══════════════════════════════════════════════
# 主循环
# ══════════════════════════════════════════════
def load_symbols():
    if not os.path.exists(args.file):
        logger.error("白名单文件不存在: %s", args.file)
        sys.exit(1)
    for enc in ('utf-8-sig', 'utf-8', 'gbk'):
        try:
            with open(args.file, 'r', encoding=enc) as f:
                syms = [line.strip().split(',')[0].strip().upper()
                        for line in f if line.strip() and not line.startswith('#')]
            logger.info("白名单: %s  %d 只", args.file, len(syms))
            return syms
        except UnicodeDecodeError:
            continue
    logger.error("无法识别白名单文件编码: %s", args.file)
    sys.exit(1)

def market_open() -> bool:
    return datetime.now().hour >= args.market_open_hour

def _heartbeat():
    while not _stop.is_set():
        _stop.wait(30)
        if not _stop.is_set():
            logger.info("心跳: 累计逐笔%d 触发%d", _stats['entries'], _stats['alerts'])

def scan_once(symbols):
    touched = poll_ticks(symbols)
    now = time.time()
    hits = []
    for sym in touched:                # 只评估本轮有新成交的股票(新spike必来自新tick)
        h = _detect(sym, now)
        if h:
            hits.append(h)
    _insert(hits)

def main():
    conn = get_db_conn()
    if conn is None: sys.exit(1)
    try:
        ensure_table_exists(conn)
    except Exception as e:
        logger.error("建表失败: %s", e)
        sys.exit(1)
    if args.truncate_on_start:
        clear_table(conn)

    symbols = load_symbols()

    try:
        get_redis().ping()
        logger.info("Redis 连接成功: %s:%d/%d  前缀=%s",
                    args.redis_host, args.redis_port, args.redis_db, PFX)
    except Exception as e:
        logger.error("Redis 连接失败: %s", e)
        sys.exit(1)
    try:
        hb = get_redis().get(f"{PFX}:hub:heartbeat")
        if hb is not None and (time.time() - float(hb)) < 30:
            logger.info("检测到 ppro8_feed_hub 心跳正常")
        else:
            logger.warning("未检测到 ppro8_feed_hub 心跳, 逐笔数据可能为空或已过期")
    except Exception:
        pass

    # 启动回补: 先拉一轮历史逐笔建立基线(不产生告警, 因为冷却/窗口尚未形成足够上下文)
    poll_ticks(symbols)
    logger.info("逐笔回补完成: 累计%d条", _stats['entries'])

    threading.Thread(target=_heartbeat, daemon=True, name='HB').start()
    logger.info("启动: 窗口%.0fs 基线%.0fs | ret>%.2f%% vb>%.1f dr>%.2f tb>%.1f | %.1fs一轮 (数据源 ppro8:tos)",
                args.window_secs, args.baseline_secs, args.ret_threshold * 100,
                args.vol_burst, args.delta_ratio, args.trade_burst, args.interval)

    while not _stop.is_set():
        t0 = time.monotonic()
        if market_open():
            try: scan_once(symbols)
            except Exception as e: logger.error("scan_once 异常: %s", e)
        _stop.wait(max(0.0, args.interval - (time.monotonic() - t0)))

    logger.info("已停止。")

if __name__ == '__main__':
    main()
