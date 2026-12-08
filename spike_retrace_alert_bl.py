"""
急涨急跌回撤实时检测 (Spike Retrace Alert · Redis TOS 逐笔)
============================================================
数据源: Redis ppro8:tos:{symbol} Stream (逐笔成交, 由 ppro8_feed_hub 写入)
        只用 price / size / ts, 纯读 Redis, 不碰 PPro8。

模型 (两阶段, 逐笔事件驱动):
  触发窗 --trigger-secs 5s 滑动窗, 同窗同步判定:
      窗内 Σsize >= --min-vol (300)  且  high - low >= --move-abs (0.05)
      start_price = 窗口起点前最近一笔成交价 (无则回退窗内首笔)
      up_move = high - start_price ; down_move = start_price - low
      取较大者定方向: up -> 锚点=high ; down -> 锚点=low
  监管期 --watch-secs 3s (自确认时刻硬截止, 锚点更新不重置计时):
      锚点 = 运行极值 = max(触发窗极值, 监管期新极值), 逐笔更新
      门槛 = |锚点 - start_price| * --retrace-ratio (1/3)
      up: 锚点 - 现价 >= 门槛 -> 命中 ; down: 现价 - 锚点 >= 门槛 -> 命中
      超时未达标 -> 不预警
  命中后不设冷却 (--cooldown-secs 默认 0), 下一笔即可重新触发。

与既有程序的分工:
  price_spike_alert_tr : 5s 窗急涨急跌脉冲(相对收益率+量比+delta), 无回撤概念
  vol_down_alert_tr    : 1分钟收线后的影线回撤, 延迟 >=63s
  本程序               : 秒级"急涨急跌 -> 监管期回撤"两阶段, 绝对价差门槛

用法:
    python spike_retrace_alert_bl.py --file BL.txt
    python spike_retrace_alert_bl.py --file BL.txt --min-vol 300 --move-abs 0.05 \
        --trigger-secs 5 --watch-secs 3 --interval 1
"""
import os, sys, time, signal, logging, argparse, threading
from collections import defaultdict, deque
from datetime import datetime

try:
    import psycopg2, psycopg2.extras
except ImportError:
    print("错误: pip install psycopg2-binary"); sys.exit(1)
try:
    import redis
except ImportError:
    print("错误: pip install redis"); sys.exit(1)

p = argparse.ArgumentParser(description='急涨急跌回撤实时检测(逐笔)')
p.add_argument('--file', type=str, default=os.path.join(os.path.dirname(os.path.abspath(__file__)), 'BL.txt'), help='BL股票白名单 (默认脚本目录下的 BL.txt)')
p.add_argument('--interval', type=float, default=1.0, help='轮询间隔秒(默认1)')
# ── 检测参数 ──
p.add_argument('--trigger-secs', type=float, default=5.0, help='触发窗秒(默认5)')
p.add_argument('--watch-secs', type=float, default=3.0, help='监管期秒(默认3)')
p.add_argument('--min-vol', type=int, default=300, help='触发窗累计成交量门槛(默认300)')
p.add_argument('--move-abs', type=float, default=0.05, help='触发窗价格波动绝对值门槛(默认0.05)')
p.add_argument('--retrace-ratio', type=float, default=1.0/3, help='回撤门槛/定向幅度(默认1/3)')
p.add_argument('--cooldown-secs', type=float, default=0.0, help='命中后冷却秒(默认0=不冷却)')
p.add_argument('--rearm-secs', type=float, default=0.0, help='监管期失败后静默秒(默认0)')
p.add_argument('--market-open-hour', type=int, default=0, help='开始检测的本地小时 (默认0=全天检测)')
# ── 运维 ──
p.add_argument('--truncate-on-start', action='store_true', help='启动时清空表')
p.add_argument('--dry-run', action='store_true', help='不写库, 只打日志')
p.add_argument('--debug-symbol', type=str, default=None, help='每轮打印该股窗口快照')
p.add_argument('--print-thresholds', action='store_true', help='启动打印全部生效阈值')
# ── Redis ──
p.add_argument('--redis-host', type=str, default=os.getenv('REDIS_HOST', '127.0.0.1'))
p.add_argument('--redis-port', type=int, default=int(os.getenv('REDIS_PORT', '6379')))
p.add_argument('--redis-db', type=int, default=0)
p.add_argument('--redis-password', type=str, default=os.getenv('REDIS_PASSWORD', None))
p.add_argument('--key-prefix', type=str, default='ppro8')
p.add_argument('--batch-size', type=int, default=500)
p.add_argument('--xrange-count', type=int, default=5000)
args = p.parse_args()

PFX = args.key_prefix
RETENTION = args.trigger_secs + args.watch_secs + 5.0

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
logger = logging.getLogger('spike_retrace_alert_bl')

_stop = threading.Event()
def _sig(s, _f):
    logger.info("收到退出信号"); _stop.set()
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
CREATE TABLE IF NOT EXISTS market_data.spike_retrace_alert_bl (
    symbol TEXT NOT NULL,
    trade_date DATE NOT NULL,
    spike_time TIMESTAMPTZ NOT NULL,
    alert_time TIMESTAMPTZ NOT NULL,
    direction TEXT NOT NULL,
    win_start_price NUMERIC, win_high NUMERIC, win_low NUMERIC,
    win_range NUMERIC, win_vol BIGINT, win_trades INT,
    anchor_price NUMERIC, alert_price NUMERIC,
    move_abs NUMERIC, retrace_abs NUMERIC, retrace_th NUMERIC, retrace_ratio NUMERIC,
    watch_elapsed_secs NUMERIC,
    detected_at TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (symbol, spike_time)
);
CREATE INDEX IF NOT EXISTS idx_spike_retrace_bl_date
    ON market_data.spike_retrace_alert_bl (trade_date, alert_time DESC);
"""

def ensure_table_exists(conn):
    with conn.cursor() as c:
        c.execute(CREATE_SQL)
    conn.commit()
    logger.info("目标表就绪: market_data.spike_retrace_alert_bl")

def clear_table(conn):
    with conn.cursor() as c:
        c.execute("TRUNCATE TABLE market_data.spike_retrace_alert_bl")
    conn.commit()
    logger.info("表已清空 (truncate-on-start)")

def _print_thresholds():
    logger.info("阈值: trigger=%.1fs watch=%.1fs min_vol=%d move_abs=%.4f "
                "retrace_ratio=%.4f cooldown=%.1fs rearm=%.1fs interval=%.1fs retention=%.1fs",
                args.trigger_secs, args.watch_secs, args.min_vol, args.move_abs,
                args.retrace_ratio, args.cooldown_secs, args.rearm_secs,
                args.interval, RETENTION)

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
# 逐笔滚动缓冲 (占位)
# ══════════════════════════════════════════════
_ticks = defaultdict(lambda: deque(maxlen=50000))
_cursor = {}
_stats = defaultdict(int)
_state = {}                       # sym -> 进行中的监管期
_block_until = defaultdict(float) # sym -> 该时刻前不再评估新触发

def _init_cursor(sym):
    if sym not in _cursor:
        ms = int((time.time() - RETENTION) * 1000)
        _cursor[sym] = f"{max(ms, 0)}-0"

def _add_tick(sym, ts, price, size):
    """只入缓冲并按事件时间裁剪, 不做判定。"""
    dq = _ticks[sym]
    dq.append((ts, price, size))
    floor = ts - RETENTION
    while dq and dq[0][0] < floor:
        dq.popleft()
    return dq

def on_tick(sym, ts, price, size):
    """单笔驱动。命中返回 hit dict, 否则 None。"""
    dq = _add_tick(sym, ts, price, size)

    st = _state.get(sym)
    if st is not None:
        if ts > st['deadline']:                     # 监管期超时, 不预警
            _state.pop(sym, None)
            _stats['expired'] += 1
            _block_until[sym] = ts + args.rearm_secs
        else:
            if st['direction'] == 'up':
                if price > st['anchor']: st['anchor'] = price
                retrace = st['anchor'] - price
            else:
                if price < st['anchor']: st['anchor'] = price
                retrace = price - st['anchor']
            move = abs(st['anchor'] - st['start_price'])
            th = move * args.retrace_ratio
            if move > 0 and retrace >= th:
                _state.pop(sym, None)
                _block_until[sym] = ts + args.cooldown_secs
                _stats['hits'] += 1
                return {
                    'symbol': sym, 'spike_ts': st['spike_ts'], 'alert_ts': ts,
                    'direction': st['direction'],
                    'win_start_price': st['start_price'],
                    'win_high': st['win_high'], 'win_low': st['win_low'],
                    'win_range': st['win_range'], 'win_vol': st['win_vol'],
                    'win_trades': st['win_trades'],
                    'anchor_price': st['anchor'], 'alert_price': price,
                    'move_abs': move, 'retrace_abs': retrace, 'retrace_th': th,
                    'retrace_ratio': retrace / move,
                    'watch_elapsed_secs': ts - st['spike_ts'],
                }
            return None                              # 监管期内不评估新触发

    if ts < _block_until[sym]:
        return None
    trg = _eval_trigger(dq, ts)
    if trg is None:
        return None
    trg['spike_ts'] = ts
    trg['deadline'] = ts + args.watch_secs
    _state[sym] = trg
    _stats['triggers'] += 1
    return None

def poll_ticks(symbols, detect=True):
    """增量拉取; detect=False 时仅预热缓冲。返回命中列表。"""
    r = get_redis()
    hits = []
    for i in range(0, len(symbols), args.batch_size):
        chunk = symbols[i:i + args.batch_size]
        for s in chunk:
            _init_cursor(s)
        pipe = r.pipeline(transaction=False)
        for s in chunk:
            last = _cursor[s]
            pipe.xrange(f"{PFX}:tos:{s}", min=('0' if last == '0' else f"{int(last.split('-')[0])}-{int(last.split('-')[1]) + 1}"),
                        max='+', count=args.xrange_count)
        try:
            results = pipe.execute()
        except Exception as e:
            logger.error("读取 TOS 失败: %s", e); continue

        for s, entries in zip(chunk, results):
            if not entries:
                continue
            parsed = []
            for _eid, f in entries:
                try:
                    price = float(f.get('price', 0) or 0)
                except (ValueError, TypeError):
                    continue
                if price <= 0:
                    continue
                try: size = int(float(f.get('size', 0) or 0))
                except (ValueError, TypeError): size = 0
                try: ts = float(f.get('ts', 0) or 0)
                except (ValueError, TypeError): ts = 0.0
                if ts <= 0: ts = time.time()
                parsed.append((ts, price, size))
                _stats['entries'] += 1
            parsed.sort(key=lambda t: t[0])          # 单股内严格按事件时间重放
            for ts, price, size in parsed:
                if detect:
                    h = on_tick(s, ts, price, size)  # Step 4 实现
                    if h: hits.append(h)
                else:
                    _add_tick(s, ts, price, size)
            _cursor[s] = entries[-1][0]
    return hits

# ══════════════════════════════════════════════
# 窗口统计与调试
# ══════════════════════════════════════════════
def _window_stats(dq, now_ts):
    """(now-trigger_secs, now] 窗口聚合。窗内无成交返回 None。"""
    w_start = now_ts - args.trigger_secs
    vol = cnt = 0
    hi = lo = None
    start_price = None
    first_in_win = None
    for ts, price, size in reversed(dq):
        if ts <= w_start:
            start_price = price          # 窗口起点前最近一笔
            break
        vol += size; cnt += 1
        if hi is None or price > hi: hi = price
        if lo is None or price < lo: lo = price
        first_in_win = price
    if hi is None:
        return None
    if start_price is None:
        start_price = first_in_win       # 窗口前无成交 -> 回退窗内首笔
    return {'vol': vol, 'cnt': cnt, 'high': hi, 'low': lo, 'start_price': start_price}

def _eval_trigger(dq, now_ts):
    """触发窗判定。不满足返回 None。"""
    st = _window_stats(dq, now_ts)
    if st is None:
        return None
    if st['vol'] < args.min_vol:
        return None
    rng = st['high'] - st['low']
    if rng < args.move_abs:
        return None
    up_move = st['high'] - st['start_price']
    down_move = st['start_price'] - st['low']
    if up_move <= 0 and down_move <= 0:
        return None
    if up_move >= down_move:
        direction, anchor = 'up', st['high']
    else:
        direction, anchor = 'down', st['low']
    return {'direction': direction, 'anchor': anchor,
            'start_price': st['start_price'],
            'win_high': st['high'], 'win_low': st['low'], 'win_range': rng,
            'win_vol': st['vol'], 'win_trades': st['cnt']}

def _debug_dump(sym, now_ts):
    st = _window_stats(_ticks[sym], now_ts)
    if st is None:
        logger.info("DBG %s 窗内无成交", sym); return
    logger.info("DBG %s vol=%d cnt=%d high=%.4f low=%.4f range=%.4f start=%.4f",
                sym, st['vol'], st['cnt'], st['high'], st['low'],
                st['high'] - st['low'], st['start_price'])

# ══════════════════════════════════════════════
# 辅助函数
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
            logger.info("心跳: entries=%d triggers=%d hits=%d expired=%d",
                        _stats['entries'], _stats['triggers'],
                        _stats['hits'], _stats['expired'])

# ══════════════════════════════════════════════
# 命中落库
# ══════════════════════════════════════════════
INSERT_SQL = """
INSERT INTO market_data.spike_retrace_alert_bl (
    symbol, trade_date, spike_time, alert_time, direction,
    win_start_price, win_high, win_low, win_range, win_vol, win_trades,
    anchor_price, alert_price, move_abs, retrace_abs, retrace_th, retrace_ratio,
    watch_elapsed_secs
) VALUES %s
ON CONFLICT (symbol, spike_time) DO NOTHING
"""

def _log_hit(h):
    logger.warning("HIT %s | %s | 窗量%d 窗幅%.4f 起始%.4f 锚%.4f -> 现价%.4f | "
                   "回撤%.4f/门槛%.4f (%.1f%%) | 用时%.2fs",
                   h['symbol'], h['direction'], h['win_vol'], h['win_range'],
                   h['win_start_price'], h['anchor_price'], h['alert_price'],
                   h['retrace_abs'], h['retrace_th'], h['retrace_ratio'] * 100,
                   h['watch_elapsed_secs'])

def _insert(hits):
    if not hits:
        return
    if args.dry_run:
        for h in hits: _log_hit(h)
        return
    values = []
    for h in hits:
        st = datetime.fromtimestamp(h['spike_ts'])
        at = datetime.fromtimestamp(h['alert_ts'])
        values.append((
            h['symbol'], at.date(), st, at, h['direction'],
            round(h['win_start_price'], 6), round(h['win_high'], 6), round(h['win_low'], 6),
            round(h['win_range'], 6), int(h['win_vol']), int(h['win_trades']),
            round(h['anchor_price'], 6), round(h['alert_price'], 6),
            round(h['move_abs'], 6), round(h['retrace_abs'], 6),
            round(h['retrace_th'], 6), round(h['retrace_ratio'], 6),
            round(h['watch_elapsed_secs'], 3),
        ))
    conn = get_db_conn()
    if conn is None:
        return
    try:
        with conn.cursor() as cur:
            psycopg2.extras.execute_values(cur, INSERT_SQL, values, page_size=100)
        conn.commit()
        for h in hits: _log_hit(h)
    except Exception as e:
        logger.error("写入告警失败: %s", e)
        conn.rollback()

# ══════════════════════════════════════════════
# 主循环
# ══════════════════════════════════════════════
def scan_once(symbols):
    hits = poll_ticks(symbols, detect=True)
    if args.debug_symbol:
        _debug_dump(args.debug_symbol, time.time())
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

    if args.print_thresholds:
        _print_thresholds()

    # 预热: 先拉一轮历史逐笔建立缓冲(不判定)
    poll_ticks(symbols, detect=False)
    logger.info("逐笔预热完成: 累计%d条", _stats['entries'])

    threading.Thread(target=_heartbeat, daemon=True, name='HB').start()

    while not _stop.is_set():
        t0 = time.monotonic()
        if market_open():
            try:
                scan_once(symbols)
            except Exception as e:
                logger.error("scan_once 异常: %s", e)
        _stop.wait(max(0.0, args.interval - (time.monotonic() - t0)))

    logger.info("已停止。")

if __name__ == '__main__':
    main()
