"""
尾盘 5 分钟 K 线全量落库 (Tail Bar Writer · Redis TOS 逐笔, 收盘前全量快照)
============================================================================
在 BIST 连续竞价收盘前 5 分钟, 白名单所有股票的每根分钟 K 线全部落库,
计算完整指标并标注是否创当日新高。筛选交给前端 SQL。

数据源: Redis ppro8:tos:{sym} (主) + ppro8:l1 + ppro8:l2 (可选)
        纯读 Redis, 不碰 PPro8 (注册资源由 ppro8_feed_hub 独占)。

时间基准: 分钟分桶与尾盘窗口一律用 TOS 的 market_time('HH:MM:SS.fff', 交易所
        本地时间), 零时区换算。缺失时回退本地墙钟经 --tz 换算, 并计数。

核心逻辑:
  逐笔 → 分钟 K 线聚合 → 全指标计算 → 落库 market_data.tail_bar_tr。
  不做任何门槛过滤, 不告警, 不写 Redis 存活态。
  旧表 market_data.tail_rally_alert_tr 保留历史数据, 不再写入。

前端筛选 SQL (可再按评分/涨跌幅/量比等组合排序):
  SELECT symbol, bar_time, bar_status, bar_open, bar_high, bar_low, bar_last,
         bar_vol, bar_cnt, bar_vwap, bar_ret_pct, body_ratio, upper_shadow_pct,
         lower_shadow_pct, above_vwap_pct, vol_mult, vol_rate_mult, big_lot_ratio,
         win_ret_pct, win_vol, win_cnt, delta_ratio, is_new_high, new_high_vol,
         new_high_vol_ratio, spread_pct, bid_size, ask_size, l2_ask_wall, score
  FROM market_data.tail_bar_tr
  WHERE bar_time >= NOW() - INTERVAL '5 minutes'
    AND bar_status = 'OPEN'
    AND bar_ret_pct >= 3.0        -- 要求涨幅 >= 3%
    AND vol_mult >= 2.0           -- 要求量比 >= 2x
    AND score >= 60               -- 综合评分 >= 60
  ORDER BY score DESC;
"""
import os, sys, time, signal, logging, argparse, threading
from collections import defaultdict, deque
from datetime import datetime, date, timedelta, timezone

try:
    from zoneinfo import ZoneInfo
except ImportError:
    print("需要 Python 3.9+ 的 zoneinfo"); sys.exit(1)

try:
    import psycopg2, psycopg2.extras
except ImportError:
    print("错误: pip install psycopg2-binary"); sys.exit(1)

try:
    import redis
except ImportError:
    print("错误: pip install redis"); sys.exit(1)

# ══════════════════════════════════════════════
# 参数
# ══════════════════════════════════════════════
p = argparse.ArgumentParser(description='尾盘 5 分钟 K 线全量落库(逐笔, 收盘前全量快照)')
p.add_argument('--file', type=str, required=True, help='白名单')
p.add_argument('--interval', type=float, default=1.0, help='轮询间隔秒(默认1)')
# ── 尾盘时段 ──
p.add_argument('--tz', type=str, default='Europe/Istanbul', help='市场本地时区(仅 market_time 缺失时用)')
p.add_argument('--session-close', type=str, default='18:00', help='连续竞价收盘 HH:MM(交易所时间)')
p.add_argument('--tail-start-min', type=float, default=10.0, help='收盘前多少分钟开始落库(默认5)')
p.add_argument('--tail-grace-min', type=float, default=5.0, help='收盘后宽限分钟(容忍时钟/延迟)')
p.add_argument('--print-thresholds', action='store_true', help='打印全部生效参数后继续')
# Redis
p.add_argument('--redis-host', type=str, default=os.getenv('REDIS_HOST', '127.0.0.1'))
p.add_argument('--redis-port', type=int, default=int(os.getenv('REDIS_PORT', '6379')))
p.add_argument('--redis-db', type=int, default=0)
p.add_argument('--redis-password', type=str, default=os.getenv('REDIS_PASSWORD', None))
p.add_argument('--key-prefix', type=str, default='ppro8', help='Redis key 前缀')
# ── 短窗与分钟基线 ──
p.add_argument('--window-secs', type=float, default=10.0, help='短窗秒(默认10)')
p.add_argument('--baseline-mins', type=int, default=20, help='分钟均量基线根数(默认20)')
p.add_argument('--min-baseline-mins', type=int, default=5, help='基线最少已收线分钟数, 不足则量指标置 NULL')
p.add_argument('--big-lot', type=int, default=2000, help='大单单笔股数门槛(用于 big_lot_ratio)')
p.add_argument('--replay-today', action='store_true', help='从流头回放当日全部逐笔(调试)')
p.add_argument('--debug-symbol', type=str, default=None, help='每轮打印该股 bar-so-far 快照')
p.add_argument('--batch-size', type=int, default=500)
p.add_argument('--xrange-count', type=int, default=5000)
# ── 目标表 ──
p.add_argument('--table', type=str, default='market_data.tail_bar_tr',
               help='目标表(含schema)')
# ── 评分归一化基准(不再过滤任何行) ──
p.add_argument('--bar-ret-th', type=float, default=0.05,
               help='评分用: 当根涨幅的满分基准(2倍=满分), 不再过滤')
p.add_argument('--vol-rate-mult', type=float, default=2.0,
               help='评分用: 量速率倍数的满分基准(2倍=满分), 不再过滤')
p.add_argument('--min-window-trades', type=int, default=3,
               help='短窗少于该笔数时 delta_ratio 置 NULL')
# ── 落库 / 输出 ──
p.add_argument('--truncate-on-start', action='store_true')
p.add_argument('--dry-run', action='store_true', help='不建表不写库, 只打日志')
# ── L1/L2 盘口增强 ──
p.add_argument('--use-l1', dest='use_l1', action='store_true', default=True)
p.add_argument('--no-use-l1', dest='use_l1', action='store_false')
p.add_argument('--l1-batch', type=int, default=200, help='L1 分批 pipeline 每批数(默认200)')
p.add_argument('--use-l2', action='store_true', help='读 L2 算卖墙(只记录+评分, 不设门槛)')
p.add_argument('--l2-wall-levels', type=int, default=3, help='现价上方取几档算卖墙')
args = p.parse_args()

PFX = args.key_prefix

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
logger = logging.getLogger('tail_bar_writer')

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

TABLE = args.table
CREATE_SQL = f"""
CREATE SCHEMA IF NOT EXISTS {TABLE.split('.')[0]};
CREATE TABLE IF NOT EXISTS {TABLE} (
    symbol       TEXT        NOT NULL,
    trade_date   DATE        NOT NULL,
    bar_time     TIMESTAMPTZ NOT NULL,   -- 分钟起点(交易所时间)
    bar_status   TEXT        NOT NULL,   -- OPEN(未收线) / CLOSED(已收线)
    -- K 线
    bar_open  NUMERIC, bar_high NUMERIC, bar_low NUMERIC, bar_last NUMERIC,
    bar_vol   BIGINT,  bar_cnt  INT,     bar_vwap NUMERIC, elapsed_secs NUMERIC,
    -- 形态
    bar_ret_pct       NUMERIC,   -- (last-open)/open x100
    body_ratio        NUMERIC,   -- |last-open| / (high-low)
    upper_shadow_pct  NUMERIC,   -- (high-max(open,last))/open x100
    lower_shadow_pct  NUMERIC,   -- (open-low)/open x100
    above_vwap_pct    NUMERIC,   -- (last-vwap)/vwap x100
    -- 量
    base_min_vol   NUMERIC,      -- 前 N 个有成交分钟的均量
    n_base         INT,
    vol_mult       NUMERIC,      -- bar_vol / base_min_vol
    vol_rate_mult  NUMERIC,      -- 按已过秒数折算后的量倍数
    big_lot_ratio  NUMERIC,      -- 单笔 >= --big-lot 的量占比
    -- 主动买卖(短窗, CLOSED 行为 NULL)
    win_ret_pct NUMERIC, win_vol BIGINT, win_cnt INT, delta_ratio NUMERIC,
    -- 新高标注
    hod_prev            NUMERIC,   -- 该分钟之前的当日最高价
    is_new_high         BOOLEAN,   -- bar_high > hod_prev
    new_high_vol        BIGINT,    -- 站上 hod_prev 的累计成交量
    new_high_vol_ratio  NUMERIC,   -- 上者 / bar_vol
    -- 盘口
    spread_pct NUMERIC, bid_size NUMERIC, ask_size NUMERIC, l2_ask_wall NUMERIC,
    score      NUMERIC,            -- 综合分, 供前端排序
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (symbol, bar_time)
);
CREATE INDEX IF NOT EXISTS idx_tail_bar_scan
    ON {TABLE} (trade_date, bar_time DESC, bar_ret_pct DESC);
CREATE INDEX IF NOT EXISTS idx_tail_bar_newhigh
    ON {TABLE} (trade_date, is_new_high, vol_mult DESC);
"""

_COLS = """symbol, trade_date, bar_time, bar_status,
    bar_open, bar_high, bar_low, bar_last, bar_vol, bar_cnt, bar_vwap, elapsed_secs,
    bar_ret_pct, body_ratio, upper_shadow_pct, lower_shadow_pct, above_vwap_pct,
    base_min_vol, n_base, vol_mult, vol_rate_mult, big_lot_ratio,
    win_ret_pct, win_vol, win_cnt, delta_ratio,
    hod_prev, is_new_high, new_high_vol, new_high_vol_ratio,
    spread_pct, bid_size, ask_size, l2_ask_wall, score"""

# 无条件覆盖: OPEN 行被后续 OPEN 刷新, 最终被 CLOSED 定格
_UPDATE_SET = ",\n    ".join(
    f"{c} = EXCLUDED.{c}" for c in
    [x.strip() for x in _COLS.replace('\n', '').split(',')]
    if c not in ('symbol', 'trade_date', 'bar_time')
)

INSERT_SQL = f"""
INSERT INTO {TABLE} ({_COLS}) VALUES %s
ON CONFLICT (symbol, bar_time) DO UPDATE SET
    {_UPDATE_SET},
    updated_at = NOW()
"""

def ensure_table_exists(conn):
    with conn.cursor() as c:
        c.execute(CREATE_SQL)
    conn.commit()
    logger.info("目标表就绪: %s", TABLE)

def clear_table(conn):
    with conn.cursor() as c:
        c.execute(f"TRUNCATE TABLE {TABLE}")
    conn.commit()
    logger.info("表已清空 (truncate-on-start): %s", TABLE)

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
# 尾盘时段门 (交易所时间, 零时区风险)
# ══════════════════════════════════════════════
TZ = ZoneInfo(args.tz)

def _hhmm_to_secs(s: str) -> int:
    h, m = s.strip().split(':')
    return int(h) * 3600 + int(m) * 60

CLOSE_SECS = _hhmm_to_secs(args.session_close)
TAIL_FROM  = CLOSE_SECS - args.tail_start_min * 60.0
TAIL_TO    = CLOSE_SECS + args.tail_grace_min * 60.0

_mt_fallback = [0]      # market_time 缺失、回落本地时钟的次数

def parse_mt_secs(mt: str) -> float:
    """'HH:MM:SS.fff' -> 日内秒数(0~86400)。失败返回 -1.0。
    移植自 cm_market_recorder._parse_market_time_to_order。"""
    if not mt:
        return -1.0
    try:
        parts = mt.split('.')
        tp = parts[0].split(':')
        if len(tp) < 3:
            return -1.0
        s = int(tp[0]) * 3600 + int(tp[1]) * 60 + int(tp[2])
        if len(parts) > 1 and parts[1]:
            s += float('0.' + parts[1])
        return float(s)
    except (ValueError, TypeError, IndexError):
        return -1.0

def local_mkt_secs(now_ts: float) -> float:
    """本地 epoch -> 市场本地时间的日内秒数(仅 market_time 缺失时用)。"""
    d = datetime.fromtimestamp(now_ts, TZ)
    return d.hour * 3600 + d.minute * 60 + d.second + d.microsecond / 1e6

def market_secs(mt_secs: float, now_ts: float) -> float:
    """统一取交易所日内秒数：market_time 优先，缺失回退墙钟并计数。"""
    if mt_secs >= 0:
        return mt_secs
    _mt_fallback[0] += 1
    return local_mkt_secs(now_ts)

def in_tail_window(mt_secs: float, now_ts: float) -> bool:
    return TAIL_FROM <= market_secs(mt_secs, now_ts) <= TAIL_TO

# ══════════════════════════════════════════════
# 逐笔缓冲 + 分钟聚合
# ══════════════════════════════════════════════
# 逐笔 deque 只留短窗(TICK_RETENTION), 分钟基线走独立的 _minbars:
# price_spike 的 maxlen=50000 撑不住 20 分钟 x 高频股(PASEU 一分钟就 1000 笔)。
TICK_RETENTION = args.window_secs + 90.0

_ticks   = defaultdict(lambda: deque(maxlen=20000))   # (ts, mt, price, size, dir)
_minbars = defaultdict(lambda: deque(maxlen=args.baseline_mins + 5))
_cur     = {}          # sym -> 当根 dict(未收线)
_hod     = {}          # sym -> 当日最高价(仅已收线分钟, 不含当根)
_day     = {}          # sym -> 当前交易日(跨日重置)
_cursor  = {}
_prev_price = {}
_just_closed = deque()  # [(sym, bar_dict), ...] 刚收线等待落库的 K 线

def init_cursors(symbols):
    """--replay-today 时从流头读; 否则回补 TICK_RETENTION + 基线分钟数。
    刻意不用 tr_alert_engine 的 xrevrange 定位流末尾式 —— 重启后无基线,
    尾盘场景不可接受。"""
    lookback = TICK_RETENTION + (args.baseline_mins + 1) * 60.0
    for s in symbols:
        if s in _cursor:
            continue
        _cursor[s] = '0' if args.replay_today else \
                     f"{max(int((time.time() - lookback) * 1000), 0)}-0"

def _classify(price, bid, ask, side, tick, prev_price):
    """逐笔主动买卖。side 在 PPro8 TOS 中永远为空, 实际靠 hub 附带的
    成交瞬间 bid/ask; 都缺失时最后退化为 tick rule(离线 CSV 场景)。"""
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
    if prev_price > 0:                      # tick rule 兜底
        if price > prev_price: return 1
        if price < prev_price: return -1
    return 0

def _new_bar(minute, price, size, d, hod_prev):
    return {'minute': minute, 'o': price, 'h': price, 'l': price, 'c': price,
            'vol': size, 'cnt': 1, 'notional': price * size,
            'buy': size if d > 0 else 0, 'sell': size if d < 0 else 0,
            'big_vol': size if size >= args.big_lot else 0,
            'hod_prev': hod_prev,
            'nh_vol': size if (hod_prev > 0 and price > hod_prev) else 0,
            'mt_last': None}

def _close_bar(sym):
    """把当根推进 _minbars 并更新 HOD。同时将原始 bar dict 记入 _just_closed 供落库。"""
    b = _cur.get(sym)
    if b is None:
        return
    _just_closed.append((sym, dict(b)))  # 深拷贝, 避免后续 cur 复用
    _minbars[sym].append(b)
    _cur.pop(sym, None)
    _hod[sym] = max(_hod.get(sym, 0.0), b['h'])

def on_tick(sym, ts, mt, price, size, d):
    """单笔入账。纯内存, 无 I/O, 可被离线 runner 直接调用。"""
    # 跨日重置 (仅真正跨日才清; 首次 tick _day 无记录时不清 _hod)
    td = date.fromtimestamp(ts)
    prev_day = _day.get(sym)
    if prev_day is not None and prev_day != td:
        _minbars[sym].clear(); _ticks[sym].clear()
        _cur.pop(sym, None); _hod.pop(sym, None)
    _day[sym] = td

    minute = int(market_secs(mt, ts) // 60)
    b = _cur.get(sym)
    if b is None:
        _cur[sym] = b = _new_bar(minute, price, size, d, _hod.get(sym, 0.0))
    elif minute > b['minute']:
        _close_bar(sym)
        _cur[sym] = b = _new_bar(minute, price, size, d, _hod.get(sym, 0.0))
    elif minute < b['minute']:
        _stats['late'] += 1                 # 迟到 tick, 丢弃
        return
    else:
        b['h'] = max(b['h'], price); b['l'] = min(b['l'], price)
        b['c'] = price; b['vol'] += size; b['cnt'] += 1
        b['notional'] += price * size
        if d > 0: b['buy'] += size
        elif d < 0: b['sell'] += size
        if size >= args.big_lot: b['big_vol'] += size
        if b['hod_prev'] > 0 and price > b['hod_prev']:
            b['nh_vol'] += size
    b['mt_last'] = market_secs(mt, ts)

    dq = _ticks[sym]
    dq.append((ts, mt, price, size, d))
    floor = ts - TICK_RETENTION
    while dq and dq[0][0] < floor:
        dq.popleft()

def poll_ticks(symbols):
    r = get_redis()
    touched = set()
    for i in range(0, len(symbols), args.batch_size):
        chunk = symbols[i:i + args.batch_size]
        pipe = r.pipeline(transaction=False)
        for s in chunk:
            last = _cursor[s]
            pipe.xrange(f"{PFX}:tos:{s}",
                        min=('0' if last == '0' else f"{int(last.split('-')[0])}-{int(last.split('-')[1]) + 1}"),
                        max='+', count=args.xrange_count)
        try:
            results = pipe.execute()
        except Exception as e:
            logger.error("读取 TOS 失败: %s", e); continue
        for s, entries in zip(chunk, results):
            if not entries: continue
            for _eid, f in entries:
                def _fx(k):
                    try: return float(f.get(k, 0) or 0)
                    except (ValueError, TypeError): return 0.0
                price = _fx('price')
                if price <= 0: continue
                size = int(_fx('size'))
                ts = _fx('ts') or time.time()
                mt = parse_mt_secs((f.get('market_time') or '').strip())
                d = _classify(price, _fx('bid'), _fx('ask'),
                              (f.get('side') or '').strip().upper(),
                              (f.get('tick') or '').strip().upper(),
                              _prev_price.get(s, 0.0))
                _prev_price[s] = price
                on_tick(s, ts, mt, price, size, d)
                _stats['entries'] += 1
            _cursor[s] = entries[-1][0]
            touched.add(s)
    return touched

def _bar_metrics(b):
    """从 bar dict 计算派生指标。未收线/已收线通用。无成交返回 None。"""
    if b is None or b['vol'] <= 0:
        return None
    elapsed = max((b['mt_last'] or 0.0) - b['minute'] * 60.0, 1.0)
    rng = b['h'] - b['l']
    vwap = b['notional'] / b['vol']
    o = b['o']
    out = {
        'minute': b['minute'], 'mt_last': b['mt_last'], 'elapsed': elapsed,
        'open': o, 'high': b['h'], 'low': b['l'], 'last': b['c'],
        'vol': b['vol'], 'cnt': b['cnt'], 'vwap': vwap,
        'bar_ret':      (b['c'] - o) / o if o > 0 else 0.0,
        'body_ratio':   (abs(b['c'] - o) / rng) if rng > 0 else 0.0,
        'upper_shadow': ((b['h'] - max(o, b['c'])) / o) if o > 0 else 0.0,
        'lower_shadow': ((o - b['l']) / o) if o > 0 else 0.0,
        'above_vwap':   ((b['c'] - vwap) / vwap) if vwap > 0 else 0.0,
        'big_lot_ratio': (b['big_vol'] / b['vol']) if b['vol'] > 0 else 0.0,
    }
    hod = b.get('hod_prev', 0.0)
    out['hod_prev'] = hod if hod > 0 else None
    out['is_new_high'] = (b['h'] > hod) if hod > 0 else None
    out['nh_vol'] = b.get('nh_vol', 0)
    out['nh_vol_ratio'] = (b['nh_vol'] / b['vol']) if b['vol'] > 0 else 0.0
    return out

def compute_bar_so_far(sym, now_ts):
    """保持原签名, 供既有测试与 _print_debug 用。"""
    return _bar_metrics(_cur.get(sym))

def compute_baseline(sym, skip_last: int = 0):
    """前 N 个有成交分钟的均量。不足 --min-baseline-mins 返回 None(上层置NULL)。
    skip_last: 排除末尾几根(给 CLOSED 行用, 避免把自己算进基线)。"""
    mb = list(_minbars[sym])
    if skip_last:
        mb = mb[:-skip_last] if skip_last < len(mb) else []
    if len(mb) < args.min_baseline_mins:
        return None
    recent = mb[-args.baseline_mins:]
    return {'base_min_vol': sum(x['vol'] for x in recent) / len(recent),
            'base_min_cnt': sum(x['cnt'] for x in recent) / len(recent),
            'n_base': len(recent)}

def compute_burst(sym, now_ts):
    """短窗指标。笔数不足时 delta_ratio 置 None(而非算成 ±1.0)。"""
    dq = _ticks[sym]
    if not dq:
        return None
    w_start = dq[-1][0] - args.window_secs
    ref = None; buy = sell = cnt = 0; vol = 0
    for ts, mt, price, size, d in dq:
        if ts < w_start:
            ref = price
        else:
            cnt += 1; vol += size
            if d > 0: buy += size
            elif d < 0: sell += size
    last = dq[-1][2]
    if ref is None or ref <= 0:
        ref = dq[0][2]
    denom = buy + sell
    dr = None
    if cnt >= args.min_window_trades and denom > 0:
        dr = (buy - sell) / denom
    return {'win_ret': (last - ref) / ref if ref > 0 else 0.0,
            'win_vol': vol, 'win_cnt': cnt, 'delta_ratio': dr}

def snapshot(sym, now_ts, l1=None, l2=None, bar_raw=None, status='OPEN'):
    """全指标快照。不做任何门槛过滤。
    唯一的返回 None 条件: 该分钟无成交 / 不在尾盘窗口。"""
    if bar_raw is None:
        bar_raw = _cur.get(sym)
    bar = _bar_metrics(bar_raw)
    if bar is None:
        return None
    if not in_tail_window(bar['mt_last'], now_ts):
        return None
    base = compute_baseline(sym, skip_last=1 if status == 'CLOSED' else 0)
    if base:
        bar['vol_mult'] = bar['vol'] / base['base_min_vol']
        bar['vol_rate_mult'] = (bar['vol'] / bar['elapsed'] * 60.0) / base['base_min_vol']
    else:
        bar['vol_mult'] = bar['vol_rate_mult'] = None
    # 短窗是"实时"概念, CLOSED 行的 _ticks 已混入下一分钟, 置空
    burst = compute_burst(sym, now_ts) if status == 'OPEN' else None
    return {'symbol': sym, 'now_ts': now_ts, 'status': status,
            'bar': bar, 'burst': burst, 'base': base,
            'l1': l1 or {}, 'l2': l2 or {},
            'score': score(bar, burst)}

def score(bar, burst):
    """0~100, 供前端排序。权重 40 涨幅 / 25 量速率 / 15 delta / 10 实体 / 10 新高。
    阈值参数只做归一化基准, 不参与过滤。缺失分量按 0 计。"""
    c = lambda x: 0.0 if x is None or x < 0 else (1.0 if x > 1 else x)
    return 100.0 * (
        0.40 * c(bar['bar_ret'] / (args.bar_ret_th * 2)) +
        0.25 * c((bar.get('vol_rate_mult') or 0.0) / (args.vol_rate_mult * 2)) +
        0.15 * c(abs((burst or {}).get('delta_ratio') or 0.0)) +
        0.10 * c(bar['body_ratio']) +
        0.10 * (1.0 if bar.get('is_new_high') else 0.0))

# ══════════════════════════════════════════════
# L1/L2 盘口 (只记录+评分, 不进硬门槛)
# ══════════════════════════════════════════════
def poll_l1(symbols):
    """分批 pipeline HGETALL ppro8:l1:{sym}。单批失败静默降级不影响其他批。
    --l1-batch 控制每批数(默认200)。无报价时 spread_pct 为 None(非 0)。"""
    if not args.use_l1 or not symbols:
        return {}
    out = {}
    r = get_redis()
    for i in range(0, len(symbols), args.l1_batch):
        chunk = symbols[i:i + args.l1_batch]
        try:
            pipe = r.pipeline(transaction=False)
            for s in chunk:
                pipe.hgetall(f"{PFX}:l1:{s}")
            results = pipe.execute()
            for s, raw in zip(chunk, results):
                if not raw:
                    continue
                def _fx(k):
                    try: return float(raw.get(k, 0) or 0)
                    except (ValueError, TypeError): return 0.0
                bid, ask = _fx('bid'), _fx('ask')
                spread = ((ask - bid) / ((ask + bid) / 2)) if bid > 0 and ask > 0 else None
                out[s] = {'bid': bid, 'ask': ask,
                          'bid_size': _fx('bid_size'), 'ask_size': _fx('ask_size'),
                          'spread_pct': spread}
        except Exception as e:
            logger.error("读取 L1 批失败(降级 %d 只): %s", len(chunk), e)
    return out

def poll_l2_wall(symbols, last_prices):
    """现价上方 N 档累计卖压。value 格式 'volume,seq,localtime,markettime[,recv]'
    (实测 4 段, 无 recv), 只取第 1 段; field 格式 '{price:.6f}|{mmid}'。失败静默降级。"""
    if not args.use_l2 or not symbols:
        return {}
    try:
        r = get_redis(); pipe = r.pipeline(transaction=False)
        for s in symbols:
            pipe.hgetall(f"{PFX}:l2:{s}:asks")
        out = {}
        for s, raw in zip(symbols, pipe.execute()):
            if not raw:
                continue
            lv = []
            for field, val in raw.items():
                try:
                    price = float(field.split('|')[0])
                    vol = int(val.split(',')[0])
                except (ValueError, IndexError):
                    continue
                if vol > 0 and price >= last_prices.get(s, 0.0):
                    lv.append((price, vol))
            lv.sort()
            out[s] = {'l2_ask_wall': sum(v for _p, v in lv[:args.l2_wall_levels])}
        return out
    except Exception as e:
        logger.error("读取 L2 失败(降级): %s", e)
        return {}

# ══════════════════════════════════════════════
# 落库
# ══════════════════════════════════════════════
def _bar_time_utc(h):
    """当根分钟起点(交易所日内秒数) -> tz-aware datetime。
    bar['minute'] 基于 market_secs(交易所时间), 用 now_ts 的 Istanbul 日期拼当天 00:00。"""
    d = datetime.fromtimestamp(h['now_ts'], TZ)
    base = datetime(d.year, d.month, d.day, tzinfo=TZ)
    return base + timedelta(seconds=h['bar']['minute'] * 60.0)

def _row_tuple(h):
    b, base = h['bar'], (h['base'] or {})
    u  = h['burst'] or {}
    l1 = h['l1']; l2 = h['l2']
    r6 = lambda x: None if x is None else round(x, 6)
    r4 = lambda x: None if x is None else round(x, 4)
    td = datetime.fromtimestamp(h['now_ts'], TZ).date()
    return (
        h['symbol'], td, _bar_time_utc(h), h['status'],
        r6(b['open']), r6(b['high']), r6(b['low']), r6(b['last']),
        int(b['vol']), int(b['cnt']), r6(b['vwap']), round(b['elapsed'], 2),
        r4(b['bar_ret'] * 100), r4(b['body_ratio']),
        r4(b['upper_shadow'] * 100), r4(b['lower_shadow'] * 100),
        r4(b['above_vwap'] * 100),
        None if not base else round(base['base_min_vol'], 2),
        None if not base else int(base['n_base']),
        r4(b.get('vol_mult')), r4(b.get('vol_rate_mult')), r4(b['big_lot_ratio']),
        r4(u.get('win_ret') * 100) if u.get('win_ret') is not None else None,
        None if u.get('win_vol') is None else int(u['win_vol']),
        None if u.get('win_cnt') is None else int(u['win_cnt']),
        r4(u.get('delta_ratio')),
        r6(b.get('hod_prev')), b.get('is_new_high'),
        None if b.get('nh_vol') is None else int(b['nh_vol']),
        r4(b.get('nh_vol_ratio')),
        r6(l1.get('spread_pct')), r4(l1.get('bid_size')), r4(l1.get('ask_size')),
        r4(l2.get('l2_ask_wall')), round(h['score'], 2),
    )

def _upsert(rows):
    if not rows:
        return
    if args.dry_run:
        for h in rows: _log_row(h)
        return
    values = [_row_tuple(h) for h in rows]
    conn = get_db_conn()
    if conn is None:
        return
    try:
        with conn.cursor() as cur:
            psycopg2.extras.execute_values(cur, INSERT_SQL, values, page_size=200)
        conn.commit()
        _stats['rows'] += len(values)
    except Exception as e:
        logger.error("写入 K 线失败: %s", e)
        conn.rollback()

def _log_row(h):
    b = h['bar']
    logger.info("[dry] %s %s %s O=%.4f C=%.4f %+.2f%% vol=%d(%sx) score=%.0f",
                h['symbol'], _minute_hhmm(b['minute']), h['status'],
                b['open'], b['last'], b['bar_ret'] * 100, b['vol'],
                'NA' if b.get('vol_mult') is None else f"{b['vol_mult']:.1f}",
                h['score'])

def _minute_hhmm(minute: int) -> str:
    minute = minute % (24 * 60)
    return f"{minute // 60:02d}:{minute % 60:02d}"

def _print_debug(sym):
    """每轮打印该股 bar-so-far 快照(DoD 验证用)。"""
    b = compute_bar_so_far(sym, time.time())
    base = compute_baseline(sym)
    if b is None:
        logger.info("[debug] %s: 无当根数据", sym)
        return
    line = (f"[debug] {sym} 分钟{_minute_hhmm(b['minute'])} "
            f"O={b['open']:.2f} H={b['high']:.2f} L={b['low']:.2f} C={b['last']:.2f} "
            f"Vol={b['vol']} Cnt={b['cnt']} VWAP={b['vwap']:.2f} "
            f"elapsed={b['elapsed']:.1f}s HOD={_hod.get(sym, 0.0):.2f}")
    if base:
        line += f" base_min_vol={base['base_min_vol']:.0f}"
    logger.info(line)

# ══════════════════════════════════════════════
# 统计与心跳
# ══════════════════════════════════════════════
_stats = defaultdict(int)

def _heartbeat():
    while not _stop.is_set():
        _stop.wait(30)
        if not _stop.is_set():
            logger.info("心跳: 逐笔%d 落库%d 迟到%d mt回退%d",
                        _stats['entries'], _stats['rows'],
                        _stats['late'], _mt_fallback[0])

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

def scan_once(symbols):
    touched = poll_ticks(symbols)
    if not touched:
        return
    now = time.time()
    syms = sorted(touched)
    l1m = poll_l1(syms)
    l2m = poll_l2_wall(syms, {s: _cur[s]['c'] for s in syms if s in _cur})
    rows = []
    # 先落 CLOSED 行(定格, 覆盖同 PK 的 OPEN 行)
    while _just_closed:
        s, bar_raw = _just_closed.popleft()
        h = snapshot(s, now, l1=l1m.get(s), l2=l2m.get(s), bar_raw=bar_raw, status='CLOSED')
        if h:
            rows.append(h)
    # 再落 OPEN 行(实时快照)
    for s in syms:
        h = snapshot(s, now, l1=l1m.get(s), l2=l2m.get(s))
        if h:
            rows.append(h)
    _upsert(rows)

def main():
    conn = get_db_conn()
    if conn is None: sys.exit(1)
    if not args.dry_run:
        try:
            ensure_table_exists(conn)
        except Exception as e:
            logger.error("建表失败: %s", e)
            sys.exit(1)
        if args.truncate_on_start:
            clear_table(conn)
    symbols = load_symbols()
    init_cursors(symbols)
    try:
        get_redis().ping()
    except Exception as e:
        logger.error("Redis 连接失败: %s", e); sys.exit(1)
    try:
        hb = get_redis().get(f"{PFX}:hub:heartbeat")
        if hb is None or (time.time() - float(hb)) >= 30:
            logger.warning("未检测到 ppro8_feed_hub 心跳, 逐笔数据可能为空或已过期")
    except Exception:
        logger.warning("心跳读取异常, 视为未检测到")
    if args.print_thresholds:
        logger.info("当前生效阈值:")
        for k, v in sorted(vars(args).items()):
            if 'password' not in k:
                logger.info("  %-22s = %s", k, v)
    # 启动回补: 先拉一轮历史逐笔建立分钟基线
    poll_ticks(symbols)
    logger.info("逐笔回补完成: 累计%d条", _stats['entries'])
    threading.Thread(target=_heartbeat, daemon=True, name='HB').start()
    logger.info("启动: 尾盘窗口 %s ~ %s (收盘 %s) | 短窗%.0fs 基线%d分钟 | %.1fs一轮%s",
                _secs_to_hhmm(TAIL_FROM), _secs_to_hhmm(TAIL_TO),
                args.session_close, args.window_secs, args.baseline_mins, args.interval,
                " [DRY-RUN]" if args.dry_run else "")
    while not _stop.is_set():
        t0 = time.monotonic()
        try:
            scan_once(symbols)
            if args.debug_symbol:
                _print_debug(args.debug_symbol)
            logger.info("尾盘窗口内=%s (交易所时间 %s)",
                        in_tail_window(-1.0, time.time()),
                        datetime.now(TZ).strftime('%H:%M:%S'))
        except Exception as e:
            logger.error("scan 异常: %s", e)
        _stop.wait(max(0.0, args.interval - (time.monotonic() - t0)))

def _secs_to_hhmm(s: float) -> str:
    s = int(s) % 86400
    return f"{s // 3600:02d}:{s % 3600 // 60:02d}"

if __name__ == '__main__':
    main()
