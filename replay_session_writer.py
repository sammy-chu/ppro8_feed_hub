"""
replay_session_writer.py — 回放专用会话采集程序（Redis 消费版）

一只股票一天 = market_data.replay_session 的一行，payload = gzip(JSON)。
盘中累积到 per-symbol spool 文件，收盘一次性组装 upsert。

数据流:
    ppro8_feed_hub.py
        ↓ Redis: ppro8:tos:{sym}(Stream) / ppro8:l1:{sym} / ppro8:l2:{sym}:{bids,asks}
    本程序（只读 Redis，不碰 PPro8）
        ↓ spool/<trade_date>/<SYMBOL>.ndjson  盘中追加
        ↓ 收盘组装 → gzip → upsert
    PostgreSQL  market_data.replay_session

payload 形状与 tr_replay/session_export.py 的 build_day() 严格一致（version=1）。
"""
import os, sys, gzip, json, time, signal, logging, argparse, threading, bisect
from datetime import datetime, date, timedelta
from typing import Optional, Dict, Tuple
from collections import namedtuple

try:
    import redis
    HAS_REDIS = True
except ImportError:
    HAS_REDIS = False

try:
    import psycopg2
    HAS_PSYCOPG2 = True
except ImportError:
    HAS_PSYCOPG2 = False

try:
    from zoneinfo import ZoneInfo
except ImportError:
    print("需要 Python 3.9+ 的 zoneinfo"); sys.exit(1)

# --- 参数 ---
p = argparse.ArgumentParser(description='回放会话采集程序（Redis消费版）')
p.add_argument('--file',           type=str,   required=True, help='股票白名单 txt')
p.add_argument('--table',          type=str,   default='market_data.replay_session')
p.add_argument('--tz',             type=str,   default='Europe/Istanbul', help='市场本地时区')
p.add_argument('--session-end',    type=str,   default='18:15', help='收盘 flush 时刻 HH:MM（本地）')
p.add_argument('--sync-interval',  type=float, default=0.5,  help='从 Redis 同步 OrderBook 间隔秒')
p.add_argument('--book-interval',  type=float, default=1.0,  help='盘口快照采样间隔秒')
p.add_argument('--tos-interval',   type=float, default=0.3,  help='TOS stream 轮询间隔秒')
p.add_argument('--spool-interval', type=float, default=30.0, help='内存缓冲落 spool 间隔秒')
p.add_argument('--max-levels',     type=int,   default=10,   help='每侧保留档数')
p.add_argument('--tos-dedup',      type=str,   default='on', choices=['on', 'off', 'count'],
               help='tos 去重：on=去重并记日志 / count=只统计不删 / off=关闭')
p.add_argument('--spool-dir',      type=str,   default='spool')
p.add_argument('--checkpoint-interval', type=float, default=30.0,
               help='盘中每 N 分钟把 spool 现状 upsert 一次（0=关闭）。不删 spool，收盘 flush 仍用完整 spool 重写')
p.add_argument('--once-flush',     action='store_true', help='只做一次 flush 后退出（手工补写）')
p.add_argument('--flush-date',     type=str,   default=None, help='配合 --once-flush 指定日期')
p.add_argument('--flush-tz',       type=str,   default=None, help='解释 --session-end 的时区，默认同 --tz。跨时区市场用（如美股在北京时间触发）')
p.add_argument('--flush-offset-days', type=int, default=0, help='flush 目标 trade_date = 触发时刻 --tz 下的日期 + 本值。美股在北京 16:00 触发时应为 -1')
p.add_argument('--dry-run',        action='store_true', help='不建表不写库')
p.add_argument('--redis-host',     type=str,   default=os.getenv('REDIS_HOST', '127.0.0.1'))
p.add_argument('--redis-port',     type=int,   default=int(os.getenv('REDIS_PORT', '6379')))
p.add_argument('--redis-db',       type=int,   default=0)
p.add_argument('--redis-password', type=str,   default=os.getenv('REDIS_PASSWORD', None))
p.add_argument('--key-prefix',     type=str,   default='ppro8')
args = p.parse_args()

# --- 日志 ---
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S',
)
logger = logging.getLogger('replay_writer')

PFX    = args.key_prefix
TZ     = ZoneInfo(args.tz)
FLUSH_TZ = ZoneInfo(args.flush_tz) if args.flush_tz else TZ
BAR_MS = 60_000
_stop  = threading.Event()
_closed: set = set()    # 已 flush 完的 trade_date，之后不再累积

DB_CONFIG = {
    'host':     os.getenv('DB_HOST', 'localhost'),
    'port':     int(os.getenv('DB_PORT', '5432')),
    'dbname':   os.getenv('DB_NAME', 'ppro8_market_data'),
    'user':     os.getenv('DB_USER', 'postgres'),
    'password': os.getenv('DB_PASSWORD', 'postgres'),
    'connect_timeout': 10,
}

# ============================================================
# DDL（幂等，重复启动安全）
# ============================================================

DDL_SQL = f"""
CREATE SCHEMA IF NOT EXISTS market_data;
CREATE TABLE IF NOT EXISTS {args.table} (
    trade_date  DATE        NOT NULL,
    symbol      TEXT        NOT NULL,
    first_ms    BIGINT      NOT NULL,
    last_ms     BIGINT      NOT NULL,
    tos_count   INTEGER     NOT NULL,
    book_count  INTEGER     NOT NULL,
    bar_count   INTEGER     NOT NULL,
    payload     BYTEA       NOT NULL,
    bytes       INTEGER     NOT NULL,
    version     SMALLINT    NOT NULL DEFAULT 1,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (trade_date, symbol)
) PARTITION BY RANGE (trade_date);
CREATE INDEX IF NOT EXISTS idx_replay_session_date
    ON {args.table} (trade_date, tos_count DESC);
"""
ALTER_SQL = f"ALTER TABLE {args.table} ALTER COLUMN payload SET STORAGE EXTERNAL;"

# --- 分区自动管理 ---
def _partition_name(d: date) -> str:
    """从表名 + 年月生成分区名，如 market_data_replay_session_bl_202608"""
    tbl = args.table.replace('.', '_')
    return f"{tbl}_{d.strftime('%Y%m')}"

def _next_month_start(d: date) -> date:
    if d.month == 12:
        return date(d.year + 1, 1, 1)
    return date(d.year, d.month + 1, 1)

def _ensure_partition(conn, trade_date: date):
    """确保 trade_date 所在月份的物理分区已存在（幂等）。非分区表自动跳过。"""
    start = date(trade_date.year, trade_date.month, 1)
    end   = _next_month_start(start)
    part  = _partition_name(start)
    sql = f"""
    CREATE TABLE IF NOT EXISTS {part}
        PARTITION OF {args.table}
        FOR VALUES FROM ('{start}') TO ('{end}')
    """
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
        conn.commit()
        logger.info("分区已就绪: %s [%s, %s)", part, start, end)
    except Exception as e:
        conn.rollback()
        # 非分区表（如旧 replay_session）执行 PARTITION OF 会报错，忽略
        logger.debug("分区检查（非分区表可忽略）: %s", e)

# ============================================================
# 白名单加载（复制自 l1_quote_writer.py）
# ============================================================

def load_symbols() -> list:
    path = args.file
    if not os.path.exists(path):
        logger.error("白名单文件不存在: %s", path)
        sys.exit(1)
    for enc in ('utf-8-sig', 'utf-8', 'gbk'):
        try:
            with open(path, 'r', encoding=enc) as f:
                syms = [
                    line.strip().split(',')[0].strip().upper()
                    for line in f
                    if line.strip() and not line.startswith('#')
                ]
            logger.info("白名单: %s  %d 只", path, len(syms))
            return syms
        except UnicodeDecodeError:
            continue
    logger.error("无法识别白名单文件编码: %s", path)
    sys.exit(1)

# ============================================================
# Redis / DB 连接（模式对齐 l2_orderbook_writer.py）
# ============================================================

_redis_client: Optional['redis.Redis'] = None

def get_redis() -> Optional['redis.Redis']:
    global _redis_client
    if not HAS_REDIS:
        return None
    if _redis_client is None:
        _redis_client = redis.Redis(
            host=args.redis_host, port=args.redis_port, db=args.redis_db,
            password=args.redis_password, decode_responses=True,
        )
    return _redis_client

def check_hub_alive() -> bool:
    r = get_redis()
    if r is None:
        return False
    try:
        hb = r.get(f"{PFX}:hub:heartbeat")
        if hb is None:
            return False
        return (time.time() - float(hb)) < 30
    except Exception:
        return False

_conn = None

def get_db_conn():
    global _conn
    if _conn is None:
        _conn = psycopg2.connect(**DB_CONFIG)
    else:
        try:
            with _conn.cursor() as cur:
                cur.execute("SELECT 1")
        except Exception:
            _conn = psycopg2.connect(**DB_CONFIG)
    return _conn

# ============================================================
# L2 盘口镜像（复制自 l2_orderbook_writer.py，改动：snapshot() 的 args.max_levels 指本程序参数）
# ============================================================

class PriceLevel:
    __slots__ = ('volume', 'order_count', 'seq')

    def __init__(self, volume: int, order_count: int, seq: int):
        self.volume = volume
        self.order_count = order_count
        self.seq = seq

class SortedPriceLevels:
    """bisect 维护有序价格字典，O(logN) 插入/删除"""
    __slots__ = ('_keys', '_data')

    def __init__(self):
        self._keys: list = []
        self._data: dict = {}

    def get(self, k):
        return self._data.get(k)

    def __contains__(self, k):
        return k in self._data

    def __setitem__(self, k, v):
        if k not in self._data:
            bisect.insort(self._keys, k)
        self._data[k] = v

    def __delitem__(self, k):
        if k in self._data:
            del self._data[k]
            idx = bisect.bisect_left(self._keys, k)
            if idx < len(self._keys) and self._keys[idx] == k:
                self._keys.pop(idx)

class OrderBook:
    """
    内存 L2 订单簿，跟 l2_alert_writer_hub.py 的实现一致。
    bids: key = -price (升序存储，最优 bid 排首)
    asks: key = +price (升序，最优 ask 排首)
    snapshot()  返回聚合后的"订单簿视图"(±3%/$5内前max_levels档，按价位汇总)
    raw_dump()  返回未经过滤/截断的全部原始档位(逐 mmid 一条)
    """
    __slots__ = ('symbol', 'asks', 'bids', '_lock', 'l1_bid', 'l1_ask', 'l1_last')

    def __init__(self, symbol: str):
        self.symbol   = symbol
        self.asks     = SortedPriceLevels()
        self.bids     = SortedPriceLevels()
        self._lock    = threading.Lock()
        self.l1_bid   = 0.0
        self.l1_ask   = 0.0
        self.l1_last  = 0.0

    def update_l1(self, bid=None, ask=None, last=None):
        with self._lock:
            if bid  is not None: self.l1_bid  = bid
            if ask  is not None: self.l1_ask  = ask
            if last is not None: self.l1_last = last

    def replace_l2_side(self, side: str, levels: Dict[str, Tuple[int, int]]):
        """用 Redis 快照整体替换某一侧簿子(bids 或 asks)。"""
        new_book = SortedPriceLevels()
        for field, (volume, seq) in levels.items():
            try:
                price_s, mmid = field.split('|', 1)
                price = float(price_s)
            except ValueError:
                continue
            if volume <= 0:
                continue
            sk = price if side == 'A' else -price
            if sk not in new_book:
                new_book[sk] = {}
            new_book.get(sk)[mmid] = PriceLevel(volume, 1, seq)
        with self._lock:
            if side == 'A':
                self.asks = new_book
            else:
                self.bids = new_book

    def snapshot(self) -> Tuple[list, list]:
        """订单簿聚合视图: 以L1中间价为锚点，±3%/$5内取前max_levels档，每档汇总所有mmid的总量。"""
        MAX_SP = 0.03; MAX_ABS = 5.0
        N = args.max_levels
        with self._lock:
            if self.l1_bid > 0 and self.l1_ask > 0:
                anchor = (self.l1_bid + self.l1_ask) / 2
            elif self.l1_last > 0:
                anchor = self.l1_last
            else:
                anchor = 0.0

            if anchor <= 0:
                return [], []

            off = min(anchor * MAX_SP, MAX_ABS)
            lo, hi = anchor - off, anchor + off
            l1b, l1a = self.l1_bid, self.l1_ask
            bids, asks = [], []

            for k in self.bids._keys:
                p = -k
                if p > l1b > 0:
                    _l2_filtered[0] += 1        # S9: 只统计不丢弃(暂)
                    continue
                if p >= hi: continue
                if p <= lo: break
                md = self.bids.get(k)
                if not md: continue
                mm = {m: pl.volume for m, pl in md.items()}
                bids.append([p, sum(mm.values()), mm])
                if len(bids) >= N: break

            for k in self.asks._keys:
                p = k
                if p <= lo: continue
                if p >= hi: break
                if l1a > 0 and p < l1a:
                    _l2_filtered[1] += 1        # S9: 只统计不丢弃(暂)
                    continue
                md = self.asks.get(k)
                if not md: continue
                mm = {m: pl.volume for m, pl in md.items()}
                asks.append([p, sum(mm.values()), mm])
                if len(asks) >= N: break

            return bids, asks

# --- 全局 OrderBook 仓库 ---
_books: Dict[str, OrderBook] = {}
_books_lock = threading.Lock()

def _get_book(symbol: str) -> OrderBook:
    b = _books.get(symbol)
    if b:
        return b
    with _books_lock:
        if symbol not in _books:
            _books[symbol] = OrderBook(symbol)
        return _books[symbol]

# --- L2 解析与同步（复制自 l2_orderbook_writer.py） ---

def _parse_l2_hash(raw: dict):
    """{field: "volume,seq,localtime,markettime,recv"} → ({field:(volume,seq)}, max_recv_ms)
    第 3/4 段是 PPro8 协议时间字符串，非 epoch，不参与计算；第 5 段是 hub 收包 epoch。"""
    out, max_recv = {}, 0
    for field, val in raw.items():
        try:
            parts = val.split(',')
            vol = int(parts[0])
            seq = int(parts[1]) if len(parts) > 1 else 0
            out[field] = (vol, seq)
            if len(parts) > 4 and parts[4]:
                max_recv = max(max_recv, _to_ms(parts[4]))
        except (ValueError, AttributeError, IndexError):
            continue
    return out, max_recv

def _sync_one_batch(r: 'redis.Redis', symbols: list):
    """一次 pipeline 批量拉取这批股票的 l1 + l2:bids + l2:asks，同步进本地 OrderBook。"""
    pipe = r.pipeline(transaction=False)
    for sym in symbols:
        pipe.hgetall(f"{PFX}:l1:{sym}")
        pipe.hgetall(f"{PFX}:l2:{sym}:bids")
        pipe.hgetall(f"{PFX}:l2:{sym}:asks")
    results = pipe.execute()

    for i, sym in enumerate(symbols):
        l1_raw, bids_raw, asks_raw = results[i * 3], results[i * 3 + 1], results[i * 3 + 2]
        book = _get_book(sym)

        if l1_raw:
            def _f(k):
                v = l1_raw.get(k)
                try: return float(v) if v else None
                except (ValueError, TypeError): return None
            book.update_l1(bid=_f('bid'), ask=_f('ask'), last=_f('last'))
            _maybe_append_l1(sym, l1_raw)           # S6: L1 变化采样

        # 无条件替换: hgetall 对不存在的 key 返回 {}, 空 dict 让 replace_l2_side
        # 构造空 new_book 整体替换 → 该侧正确清空 (夜盘单侧全撤不留幽灵档)
        bids_lv, bids_recv = _parse_l2_hash(bids_raw or {})
        asks_lv, asks_recv = _parse_l2_hash(asks_raw or {})
        book.replace_l2_side('B', bids_lv)
        book.replace_l2_side('A', asks_lv)
        # S8: book 快照 ts 优先用 hub 收包时刻(第5段), 两侧取较新者;
        #     为 0 时(旧数据无第5段)回落 S2 的读取时刻
        _book_ts[sym] = max(bids_recv, asks_recv) or int(time.time() * 1000)

def _sync_from_redis_loop(symbols: list):
    """后台线程：定时把 Redis 里 hub 写入的最新快照同步进本地 OrderBook。"""
    r = get_redis()
    if r is None:
        logger.error("Redis 未连接，无法同步行情数据")
        return
    BATCH = 200
    logger.info("Redis 同步线程启动，间隔 %.1fs，每批 %d 只", args.sync_interval, BATCH)
    while not _stop.is_set():
        t0 = time.monotonic()
        try:
            for i in range(0, len(symbols), BATCH):
                if _stop.is_set():
                    break
                _sync_one_batch(r, symbols[i:i + BATCH])
        except Exception as e:
            logger.error("[Redis同步] 失败: %s", e)
        elapsed = time.monotonic() - t0
        _stop.wait(max(0.0, args.sync_interval - elapsed))

# ============================================================
# 盘口采样 + L1 采样
# ============================================================

_book_sig: Dict[str, tuple] = {}     # symbol -> 上一张快照签名
_l1_last: Dict[str, tuple] = {}
_l1_ts_fallback = [0]                # hub ts 缺失、回落本地时钟的次数
_book_ts: Dict[str, int] = {}        # symbol -> 该只最近一次从 Redis 读到快照的时刻(ms)
_l2_filtered = [0, 0]                # S9: [bid侧被L1硬过滤档数, ask侧被L1硬过滤档数]

def _book_sample_loop(symbols):
    """S5: 每 --book-interval 秒对每股 snapshot()，整张去重后写入 spool。"""
    stat_sampled = stat_kept = 0
    loop_n = 0
    while not _stop.is_set():
        t0 = time.monotonic()
        for sym in symbols:
            bids, asks = _get_book(sym).snapshot()
            ts = _book_ts.get(sym) or int(time.time() * 1000)   # S2: 该只的读取时刻
            if not bids and not asks:
                continue                       # 无锚点，不落
            stat_sampled += 1
            sig = (tuple((p, v) for p, v, _mm in bids),
                   tuple((p, v) for p, v, _mm in asks))
            if _book_sig.get(sym) == sig:
                continue                       # 整张未变，整张丢弃
            _book_sig[sym] = sig
            stat_kept += 1
            for lv, (price, vol, mm) in enumerate(bids, start=1):
                _buf_append(sym, 'b', [ts, 'bid', lv, price, vol, mm])
            for lv, (price, vol, mm) in enumerate(asks, start=1):
                _buf_append(sym, 'b', [ts, 'ask', lv, price, vol, mm])
        loop_n += 1
        if loop_n % 60 == 0:           # 每 60 轮≈每分钟打一次
            logger.info("[book] 采样 %d 张 / 落盘 %d 张 / 去重率 %.1f%%",
                        stat_sampled, stat_kept,
                        100.0 * (1 - stat_kept / stat_sampled) if stat_sampled else 0)
            logger.info("[book] L1 硬过滤 %d bid 档 / %d ask 档",
                        _l2_filtered[0], _l2_filtered[1])
            if _l1_ts_fallback[0]:
                logger.warning("[l1] ts 回落本地时钟 %d 次", _l1_ts_fallback[0])
        _stop.wait(max(0.0, args.book_interval - (time.monotonic() - t0)))

def _maybe_append_l1(sym: str, l1_raw: dict):
    """S6: L1 变化才落，缺失写 null 不写 0。在 _sync_one_batch 里顺路调用。"""
    def _f(k):
        v = l1_raw.get(k)
        try:
            return float(v) if v not in (None, '') else None
        except (ValueError, TypeError):
            return None
    bid, ask = _f('bid'), _f('ask')
    if bid is None and ask is None:
        return
    bsz, asz = _f('bid_size'), _f('ask_size')
    cur = (bid, ask, bsz, asz)
    if _l1_last.get(sym) == cur:
        return                        # 未变不落
    _l1_last[sym] = cur
    ts_raw = l1_raw.get('ts')
    ts = None
    if ts_raw:
        try:
            ts = _to_ms(ts_raw)          # hub 写的 epoch 秒，统一参考系
        except (ValueError, TypeError):
            ts = None
    if ts is None:
        ts = int(time.time() * 1000)     # 兜底：不静默降级，计数以便发现
        _l1_ts_fallback[0] += 1
    _buf_append(sym, 'l', [ts, bid, ask, bsz, asz,
                           (l1_raw.get('market_time') or '').strip()])

# ============================================================
# TOS Stream 消费
# ============================================================

def _to_ms(v) -> int:
    """ts 单位兜底：10 位=秒，13 位=毫秒。S0 已确认 ts 是秒级（10位+小数）。"""
    n = float(v)
    return int(n * 1000) if n < 1e11 else int(n)

_TOS_SIDE = {'B': 'B', 'S': 'S', 'BUY': 'B', 'SELL': 'S'}

def _norm_tos_side(v) -> str:
    if not v:
        return ''
    return _TOS_SIDE.get(str(v).strip().upper(), str(v).strip().upper())

def _derive_side(price: float, bid: float, ask: float) -> str:
    """PPro8 的 TOS 消息没有 Side 字段，用成交价与成交瞬间的 L1 报价推导。
    price>=ask → 主动买(B)；price<=bid → 主动卖(S)；落在价差内 → 未知('')。"""
    if ask > 0 and price >= ask:
        return 'B'
    if bid > 0 and price <= bid:
        return 'S'
    return ''

def _tos_row(f: dict):
    """构造一行 tos spool 记录，脏值返回 None。
    前四位 [ts, price, size, side] 顺序固定，新字段只能追加在尾部。"""
    try:
        ts    = _to_ms(f['ts'])
        price = float(f['price'])
        size  = int(float(f['size']))
    except (KeyError, ValueError, TypeError):
        return None

    def _fl(k):
        try:
            v = float(f.get(k) or 0)
            return v if v > 0 else None
        except (ValueError, TypeError):
            return None

    bid, ask = _fl('bid'), _fl('ask')
    side = _norm_tos_side(f.get('side')) or _derive_side(price, bid or 0.0, ask or 0.0)
    return [ts, price, size, side, bid, ask,
            (f.get('mmid')        or '').strip(),
            (f.get('condition')   or '').strip(),
            (f.get('market_time') or '').strip(),
            (f.get('src')         or '').strip()]   # src 在 Step 6 才由 hub 写入

_tos_cursor: Dict[str, str] = {}     # symbol -> last stream id

# --- TOS 游标持久化: 重启从断点续读, 不回读 stream 残留历史 ---
_CURSOR_FILE = '.tos_cursor.json'

def _cursor_path(td: date) -> str:
    d = os.path.join(args.spool_dir, td.isoformat())
    os.makedirs(d, exist_ok=True)
    return os.path.join(d, _CURSOR_FILE)

def _load_cursor(td: date) -> dict:
    try:
        with open(_cursor_path(td), 'r', encoding='utf-8') as f:
            c = json.load(f)
            return c if isinstance(c, dict) else {}
    except (OSError, ValueError):
        return {}                       # 首次运行或文件损坏：从 '0' 起

def _save_cursor(td: date, cur: dict):
    p = _cursor_path(td)
    tmp = p + '.tmp'
    try:
        with open(tmp, 'w', encoding='utf-8') as f:
            json.dump(cur, f)
        os.replace(tmp, p)              # 原子替换，避免崩溃留半个文件
    except OSError as e:
        logger.error("[TOS] 游标保存失败: %s", e)

def _tos_read_loop(symbols):
    r = get_redis()
    keys = {f"{PFX}:tos:{s}": s for s in symbols}
    td = _current_trade_date()
    saved = _load_cursor(td)
    for k in keys:
        _tos_cursor[k] = saved.get(k, '0')
    n_resumed = sum(1 for k in keys if _tos_cursor[k] != '0')
    logger.info("[TOS] 游标载入：%d/%d 只从断点续读", n_resumed, len(keys))
    loop_n = 0
    while not _stop.is_set():
        t0 = time.monotonic()
        try:
            streams = {k: _tos_cursor[k] for k in keys}
            resp = r.xread(streams, count=500, block=200)
            total = 0
            for key, entries in (resp or []):
                sym = keys[key]
                for entry_id, f in entries:
                    _tos_cursor[key] = entry_id
                    row = _tos_row(f)
                    if row is None:
                        continue                       # 脏值跳过，不中断
                    _buf_append(sym, 't', row)         # S4 实现
                    total += 1
            # 单轮读到上限告警
            if resp and any(len(entries) == 500 for _, entries in resp):
                logger.warning("[TOS] 单轮达到 500 上限，可能滞后")
            loop_n += 1
            if loop_n % 100 == 0:
                logger.info("[TOS] 循环 #%d, 本轮 %d 条", loop_n, total)
                _save_cursor(td, dict(_tos_cursor))      # S5: 定期持久化游标
        except Exception as e:
            logger.error("[TOS] 读取失败: %s", e)
        _stop.wait(max(0.0, args.tos_interval - (time.monotonic() - t0)))
    _save_cursor(td, dict(_tos_cursor))     # S5: 退出前保存一次

# ============================================================
# Spool 缓冲落盘层
# ============================================================

_buf: Dict[str, list] = {}
_buf_lock = threading.Lock()

def _buf_append(sym: str, tag: str, row: list):
    with _buf_lock:
        _buf.setdefault(sym, []).append([tag] + row)

def _spool_path(trade_date: date, sym: str) -> str:
    d = os.path.join(args.spool_dir, trade_date.isoformat())
    os.makedirs(d, exist_ok=True)
    return os.path.join(d, f"{sym}.ndjson")

def _spool_flush(trade_date: date) -> int:
    """把内存缓冲写进各自 spool 文件。每股 open 一次，追加后立即关闭。"""
    global _buf                      # 必须声明，否则 `_buf = {}` 只创建局部变量
    if trade_date in _closed:
        with _buf_lock:
            n = sum(len(v) for v in _buf.values()); _buf = {}
        if n:
            logger.warning("[spool] %s 已 flush，丢弃收盘后 %d 行", trade_date, n)
        return 0
    with _buf_lock:
        pending = _buf               # 整体换出：不能先绑别名再 clear
        _buf = {}
    pending = {k: v for k, v in pending.items() if v}
    n = 0
    for sym, rows in pending.items():
        try:
            with open(_spool_path(trade_date, sym), 'a', encoding='utf-8') as f:
                for row in rows:
                    f.write(json.dumps(row, ensure_ascii=False,
                                       separators=(',', ':')) + '\n')
            n += len(rows)
        except Exception as e:
            logger.error("[spool] 写入失败 %s: %s（%d 行丢弃）", sym, e, len(rows))
    return n

def _spool_loop():
    while not _stop.is_set():
        _stop.wait(args.spool_interval)
        td = _current_trade_date()
        n = _spool_flush(td)
        logger.info("[spool] 落盘 %d 行", n)

def check_orphan_spool():
    """前一天的 spool 还在 → 上次收盘 upsert 没成功。告警，不静默删。"""
    if not os.path.isdir(args.spool_dir):
        return
    today = _current_trade_date().isoformat()
    for name in sorted(os.listdir(args.spool_dir)):
        if name < today:
            logger.warning("发现遗留 spool 目录 %s —— 上次收盘可能未成功入库，"
                           "可用 --once-flush --flush-date %s 手工补写", name, name)

# ============================================================
# Bars 现算（纯函数，不依赖 IO）
# ============================================================

def _bars_from_tos(trows):
    """从 tos 行现算 1m K线（口径同 ReplayAggregator：ms 分钟界、pv/volume 出 vwap）。
    trows: [(ts_ms, price, size, side), ...] 已按 ts 升序。

    ⚠️ 按【连续段】分组，不是按 key 聚合 —— 输入必须严格 ts 升序，
       否则同一分钟会被切成多根 bar。调用方负责排序。"""
    out, cur = [], None
    for ts, price, size, _side in trows:
        k = (ts // BAR_MS) * BAR_MS
        p, s = float(price), int(size)
        if cur is None or cur["time"] != k:
            if cur:
                out.append(cur)
            cur = {"time": k, "open": p, "high": p, "low": p, "close": p,
                   "volume": 0, "trade_count": 0, "_pv": 0.0}
        cur["high"] = max(cur["high"], p)
        cur["low"]  = min(cur["low"], p)
        cur["close"] = p
        cur["volume"] += s
        cur["trade_count"] += 1
        cur["_pv"] += p * s
    if cur:
        out.append(cur)
    for b in out:
        pv = b.pop("_pv")
        v  = b["volume"]
        b["vwap"] = (pv / v) if v else None
    return out

# ============================================================
# Flush 组装 + gzip + UPSERT
# ============================================================

UPSERT_SQL = f"""
INSERT INTO {args.table}
    (trade_date, symbol, first_ms, last_ms, tos_count, book_count, bar_count,
     payload, bytes, version, updated_at)
VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,NOW())
ON CONFLICT (trade_date, symbol) DO UPDATE SET
    first_ms   = EXCLUDED.first_ms,
    last_ms    = EXCLUDED.last_ms,
    tos_count  = EXCLUDED.tos_count,
    book_count = EXCLUDED.book_count,
    bar_count  = EXCLUDED.bar_count,
    payload    = EXCLUDED.payload,
    bytes      = EXCLUDED.bytes,
    version    = EXCLUDED.version,
    updated_at = NOW()
"""

def _read_spool(path):
    tos, l1, book = [], [], []
    with open(path, 'r', encoding='utf-8-sig') as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                r = json.loads(line)
            except ValueError:
                continue                       # 半行（崩溃残留）跳过
            tag = r[0]
            if   tag == 't': tos.append(r[1:])
            elif tag == 'b': book.append(r[1:])
            elif tag == 'l': l1.append(r[1:])
    return tos, l1, book

def _dedup_tos(rows: list):
    """按 (ts, price, size, mmid, condition) 去重，返回 (去重后列表, 重复数)。
    rows 必须已按 ts 排序。刻意不含 src —— 双写者产生的重复正是要消除的目标。"""
    out, seen, dup = [], set(), 0
    for r in rows:
        key = (r[0], r[1], r[2],
               r[6] if len(r) > 6 else '',
               r[7] if len(r) > 7 else '')
        if key in seen:
            dup += 1
            continue
        seen.add(key)
        out.append(r)
    return out, dup

def build_payload(sym: str, trade_date: date, path: str):
    """返回 (payload_gz, meta) 或 None（无成交则不建行）。"""
    tos, l1, book = _read_spool(path)
    if not tos:
        return None                            # 没有成交 = 不可回放，不占一行
    tos.sort(key=lambda r: r[0])               # ❗ _bars_from_tos 的前提
    if args.tos_dedup != 'off':
        deduped, dup = _dedup_tos(tos)
        if dup:
            rate = 100.0 * dup / len(tos)
            logger.info("[dedup] %s 重复 %d/%d (%.1f%%)%s",
                        sym, dup, len(tos), rate,
                        "" if args.tos_dedup == 'on' else " [仅统计]")
            # 约 50% 说明是两个写入者成对重复；远低于此要警惕误删真实成交
            if rate > 45.0:
                logger.warning("[dedup] %s 去重率 %.1f%%，疑似双写入者", sym, rate)
        if args.tos_dedup == 'on':
            tos = deduped
    bars = _bars_from_tos([(r[0], r[1], r[2], r[3]) for r in tos])
    payload = {
        "symbol":   sym,
        "day":      trade_date.isoformat(),
        "first_ms": tos[0][0],
        "last_ms":  tos[-1][0],
        "tos":      tos,
        "l1":       l1,
        "book":     book,
        "bars":     bars,
    }
    raw = json.dumps(payload, ensure_ascii=False, separators=(',', ':'))
    gz  = gzip.compress(raw.encode('utf-8'), compresslevel=6)
    meta = {
        'first_ms':   payload['first_ms'],
        'last_ms':    payload['last_ms'],
        'tos_count':  len(tos),
        'book_count': len({r[0] for r in book}),   # 去重后【快照张数】，不是展开行数
        'bar_count':  len(bars),
        'bytes':      len(gz),
    }
    return gz, meta

def flush_day(trade_date: date, symbols=None, remove_spool: bool = True) -> tuple:
    """逐股组装并 upsert。

    每股独立提交：commit 成功才删 spool。旧版按 50 只批量提交，任一只失败时
    rollback 会连带回滚已经删掉 spool 的前几十只，造成静默丢数据。

    remove_spool=False 用于盘中 checkpoint：只 upsert 不删文件，
    收盘时仍会用完整 spool 重写一次（UPSERT 幂等，覆盖即修正）。

    symbols=None 时回落到全目录（--once-flush 补写老数据用）。
    常规调用必须传白名单，否则多市场实例会互相 flush。"""
    _spool_flush(trade_date)                  # 先把内存缓冲落盘（顺带创建目录）

    d = os.path.join(args.spool_dir, trade_date.isoformat())
    if not os.path.isdir(d):
        logger.warning("无 spool 目录: %s（本轮无数据）", d)
        return 0, 0

    conn = None
    if not args.dry_run:
        conn = get_db_conn()
        if conn is None:
            logger.error("DB 不可用，放弃写入 —— spool 已保留，"
                         "稍后用 --once-flush --flush-date %s 补写", trade_date)
            return 0, 0
        _ensure_partition(conn, trade_date)   # 确保目标月份分区已存在

    tag = 'flush' if remove_spool else 'checkpoint'
    all_files = sorted(f for f in os.listdir(d) if f.endswith('.ndjson'))
    if symbols is not None:
        want  = {f"{s}.ndjson" for s in symbols}
        files = [f for f in all_files if f in want]
    else:
        files = all_files

    ok = fail = skip = 0
    t0 = time.monotonic()
    for i, name in enumerate(files, 1):
        sym  = name[:-len('.ndjson')]
        path = os.path.join(d, name)
        try:
            built = build_payload(sym, trade_date, path)
            if built is None:
                skip += 1
                continue
            gz, meta = built
            if args.dry_run:
                ok += 1
                continue
            with conn.cursor() as cur:
                cur.execute(UPSERT_SQL, (
                    trade_date, sym, meta['first_ms'], meta['last_ms'],
                    meta['tos_count'], meta['book_count'], meta['bar_count'],
                    psycopg2.Binary(gz), meta['bytes'], 1))
            conn.commit()                      # ① 先落定
            if remove_spool:
                os.remove(path)                # ② 再删
            ok += 1
        except Exception as e:
            try: conn.rollback()
            except Exception: pass
            fail += 1
            logger.error("[%s] %s 失败: %s（spool 保留，可重跑）", tag, sym, e)
        if i % 100 == 0:
            logger.info("[%s] 进度 %d/%d（成功 %d / 跳过 %d / 失败 %d）",
                        tag, i, len(files), ok, skip, fail)

    logger.info("[%s] %s 完成: 成功 %d / 跳过 %d / 失败 %d，耗时 %.1fs",
                tag, trade_date, ok, skip, fail, time.monotonic() - t0)
    return ok, fail

# ============================================================
# 收盘调度
# ============================================================

def _session_end_dt(d: date) -> datetime:
    """--session-end 按 --flush-tz 解释。"""
    hh, mm = (int(x) for x in args.session_end.split(':'))
    return datetime.combine(d, datetime.min.time(),
                            tzinfo=FLUSH_TZ).replace(hour=hh, minute=mm)

def _pending_spool_dates(target: date) -> list:
    """target 及所有更早的残留目录 —— 漏掉的日子（周末停机、崩溃）自动补写。"""
    if not os.path.isdir(args.spool_dir):
        return []
    out = []
    for name in os.listdir(args.spool_dir):
        try:
            d = date.fromisoformat(name)
        except ValueError:
            continue
        if d <= target:
            out.append(d)
    return sorted(out)

def _scheduler_loop(symbols):
    while not _stop.is_set():
        _stop.wait(20.0)
        now_f = datetime.now(FLUSH_TZ)
        if now_f < _session_end_dt(now_f.date()):
            continue
        target = datetime.now(TZ).date() + timedelta(days=args.flush_offset_days)
        did = False
        for d in _pending_spool_dates(target):
            if d in _closed:
                continue
            logger.info("flush 触发（%s %s），目标 %s",
                        args.session_end, args.flush_tz or args.tz, d)
            flush_day(d, symbols)
            _closed.add(d)
            did = True
        if did:
            _book_sig.clear(); _l1_last.clear()

# ============================================================
# 盘中 checkpoint
# ============================================================

def _checkpoint_loop(symbols):
    if args.checkpoint_interval <= 0:
        logger.info("盘中 checkpoint 已关闭")
        return
    logger.info("盘中 checkpoint 线程启动，每 %.0f 分钟一次", args.checkpoint_interval)
    while not _stop.is_set():
        if _stop.wait(args.checkpoint_interval * 60):
            break                              # 退出信号：不做最后一次，交给退出逻辑
        td = _current_trade_date()
        if td in _closed:
            continue                           # 已收盘 flush 过，不再回写
        try:
            flush_day(td, symbols, remove_spool=False)
        except Exception as e:
            logger.error("[checkpoint] 失败: %s", e)


# ============================================================
# 建表
# ============================================================

def ensure_table(conn) -> bool:
    try:
        with conn.cursor() as cur:
            cur.execute(DDL_SQL)
            cur.execute(ALTER_SQL)
        conn.commit()
        # 预创建当前月 + 下月分区（幂等，非分区表自动跳过）
        today = _current_trade_date()
        for d in (today, _next_month_start(today)):
            _ensure_partition(conn, d)
        logger.info("表已就绪: %s", args.table)
        return True
    except Exception as e:
        conn.rollback()
        logger.error("建表失败: %s", e)
        return False

# ============================================================
# 工具方法
# ============================================================

def _current_trade_date() -> date:
    return datetime.now(TZ).date()

# ============================================================
# 信号处理
# ============================================================

def _on_signal(signum, _frame):
    logger.info("收到信号 %s，准备退出并 flush", signum)
    _stop.set()

signal.signal(signal.SIGINT,  _on_signal)
signal.signal(signal.SIGTERM, _on_signal)
if hasattr(signal, 'SIGBREAK'):        # Windows Ctrl+Break
    signal.signal(signal.SIGBREAK, _on_signal)

# ============================================================
# main
# ============================================================

def main():
    symbols = load_symbols()
    logger.info("白名单 %d 只", len(symbols))

    r = get_redis()
    if r is None:
        logger.error("无法连接 Redis")
        sys.exit(1)

    if not check_hub_alive():
        logger.warning("hub 无心跳 —— 可能未启动，数据将为空")

    check_orphan_spool()

    if args.once_flush:
        td = (date.fromisoformat(args.flush_date) if args.flush_date
              else _current_trade_date())
        flush_day(td, None)                     # 手工补写允许全目录
        return

    if args.dry_run:
        logger.info("dry-run 模式，不建表不写库")
    else:
        conn = get_db_conn()
        if not ensure_table(conn):
            logger.error("建表失败，退出")
            sys.exit(1)

    # 启动 Redis 同步线程（盘口镜像）
    t_sync = threading.Thread(target=_sync_from_redis_loop, args=(symbols,), daemon=True)
    t_sync.start()

    # 启动 TOS 消费线程
    t_tos = threading.Thread(target=_tos_read_loop, args=(symbols,), daemon=True)
    t_tos.start()

    # 启动 Spool 落盘线程
    t_spool = threading.Thread(target=_spool_loop, daemon=True)
    t_spool.start()

    # 盘口采样线程（S5）
    t_book = threading.Thread(target=_book_sample_loop, args=(symbols,), daemon=True)
    t_book.start()

    # 收盘调度线程
    t_sched = threading.Thread(target=_scheduler_loop, args=(symbols,), daemon=True)
    t_sched.start()

    # 盘中 checkpoint 线程
    t_ckpt = threading.Thread(target=_checkpoint_loop, args=(symbols,), daemon=True)
    t_ckpt.start()

    # 启动自检日志
    flush_target = _current_trade_date() + timedelta(days=args.flush_offset_days)
    logger.info("[启动] 白名单 %d 只 | trade_date=%s(%s) | flush 触发 %s(%s) | flush 目标 %s | spool=%s",
                len(symbols), _current_trade_date(), args.tz,
                args.session_end, args.flush_tz or args.tz,
                flush_target, args.spool_dir)
    logger.info("replay_session_writer 已就绪，等待退出信号...")
    # Windows 上主线程阻塞在无超时的 Event.wait() 时，SIGINT
    # 处理器得不到执行机会，Ctrl+C 完全没反应（CPython 在 Windows 的长期已知行为）。
    # 用带超时的轮询，让主线程周期性回到解释器循环去执行信号处理器。
    try:
        while not _stop.wait(0.5):
            pass
    except KeyboardInterrupt:          # 保险：信号以异常形式抵达时也能收口
        logger.info("KeyboardInterrupt，准备退出")
        _stop.set()
    logger.info("退出中...")
    now_f = datetime.now(FLUSH_TZ)
    if now_f >= _session_end_dt(now_f.date()):
        target = datetime.now(TZ).date() + timedelta(days=args.flush_offset_days)
        for d in _pending_spool_dates(target):
            flush_day(d, symbols)
    else:
        logger.info("盘中退出，保留 spool 不 flush（重启后继续追加，收盘时一次性组装）。"
                     "checkpoint 已写入的行会在收盘 flush 时被完整数据覆盖")
    logger.info("退出完成")


if __name__ == '__main__':
    main()
