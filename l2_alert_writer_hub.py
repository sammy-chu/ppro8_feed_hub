"""
L2 实时大单监控 (Redis 消费版) → 写入 l2_alert_history_<market>
=============================================
本程序自动建齐三张表、每市场独立。
不再直接向 PPro8 发送 Register/SetOutput/Deregister，也不再绑定 UDP 端口监听
L2/L1 —— 这些只有 ppro8_feed_hub.py 一个进程会做(原因见该文件的说明:
PPro8 的订阅命令只用 symbol+feedtype 定位，没有客户端标识字段，多进程并发
调用时无法确认服务端是否按调用者隔离状态，为避免冲突统一收口到一个进程)。

数据流:
    ppro8_feed_hub.py
        ↓ 写入 Redis (ppro8:l2:{symbol}:bids/asks, ppro8:l1:{symbol})
    _sync_from_redis_loop()  每 REDIS_SYNC_INTERVAL 秒批量拉取
        ↓  整体替换本地 OrderBook 的 bids/asks/l1
    内存 OrderBook (SortedPriceLevels + bisect，结构不变)
        ↓  _scan_loop()  每 SCAN_INTERVAL 秒
    detect_large_orders()  中位倍数 ≥ ratio
        ↓  update_active_orders()  状态机 NEW/CHG/MOVED/GONE
        ↓  save_alert()
    PostgreSQL  market_data.l2_alert_history_<market>

用法:
    python l2_alert_writer_hub.py --file BL.txt --market BL
    python l2_alert_writer.py --file BL.txt --market BL --ratio 12 --min-vol 2000
    python l2_alert_writer.py --file BL.txt --redis-host 192.168.1.10

依赖:
    pip install psycopg redis
    需要 ppro8_feed_hub.py 已经在运行，并写入同一个 Redis 实例/前缀。

环境变量 (可选，覆盖默认值):
    DB_HOST / DB_PORT / DB_NAME / DB_USER / DB_PASSWORD / DB_SSLMODE
    REDIS_HOST / REDIS_PORT / REDIS_PASSWORD
"""

import os
import sys
import time
import signal
import bisect
import atexit
import logging
import argparse
import threading
import datetime
import re
from collections import OrderedDict
from dataclasses import dataclass
from typing import Optional, Dict, Tuple

# ── 可选依赖 ──────────────────────────────────────────────────────
try:
    import psycopg
    from psycopg.rows import dict_row
    from psycopg import sql
    from psycopg.types.json import Json
    HAS_PSYCOPG = True
except ImportError:
    HAS_PSYCOPG = False
    print("警告: 未找到 psycopg，DB 写入不可用。pip install psycopg")

try:
    import redis
    HAS_REDIS = True
except ImportError:
    HAS_REDIS = False
    print("错误: 未找到 redis 库，无法读取行情数据。pip install redis")


# ══════════════════════════════════════════════════════════════════
# 1. 参数
# ══════════════════════════════════════════════════════════════════

parser = argparse.ArgumentParser(description='L2 实时大单监控(Redis消费版) → l2_alert_history')
parser.add_argument('--file',        type=str,   required=True,  help='股票白名单 txt 文件')
parser.add_argument('--market',      type=str,   default='BL',   help='市场后缀 (BL/HK/NQ 等)')
parser.add_argument('--ratio',       type=float, default=10.0,   help='大单中位倍数阈值')
parser.add_argument('--min-vol',     type=int,   default=1000,   help='最小挂单量')
parser.add_argument('--scan-interval', type=float, default=1.0,  help='扫描间隔秒')
parser.add_argument('--max-levels',  type=int,   default=10,     help='订单簿最大档数')
parser.add_argument('--min-alive',   type=int,   default=3,      help='NEW 延迟确认轮数')
parser.add_argument('--cancel-ttl',  type=int,   default=3,      help='GONE 消失确认轮数')
parser.add_argument('--vol-change',  type=float, default=0.20,   help='CHG 量变化阈值')
parser.add_argument('--price-move',  type=float, default=0.5,    help='MOVED 价格容差%%')
parser.add_argument('--vol-move',    type=float, default=40.0,   help='MOVED 量容差%%')
# Redis 连接(读取 ppro8_feed_hub.py 写入的行情快照)
parser.add_argument('--redis-host',     type=str, default=os.getenv('REDIS_HOST', '127.0.0.1'))
parser.add_argument('--redis-port',     type=int, default=int(os.getenv('REDIS_PORT', '6379')))
parser.add_argument('--redis-db',       type=int, default=0)
parser.add_argument('--redis-password', type=str, default=os.getenv('REDIS_PASSWORD', None))
parser.add_argument('--key-prefix',     type=str, default='ppro8', help='Redis key 前缀(需与hub一致)')
parser.add_argument('--sync-interval',  type=float, default=0.5,
                    help='从Redis同步OrderBook的间隔秒(应 <= scan-interval)')
args = parser.parse_args()

MARKET = args.market.upper()
PFX = args.key_prefix

# 市场代码作为 SQL 标识符后缀，必须是纯字母数字，防止非法标识符 / 注入
if not re.fullmatch(r'[A-Z0-9]+', MARKET):
    print(f"[FATAL] 非法市场代码: {MARKET!r}（仅允许字母和数字）", file=sys.stderr)
    sys.exit(1)

def _market_table(base: str) -> str:
    """统一按市场后缀生成表名，保证每个市场数据落在各自独立的表。"""
    return f"market_data.{base}_{MARKET.lower()}"

# 告警历史表
ALERT_HISTORY_TABLE = _market_table('l2_alert_history')
# 实时大单表（upsert 维护，对应窗口"活跃大单"面板）
ACTIVE_TABLE = _market_table('l2_active_orders')
# 事件流表（只增不删，对应窗口"实时事件流"面板）
EVENT_TABLE = _market_table('l2_order_events')

# ── 阈值常量 ──────────────────────────────────────────────────────
MEDIAN_RATIO      = args.ratio
MIN_VOL_FLOOR     = args.min_vol
MIN_ALIVE_ROUNDS  = args.min_alive
CANCEL_ROUNDS     = args.cancel_ttl
VOL_CHANGE_THR    = args.vol_change
PRICE_MOVE_PCT    = args.price_move
VOL_MOVE_PCT      = args.vol_move

DEDUP_PRICE_THR   = 0.01   # 价差 <1% 视为同一笔
DEDUP_VOL_THR     = 0.20   # 量差 <20% 视为未变
CACHE_TTL         = 120    # 内存去重缓存 TTL 秒
TRAIL_LOOKBACK    = 10     # 历史追踪条数

CHANGE_PRICE_THR  = 0.01   # 价格变化 >1% 视为显著
CHANGE_VOL_THR    = 0.20   # 量变化 >20% 视为显著
NUMERIC_MAX       = 999999.9999   # numeric(10,4) 上限
RATIO_MAX         = 999.99        # numeric(5,2) 上限（price_ratio / *_change_ratio）

# ══════════════════════════════════════════════════════════════════
# 2. 日志
# ══════════════════════════════════════════════════════════════════

LOG_LEVEL = os.getenv('LOG_LEVEL', 'INFO').upper()
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format='%(asctime)s [%(levelname)s] %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S',
    stream=sys.stdout,
)
logger = logging.getLogger('l2_alert_writer')

# ══════════════════════════════════════════════════════════════════
# 3. 数据库配置 & 长连接
# ══════════════════════════════════════════════════════════════════

DATABASE_CONFIG = {
    'host':            os.getenv('DB_HOST', 'localhost'),
    'port':            int(os.getenv('DB_PORT', '5432')),
    'dbname':          os.getenv('DB_NAME', 'ppro8_market_data'),
    'user':            os.getenv('DB_USER', 'postgres'),
    'password':        os.getenv('DB_PASSWORD', 'postgres'),
    'connect_timeout': int(os.getenv('DB_TIMEOUT', '5')),
    'sslmode':         os.getenv('DB_SSLMODE', 'disable'),
    'autocommit':      True,
    'options':         '-c search_path=market_data',
}

_db_conn: Optional['psycopg.Connection'] = None


def _close_db():
    global _db_conn
    if _db_conn and not _db_conn.closed:
        try:
            _db_conn.close()
            logger.info("DB 连接已关闭")
        except Exception:
            pass
    _db_conn = None


atexit.register(_close_db)


def get_db() -> Optional['psycopg.Connection']:
    global _db_conn
    if not HAS_PSYCOPG:
        return None
    if _db_conn is not None:
        try:
            if _db_conn.closed:
                _db_conn = None
            else:
                if _db_conn.info.transaction_status == psycopg.pq.TransactionStatus.INERROR:
                    _db_conn.rollback()
                _db_conn.execute("SELECT 1")
                return _db_conn
        except Exception as e:
            logger.warning("DB 连接健康检查失败: %s，重连中...", e)
            try:
                _db_conn.close()
            except Exception:
                pass
            _db_conn = None
    try:
        _db_conn = psycopg.connect(**DATABASE_CONFIG)
        logger.info("DB 连接成功: %s", DATABASE_CONFIG['host'])
        return _db_conn
    except Exception as e:
        logger.error("DB 连接失败: %s", e)
        return None

# ══════════════════════════════════════════════════════════════════
# 4. 白名单加载
# ══════════════════════════════════════════════════════════════════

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

# ══════════════════════════════════════════════════════════════════
# 5. 内存订单簿
# ══════════════════════════════════════════════════════════════════

@dataclass(slots=True)
class PriceLevel:
    volume: int
    order_count: int
    seq: int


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
    内存 L2 订单簿。
    bids: key = -price (升序存储，最优 bid 排首)
    asks: key = +price (升序，最优 ask 排首)
    snapshot() 返回 ±3% 范围内前 max_levels 档。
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

    def update_l2(self, side: str, mmid: str, price: float,
                  volume: int, order_count: int, seq: int):
        with self._lock:
            book = self.asks if side == 'A' else self.bids
            sk   = price if side == 'A' else -price
            el   = book.get(sk)
            if el:
                ex = el.get(mmid)
                if ex and seq <= ex.seq:
                    return
            if volume == 0:
                if el:
                    el.pop(mmid, None)
                    if not el:
                        del book[sk]
            else:
                if sk not in book:
                    book[sk] = {}
                book.get(sk)[mmid] = PriceLevel(volume, order_count, seq)

    def update_l1(self, bid=None, ask=None, last=None):
        with self._lock:
            if bid  is not None: self.l1_bid  = bid
            if ask  is not None: self.l1_ask  = ask
            if last is not None: self.l1_last = last

    def replace_l2_side(self, side: str, levels: Dict[str, Tuple[int, int]]):
        """用 Redis 快照整体替换某一侧簿子(bids 或 asks)。

        与 update_l2() 的增量语义不同: Redis Hash 里的内容本身就是当前
        完整状态(hub 收到撤单时已经 hdel 掉了)，所以这里直接重建
        SortedPriceLevels，而不是逐条比对 seq 做增量更新 —— 避免本地
        残留 Redis 里早已不存在的旧价位。

        levels: {f"{price}|{mmid}": (volume, seq), ...}
        """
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
                # 还没收到过这只股票的有效 L1（bid/ask/last 全是0，可能是
                # Redis 里这个key还没建立，或者hub还没写过）。这种情况下
                # 没有任何价格锚点可以判断"哪些档位是过期/超出范围的"，
                # 之前这里会让 hi=无穷大、l1b=l1a=0，导致后面所有"高于L1
                # bid跳过"/"低于L1 ask跳过"的过滤条件因为 l1b>0/l1a>0 是
                # False 而直接失效——等于不过滤，任何离谱的档位都会被
                # detect_large_orders 当作"在合理范围内"去判定大单。
                # 没有锚点就不返回任何档位，比"假装有锚点但其实没过滤"更安全，
                # 等下一轮 Redis 同步真的拿到 L1 数据后这只股票自然会恢复。
                return [], []

            off = min(anchor * MAX_SP, MAX_ABS)
            lo, hi = anchor - off, anchor + off

            l1b, l1a = self.l1_bid, self.l1_ask
            bids, asks = [], []

            for k in self.bids._keys:   # 升序=-price从最负到最不负=price从高到低=最优bid先，不需要reversed
                p = -k
                if p > l1b > 0: continue           # 高于 L1 bid 的档位跳过（快照数据过时）
                if p >= hi: continue               # 超出上界跳过
                if p <= lo: break                  # 低于下界则后续只会更低，break
                md = self.bids.get(k)
                if not md: continue
                mm = {m: pl.volume for m, pl in md.items()}
                bids.append([p, sum(mm.values()), mm])
                if len(bids) >= N: break

            for k in self.asks._keys:
                p = k
                if p <= lo: continue
                if p >= hi: break
                if l1a > 0 and p < l1a: continue
                md = self.asks.get(k)
                if not md: continue
                mm = {m: pl.volume for m, pl in md.items()}
                asks.append([p, sum(mm.values()), mm])
                if len(asks) >= N: break

            return bids, asks


# ══════════════════════════════════════════════════════════════════
# 6. 从 Redis 同步 OrderBook(替代原来的 PPro8 UDP 直连订阅)
# ══════════════════════════════════════════════════════════════════
# 不再自己注册/监听 UDP —— 只读 ppro8_feed_hub.py 已经写好的快照:
#   ppro8:l1:{symbol}        Hash {bid, ask, last, ts}
#   ppro8:l2:{symbol}:bids   Hash {price}|{mmid} -> "volume,seq,localtime,markettime"
#   ppro8:l2:{symbol}:asks   Hash 同上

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


_stop = threading.Event()
_redis_client: Optional['redis.Redis'] = None
_sync_syms: list = []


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
    """检查 ppro8_feed_hub.py 心跳，判断数据来源是否仍在更新。"""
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


def _parse_l2_hash(raw: dict) -> Dict[str, Tuple[int, int]]:
    """把 Redis HGETALL 返回的 {field: "volume,seq,localtime,markettime"} 转成 {field: (volume, seq)}。"""
    out = {}
    for field, val in raw.items():
        try:
            parts = val.split(',')
            vol = int(parts[0])
            seq = int(parts[1]) if len(parts) > 1 else 0
            out[field] = (vol, seq)
        except (ValueError, AttributeError, IndexError):
            continue
    return out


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

        if bids_raw:
            book.replace_l2_side('B', _parse_l2_hash(bids_raw))
        if asks_raw:
            book.replace_l2_side('A', _parse_l2_hash(asks_raw))


def _sync_from_redis_loop(symbols: list):
    """后台线程：定时把 Redis 里 hub 写入的最新快照同步进本地 OrderBook。
    分批读取(每批200只)，避免单次 pipeline 过大；批次之间不等待，
    一轮同步完成后按 sync-interval 等待再开始下一轮。"""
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


# ══════════════════════════════════════════════════════════════════
# 7. 大单检测
# ══════════════════════════════════════════════════════════════════

def _median(vols: list) -> float:
    s = sorted(vols)
    n = len(s)
    if n == 0:
        return 0.0
    return (s[n // 2 - 1] + s[n // 2]) / 2 if n % 2 == 0 else float(s[n // 2])


def detect_large_orders(sym: str, bids: list, asks: list) -> list:
    """
    从快照 bids/asks 中检测大单。
    返回 list[dict]，每项包含 symbol/side/price/volume/depth/ratio/median。
    """
    bv = [lv[1] for lv in bids if lv[1] > 0]
    av = [lv[1] for lv in asks if lv[1] > 0]
    # 两边独立检测：只要有一边有数据就可以运行，不强制双边同时非空
    if not bv and not av:
        return []

    bm = _median(bv) if bv else 0.0
    am = _median(av) if av else 0.0
    orders = []

    for side, levels, med in (('bid', bids, bm), ('ask', asks, am)):
        for depth, lv in enumerate(levels, 1):
            p, v = lv[0], lv[1]
            if p <= 0 or v < MIN_VOL_FLOOR:
                continue
            ratio = v / med if med > 0 else 0.0
            if ratio < MEDIAN_RATIO:
                continue
            orders.append({
                'symbol': sym,
                'side':   side,
                'price':  float(p),
                'volume': int(v),
                'depth':  depth,
                'ratio':  round(ratio, 2),
                'median': round(med, 0),
            })
    return orders

# ══════════════════════════════════════════════════════════════════
# 8. 大单状态机（内存）
# ══════════════════════════════════════════════════════════════════

# key = (symbol, side, round(price, 4))
ACTIVE_ORDERS: dict = {}


def _vol_changed(cur_v: int, prev_v: int) -> bool:
    if prev_v == 0:
        return True
    return abs(cur_v - prev_v) / prev_v >= VOL_CHANGE_THR


def update_active_orders(detected: list) -> list:
    """
    对比当前检测结果与历史状态，生成 NEW/CHG/MOVED/GONE 事件列表。
    每个事件为 dict，包含 event_type 及大单字段。
    """
    now    = datetime.datetime.now()
    events = []
    ck     = {}
    for o in detected:
        ck[(o['symbol'], o['side'], round(o['price'], 4))] = o

    # ── 处理已存在或新出现的 key ──────────────────────────────────
    for key, order in ck.items():
        if key not in ACTIVE_ORDERS:
            ACTIVE_ORDERS[key] = {
                'volume':       order['volume'],
                'depth':        order['depth'],
                'ratio':        order['ratio'],
                'median':       order['median'],
                'first_seen':   now,
                'last_seen':    now,
                'miss_rounds':  0,
                'alive_rounds': 1,
                'announced':    False,
                'prev_volume':  0,
                'prev_depth':   order['depth'],
            }
        else:
            st = ACTIVE_ORDERS[key]
            st['miss_rounds']  = 0
            st['alive_rounds'] += 1
            st['last_seen']    = now
            cv, pv             = order['volume'], st['volume']
            cd                 = order['depth']

            # 延迟 NEW
            if not st['announced'] and st['alive_rounds'] >= MIN_ALIVE_ROUNDS:
                st['announced'] = True
                events.append({
                    'event_type': 'NEW',
                    'time':       now,
                    **_order_fields(key, st, order),
                })

            # CHG：量显著变化
            if st['announced'] and _vol_changed(cv, pv):
                events.append({
                    'event_type':   'CHG',
                    'time':         now,
                    'prev_volume':  pv,
                    'prev_depth':   st['depth'],
                    'vol_pct':      (cv - pv) / pv * 100 if pv else 0,
                    **_order_fields(key, st, order),
                })

            st['prev_volume'] = pv
            st['prev_depth']  = st['depth']
            st['volume']      = cv
            st['depth']       = cd
            st['ratio']       = order['ratio']

    # ── 处理消失的 key ────────────────────────────────────────────
    gone_keys = []
    for key, st in ACTIVE_ORDERS.items():
        if key in ck:
            continue
        st['miss_rounds'] = st.get('miss_rounds', 0) + 1
        if st['miss_rounds'] < CANCEL_ROUNDS:
            continue

        sym, side, pk = key
        ov = st['volume']
        moved_to = None

        for nk, no in ck.items():
            if nk == key:
                continue
            sn, sen, pn = nk
            if sn != sym or sen != side:
                continue
            if pk <= 0 or abs(pn - pk) / pk * 100 > PRICE_MOVE_PCT:
                continue
            if ov <= 0 or abs(no['volume'] - ov) / ov * 100 > VOL_MOVE_PCT:
                continue
            ex = ACTIVE_ORDERS.get(nk)
            if ex and ex.get('announced'):
                continue
            moved_to = nk
            break

        if moved_to is not None and st.get('announced'):
            events.append({
                'event_type':  'MOVED',
                'time':        now,
                'symbol':      sym,
                'side':        side,
                'price':       pk,
                'new_price':   moved_to[2],
                'new_volume':  ck[moved_to]['volume'],
                'volume':      ov,
                'depth':       st['depth'],
                'ratio':       st['ratio'],
                'median':      st['median'],
                'first_seen':  st['first_seen'],
            })
            # 继承首次出现时间
            if moved_to in ACTIVE_ORDERS:
                ACTIVE_ORDERS[moved_to]['first_seen']  = st['first_seen']
                ACTIVE_ORDERS[moved_to]['announced']   = True
        elif st.get('announced'):
            events.append({
                'event_type': 'GONE',
                'time':       now,
                'symbol':     sym,
                'side':       side,
                'price':      pk,
                'volume':     ov,
                'depth':      st['depth'],
                'ratio':      st['ratio'],
                'median':     st['median'],
                'first_seen': st['first_seen'],
            })
        gone_keys.append(key)

    for k in gone_keys:
        del ACTIVE_ORDERS[k]

    return events


def _order_fields(key, st, order) -> dict:
    sym, side, price = key
    return {
        'symbol':     sym,
        'side':       side,
        'price':      price,
        'volume':     order['volume'],
        'depth':      order['depth'],
        'ratio':      order['ratio'],
        'median':     order['median'],
        'first_seen': st['first_seen'],
    }

# ══════════════════════════════════════════════════════════════════
# 9. 内存去重缓存
# ══════════════════════════════════════════════════════════════════

_alert_cache: OrderedDict = OrderedDict()


def _purge_cache():
    now   = datetime.datetime.now()
    stale = [k for k, v in _alert_cache.items()
             if (now - v['time']).total_seconds() > CACHE_TTL]
    for k in stale:
        del _alert_cache[k]


def _is_dup_cache(ck, price: float, volume: int, now) -> bool:
    if ck not in _alert_cache:
        return False
    last = _alert_cache[ck]
    if (now - last['time']).total_seconds() > CACHE_TTL:
        return False
    pd = abs(price - last['price']) / last['price'] if last['price'] else 0
    vd = abs(volume - last['volume']) / last['volume'] if last['volume'] else 0
    return pd < DEDUP_PRICE_THR and vd < DEDUP_VOL_THR


def _update_cache(ck, price: float, volume: int, now):
    _alert_cache[ck] = {'price': price, 'volume': volume, 'time': now}

# ══════════════════════════════════════════════════════════════════
# 10. 三维变化计算（价格/量/档位）
# ══════════════════════════════════════════════════════════════════

def _clamp(v) -> float:
    try:
        f = float(v)
    except (TypeError, ValueError):
        return 0.0
    return max(-NUMERIC_MAX, min(NUMERIC_MAX, round(f, 4)))


def _clamp_ratio(v) -> float:
    """clamp 到 numeric(5,2) 值域 ±999.99，避免 TR 大倍数/大幅量变导致溢出。"""
    try:
        f = float(v)
    except (TypeError, ValueError):
        return 0.0
    return max(-RATIO_MAX, min(RATIO_MAX, round(f, 2)))


def _calc_changes(cur_price, cur_vol, cur_level,
                  prev_price, prev_vol, prev_level) -> dict:
    if prev_price is None:
        return {
            'price_change_abs':   0, 'price_change_ratio': 0,
            'volume_change_abs':  0, 'volume_change_ratio': 0,
            'level_delta': 0, 'any_changed': False,
        }
    p_abs = cur_price  - prev_price
    p_pct = (p_abs / prev_price * 100) if prev_price else 0.0
    v_abs = cur_vol    - prev_vol
    v_pct = (v_abs / prev_vol * 100) if prev_vol else 0.0
    l_d   = cur_level  - prev_level

    return {
        'price_change_abs':   round(p_abs, 6),
        'price_change_ratio': round(p_pct, 4),
        'volume_change_abs':  v_abs,
        'volume_change_ratio': round(v_pct, 4),
        'level_delta':        l_d,
        'any_changed':        abs(p_pct) >= CHANGE_PRICE_THR * 100
                              or abs(v_pct) >= CHANGE_VOL_THR * 100
                              or l_d != 0,
    }


def _build_move_desc(changes: dict, prev_level: int) -> str:
    if not changes['any_changed']:
        return '持稳'
    parts = []
    if abs(changes['price_change_ratio']) >= CHANGE_PRICE_THR * 100:
        s = '↑' if changes['price_change_ratio'] > 0 else '↓'
        parts.append(f"价{s}{abs(changes['price_change_ratio']):.2f}%")
    if abs(changes['volume_change_ratio']) >= CHANGE_VOL_THR * 100:
        s = '↑' if changes['volume_change_ratio'] > 0 else '↓'
        parts.append(f"量{s}{abs(changes['volume_change_ratio']):.1f}%")
    ld = changes['level_delta']
    if ld != 0:
        d = f"↑前移{abs(ld)}档" if ld < 0 else f"↓后退{abs(ld)}档"
        parts.append(f"档L{prev_level}→L{prev_level + ld}({d})")
    return ' '.join(parts)

# ══════════════════════════════════════════════════════════════════
# 11. DB 历史查询辅助
# ══════════════════════════════════════════════════════════════════

def _fetch_history(cur, stock_code: str, alert_type: str,
                   price: float) -> list:
    """查当日同价格锚同类型历史，取最近 TRAIL_LOOKBACK 条"""
    cur.execute(
        sql.SQL("""
            SELECT id, level, price, volume, created_at FROM {}
            WHERE stock_code = %s AND alert_type = %s
              AND created_at >= CURRENT_DATE
              AND created_at <  CURRENT_DATE + INTERVAL '1 day'
              AND ABS(price - %s) / NULLIF(%s, 0) < %s
            ORDER BY created_at DESC LIMIT %s
        """).format(sql.Identifier(*ALERT_HISTORY_TABLE.split('.'))),
        (stock_code, alert_type, price, price, DEDUP_PRICE_THR, TRAIL_LOOKBACK),
    )
    return cur.fetchall()


def _is_dup_db(cur, stock_code: str, alert_type: str,
               price: float, volume: int, now) -> bool:
    """60s 内同价格锚，价差 <1% 且 量差 <20% 视为重复"""
    cur.execute(
        sql.SQL("""
            SELECT price, volume FROM {}
            WHERE stock_code = %s AND alert_type = %s
              AND ABS(price - %s) / NULLIF(%s, 0) < %s
              AND created_at > %s
            ORDER BY created_at DESC LIMIT 1
        """).format(sql.Identifier(*ALERT_HISTORY_TABLE.split('.'))),
        (stock_code, alert_type, price, price,
         DEDUP_PRICE_THR, now - datetime.timedelta(seconds=60)),
    )
    row = cur.fetchone()
    if not row:
        return False
    pp, pv = float(row['price']), int(row['volume'])
    vd = abs(volume - pv) / pv if pv > 0 else 0
    return vd < DEDUP_VOL_THR


def _build_trail(history: list, cur_price, cur_vol, cur_level) -> list:
    trail = [
        {
            'level':  int(r['level']),
            'price':  float(r['price']),
            'volume': int(r['volume']),
            'time':   r['created_at'].isoformat() if r.get('created_at') else None,
        }
        for r in reversed(history)
    ]
    trail.append({
        'level':  cur_level,
        'price':  cur_price,
        'volume': cur_vol,
        'time':   datetime.datetime.now().isoformat(),
    })
    return trail

# ══════════════════════════════════════════════════════════════════
# 12. 写入 l2_alert_history
# ══════════════════════════════════════════════════════════════════

def save_alert(ev: dict) -> bool:
    """
    将一个大单事件写入 l2_alert_history_<market>。
    复用 monitor_market.py 的：
      - 内存缓存去重
      - DB 60s 去重
      - 当日价格锚历史追踪 (trail_summary)
      - 三维变化计算 (price/volume/level)
    """
    if not HAS_PSYCOPG:
        return False

    stock_code  = ev['symbol']
    alert_type  = ev['side']        # 'bid' / 'ask'
    price       = ev['price']
    volume      = ev['volume']
    level       = ev['depth']
    ratio       = ev['ratio']
    median_vol  = ev['median']
    now         = ev['time']
    event_type  = ev.get('event_type', 'NEW')

    ck = (stock_code, alert_type, round(price, 4))

    # 内存去重（仅对 NEW 严格去重；CHG/GONE/MOVED 直接写）
    if event_type == 'NEW' and _is_dup_cache(ck, price, volume, now):
        return False

    conn = get_db()
    if conn is None:
        return False

    try:
        with conn.cursor(row_factory=dict_row) as cur:
            # DB 去重（仅 NEW）
            if event_type == 'NEW' and _is_dup_db(cur, stock_code, alert_type,
                                                    price, volume, now):
                _update_cache(ck, price, volume, now)
                return False

            # 股票名称（可选，表不存在时降级用 code）
            stock_name = stock_code
            try:
                cur.execute(
                    "SELECT name FROM market_data.stocks WHERE code = %s",
                    (stock_code,))
                r = cur.fetchone()
                if r:
                    stock_name = r['name']
            except Exception:
                pass

            # 当日历史追踪
            history = _fetch_history(cur, stock_code, alert_type, price)
            if history:
                prev      = history[0]
                pp, pv, pl = float(prev['price']), int(prev['volume']), int(prev['level'])
                changes   = _calc_changes(price, volume, level, pp, pv, pl)
                trend     = 'stable' if not changes['any_changed'] else 'changed'
                move_desc = _build_move_desc(changes, pl)
                trail     = _build_trail(history[:5], price, volume, level)
            else:
                pp = pv = pl = None
                changes   = {
                    'price_change_abs': 0, 'price_change_ratio': 0,
                    'volume_change_abs': 0, 'volume_change_ratio': 0,
                    'level_delta': 0, 'any_changed': False,
                }
                trend     = 'new_entry'
                move_desc = '首次出现'
                trail     = _build_trail([], price, volume, level)

            # 构建 alert_message
            extra = ''
            if event_type == 'CHG':
                extra = f' [量变{ev.get("vol_pct", 0):+.1f}%]'
            elif event_type == 'MOVED':
                extra = f' [→{ev.get("new_price", "")}]'
            elif event_type == 'GONE':
                extra = ' [已撤]'

            msg = (f"{stock_name} {alert_type}大单({event_type}): "
                   f"L{level} 价{price} 量{volume} 倍{ratio:.1f}"
                   f"{extra} | {move_desc}")

            cur.execute(
                sql.SQL("""
                    INSERT INTO {} (
                        stock_code, alert_type, level, price, volume,
                        median_price, price_ratio, alert_message, is_read,
                        prev_price, prev_volume,
                        price_change_abs, price_change_ratio,
                        volume_change_abs, volume_change_ratio,
                        trend_type, prev_level, level_delta,
                        match_type, signal_strength,
                        trail_summary, created_at
                    ) VALUES (
                        %s,%s,%s,%s,%s,
                        %s,%s,%s,%s,
                        %s,%s,
                        %s,%s,
                        %s,%s,
                        %s,%s,%s,
                        %s,%s,
                        %s,%s
                    )
                """).format(sql.Identifier(*ALERT_HISTORY_TABLE.split('.'))),
                (
                    stock_code, alert_type, level, price, volume,
                    _clamp(median_vol), _clamp_ratio(ratio), msg, False,
                    pp, pv,
                    _clamp(changes['price_change_abs']),
                    _clamp_ratio(changes['price_change_ratio']),
                    _clamp(changes['volume_change_abs']),
                    _clamp_ratio(changes['volume_change_ratio']),
                    trend, pl, changes['level_delta'],
                    'price_anchor', 0,
                    Json(trail), now,
                ),
            )

        logger.info("[%s] %s %s L%d P=%s V=%d 倍%.1f | %s",
                    event_type, stock_code, alert_type, level,
                    price, volume, ratio, move_desc)
        _update_cache(ck, price, volume, now)
        return True

    except Exception as e:
        logger.error("写入告警失败 %s: %s", stock_code, e)
        return False

# ══════════════════════════════════════════════════════════════════
# 12b. 建表 & 实时写入
# ══════════════════════════════════════════════════════════════════

def ensure_realtime_tables():
    """启动时创建实时大单表和事件流表（如不存在）。"""
    if not HAS_PSYCOPG:
        return
    conn = get_db()
    if conn is None:
        return
    market_l = MARKET.lower()
    try:
        conn.execute(f"""
            CREATE TABLE IF NOT EXISTS {ACTIVE_TABLE} (
                stock_code   TEXT        NOT NULL,
                alert_type   TEXT        NOT NULL,  -- 'bid' / 'ask'
                price        NUMERIC     NOT NULL,
                volume       INTEGER     NOT NULL,
                depth        SMALLINT    NOT NULL,
                price_ratio  NUMERIC,
                median_vol   NUMERIC,
                first_seen   TIMESTAMPTZ NOT NULL,
                last_seen    TIMESTAMPTZ NOT NULL,
                alive_rounds INTEGER     NOT NULL DEFAULT 1,
                trade_date   DATE        NOT NULL DEFAULT CURRENT_DATE,
                PRIMARY KEY (stock_code, alert_type, price)
            )
        """)
        conn.execute(f"""
            CREATE INDEX IF NOT EXISTS idx_{market_l}_active_date
                ON {ACTIVE_TABLE} (trade_date)
        """)
        conn.execute(f"""
            CREATE TABLE IF NOT EXISTS {EVENT_TABLE} (
                id           BIGSERIAL   PRIMARY KEY,
                event_type   TEXT        NOT NULL,  -- NEW/CHG/MOVED/GONE
                stock_code   TEXT        NOT NULL,
                alert_type   TEXT        NOT NULL,
                price        NUMERIC     NOT NULL,
                volume       INTEGER,
                depth        SMALLINT,
                price_ratio  NUMERIC,
                prev_volume  INTEGER,
                prev_depth   SMALLINT,
                vol_pct      NUMERIC,
                new_price    NUMERIC,
                new_volume   INTEGER,
                first_seen   TIMESTAMPTZ,
                created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                trade_date   DATE        NOT NULL DEFAULT CURRENT_DATE
            )
        """)
        conn.execute(f"""
            CREATE INDEX IF NOT EXISTS idx_{market_l}_events_date_time
                ON {EVENT_TABLE} (trade_date, created_at DESC)
        """)
        conn.execute(f"""
            CREATE TABLE IF NOT EXISTS {ALERT_HISTORY_TABLE} (
                id                   SERIAL       PRIMARY KEY,
                stock_code           VARCHAR(20)  NOT NULL,
                alert_type           VARCHAR(10)  NOT NULL,
                level                INTEGER      NOT NULL,
                price                NUMERIC(10,4) NOT NULL,
                volume               INTEGER      NOT NULL,
                median_price         NUMERIC(10,4),
                price_ratio          NUMERIC(5,2),
                alert_message        TEXT,
                is_read              BOOLEAN      DEFAULT FALSE,
                created_at           TIMESTAMP    DEFAULT NOW(),
                prev_price           NUMERIC(10,4),
                prev_volume          INTEGER,
                price_change_abs     NUMERIC(10,4),
                price_change_ratio   NUMERIC(5,2),
                volume_change_abs    INTEGER,
                volume_change_ratio  NUMERIC(5,2),
                trend_type           VARCHAR(20),
                prev_level           INTEGER,
                level_delta          INTEGER,
                match_type           VARCHAR(20),
                signal_strength      SMALLINT,
                trail_summary        JSONB
            )
        """)
        conn.execute(f"""
            CREATE INDEX IF NOT EXISTS idx_{market_l}_alert_stock_type_time
                ON {ALERT_HISTORY_TABLE} (stock_code, alert_type, created_at DESC)
        """)
        conn.execute(f"""
            CREATE INDEX IF NOT EXISTS idx_{market_l}_alert_created
                ON {ALERT_HISTORY_TABLE} (created_at)
        """)
        logger.info("实时数据表已就绪: %s  %s  %s", 
                    ALERT_HISTORY_TABLE, ACTIVE_TABLE, EVENT_TABLE)
    except Exception as e:
        logger.error("建表失败: %s", e)


def clear_active_table():
    """
    程序启动时清空活跃大单表的全部历史数据（不分 trade_date）。
    仅清空 ACTIVE_TABLE（实时快照表），不影响 EVENT_TABLE（事件流历史表）。
    """
    if not HAS_PSYCOPG:
        return
    conn = get_db()
    if conn is None:
        logger.warning("[ActiveTable] DB 未连接，跳过启动清空")
        return
    try:
        with conn.cursor() as cur:
            cur.execute(
                sql.SQL("TRUNCATE TABLE {}").format(
                    sql.Identifier(*ACTIVE_TABLE.split('.'))
                )
            )
        logger.info("[ActiveTable] 启动时已清空历史数据: %s", ACTIVE_TABLE)
    except Exception as e:
        logger.error("[ActiveTable] 启动清空失败: %s", e)


def upsert_active_orders(detected_keys: set):
    """
    将 ACTIVE_ORDERS 中已公告的大单 upsert 进 ACTIVE_TABLE，
    同时删除今日已不在 ACTIVE_ORDERS 中的行（已撤/消失）。
    detected_keys: 本轮检测到的所有 key 集合（含未公告的），
                   用于判断哪些 key 完全消失。
    """
    if not HAS_PSYCOPG:
        return
    conn = get_db()
    if conn is None:
        return

    now = datetime.datetime.now()
    ann = {k: v for k, v in ACTIVE_ORDERS.items() if v.get('announced')}

    try:
        with conn.cursor() as cur:
            # upsert 存活的已公告大单
            for (sym, side, price), st in ann.items():
                cur.execute(
                    sql.SQL("""
                        INSERT INTO {} (
                            stock_code, alert_type, price, volume, depth,
                            price_ratio, median_vol, first_seen, last_seen,
                            alive_rounds, trade_date
                        ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,CURRENT_DATE)
                        ON CONFLICT (stock_code, alert_type, price) DO UPDATE SET
                            volume       = EXCLUDED.volume,
                            depth        = EXCLUDED.depth,
                            price_ratio  = EXCLUDED.price_ratio,
                            last_seen    = EXCLUDED.last_seen,
                            alive_rounds = EXCLUDED.alive_rounds
                    """).format(sql.Identifier(*ACTIVE_TABLE.split('.'))),
                    (sym, side, price,
                     st['volume'], st['depth'],
                     st.get('ratio'), st.get('median'),
                     st['first_seen'], now,
                     st.get('alive_rounds', 1))
                )

            # 删除今日已不在 ann 中的行
            # psycopg3 不支持 NOT IN %s 传 tuple 列表，改用逐列 NOT EXISTS 子查询
            if ann:
                # 把活跃 key 拆成三个数组，用 unnest 做 NOT EXISTS
                syms   = [k[0] for k in ann]
                sides  = [k[1] for k in ann]
                prices = [k[2] for k in ann]
                cur.execute(
                    sql.SQL("""
                        DELETE FROM {tbl}
                        WHERE trade_date = CURRENT_DATE
                          AND NOT EXISTS (
                              SELECT 1
                              FROM unnest(%s::text[], %s::text[], %s::numeric[])
                                   AS t(s, d, p)
                              WHERE t.s = {tbl}.stock_code
                                AND t.d = {tbl}.alert_type
                                AND t.p = {tbl}.price
                          )
                    """).format(tbl=sql.Identifier(*ACTIVE_TABLE.split('.'))),
                    (syms, sides, prices)
                )
            else:
                # 没有任何活跃大单，清空今日所有行
                cur.execute(
                    sql.SQL("DELETE FROM {} WHERE trade_date = CURRENT_DATE")
                    .format(sql.Identifier(*ACTIVE_TABLE.split('.')))
                )
    except Exception as e:
        logger.error("[ActiveTable] upsert 失败: %s", e)


def insert_event(ev: dict):
    """将一个事件（NEW/CHG/MOVED/GONE）写入事件流表。"""
    if not HAS_PSYCOPG:
        return
    conn = get_db()
    if conn is None:
        return
    try:
        with conn.cursor() as cur:
            cur.execute(
                sql.SQL("""
                    INSERT INTO {} (
                        event_type, stock_code, alert_type, price, volume,
                        depth, price_ratio, prev_volume, prev_depth, vol_pct,
                        new_price, new_volume, first_seen, created_at, trade_date
                    ) VALUES (
                        %s,%s,%s,%s,%s,
                        %s,%s,%s,%s,%s,
                        %s,%s,%s,%s,CURRENT_DATE
                    )
                """).format(sql.Identifier(*EVENT_TABLE.split('.'))),
                (
                    ev.get('event_type'),
                    ev.get('symbol'), ev.get('side'),
                    ev.get('price'), ev.get('volume'),
                    ev.get('depth'), ev.get('ratio'),
                    ev.get('prev_volume'), ev.get('prev_depth'),
                    ev.get('vol_pct'),
                    ev.get('new_price'), ev.get('new_volume'),
                    ev.get('first_seen'), ev.get('time'),
                )
            )
    except Exception as e:
        logger.error("[EventTable] 写入失败 %s: %s", ev.get('symbol'), e)


# ══════════════════════════════════════════════════════════════════
# 13. 扫描主循环
# ══════════════════════════════════════════════════════════════════

_scan_stats = {'round': 0, 'total_events': 0, 'total_saved': 0}


def _scan_loop():
    logger.info("扫描线程启动，间隔 %.1fs", args.scan_interval)
    while not _stop.is_set():
        t0 = time.monotonic()
        _scan_stats['round'] += 1
        try:
            with _books_lock:
                syms = list(_books.keys())

            detected = []
            for sym in syms:
                b = _books.get(sym)
                if b:
                    bids, asks = b.snapshot()
                    detected.extend(detect_large_orders(sym, bids, asks))

            events = update_active_orders(detected)
            _scan_stats['total_events'] += len(events)

            saved = 0
            for ev in events:
                if save_alert(ev):
                    saved += 1
                # 写入事件流表（所有类型均记录）
                insert_event(ev)
            _scan_stats['total_saved'] += saved

            # 同步活跃大单快照表
            detected_keys = set()
            for sym in syms:
                b = _books.get(sym)
                if b:
                    bids, asks = b.snapshot()
                    for lv in bids:
                        detected_keys.add((sym, 'bid', round(float(lv[0]), 4)))
                    for lv in asks:
                        detected_keys.add((sym, 'ask', round(float(lv[0]), 4)))
            upsert_active_orders(detected_keys)

            if _scan_stats['round'] % 60 == 0:
                logger.info(
                    "状态: 第%d轮 已扫%d只 活跃大单%d 累计事件%d 写入%d",
                    _scan_stats['round'], len(syms),
                    len(ACTIVE_ORDERS),
                    _scan_stats['total_events'],
                    _scan_stats['total_saved'],
                )
            _purge_cache()

        except Exception:
            import traceback
            traceback.print_exc()

        elapsed = time.monotonic() - t0
        _stop.wait(max(0.0, args.scan_interval - elapsed))

# ══════════════════════════════════════════════════════════════════
# 14. 信号处理
# ══════════════════════════════════════════════════════════════════

def _handle_signal(signum, _frame):
    logger.info("收到信号 %s，准备退出...", signal.Signals(signum).name)
    _stop.set()

signal.signal(signal.SIGTERM, _handle_signal)
signal.signal(signal.SIGINT,  _handle_signal)

# ══════════════════════════════════════════════════════════════════
# 15. 入口
# ══════════════════════════════════════════════════════════════════

def main():
    symbols = load_symbols()
    if not symbols:
        sys.exit(1)

    logger.info("Redis: %s:%d/%d  前缀=%s", args.redis_host, args.redis_port,
                args.redis_db, PFX)
    logger.info("市场: %s  告警表: %s", MARKET, ALERT_HISTORY_TABLE)
    logger.info("参数: ratio=%.1f  min_vol=%d  scan=%.1fs  sync=%.1fs  min_alive=%d  cancel_ttl=%d",
                MEDIAN_RATIO, MIN_VOL_FLOOR, args.scan_interval, args.sync_interval,
                MIN_ALIVE_ROUNDS, CANCEL_ROUNDS)

    # 验证 Redis 连接
    r = get_redis()
    if r is None:
        logger.error("未安装 redis 库，无法运行")
        sys.exit(1)
    try:
        r.ping()
        logger.info("Redis 连接成功")
    except Exception as e:
        logger.error("Redis 连接失败: %s", e)
        sys.exit(1)

    # 检查 ppro8_feed_hub.py 是否在运行(本程序的数据来源)
    if check_hub_alive():
        logger.info("检测到 ppro8_feed_hub 心跳正常")
    else:
        logger.warning("未检测到 ppro8_feed_hub 心跳，行情数据可能为空或已过期。"
                       "请确认 ppro8_feed_hub.py 正在运行，"
                       "且 --redis-host/--key-prefix 与本程序一致。")

    # 预连接 DB & 建表
    if HAS_PSYCOPG:
        conn = get_db()
        if conn is None:
            logger.warning("DB 连接失败，告警将无法写入")
        else:
            ensure_realtime_tables()
            clear_active_table()  # 启动时清空活跃大单表历史数据，避免残留旧快照

    # 先跑一轮同步,确保扫描线程启动时本地 OrderBook 已有数据,
    # 不会一上来就因为全空而检测不到任何大单
    logger.info("首轮 Redis 同步中...")
    t0 = time.monotonic()
    BATCH = 200
    for i in range(0, len(symbols), BATCH):
        _sync_one_batch(r, symbols[i:i + BATCH])
    logger.info("首轮同步完成，耗时 %.1fs", time.monotonic() - t0)

    # 同步线程(持续运行,定时刷新)
    sync_thread = threading.Thread(
        target=_sync_from_redis_loop, args=(symbols,), daemon=True, name='RedisSync')
    sync_thread.start()

    # 扫描线程
    scan_thread = threading.Thread(
        target=_scan_loop, daemon=True, name='ScanLoop')
    scan_thread.start()

    logger.info("系统就绪 (Ctrl+C 停止)")
    try:
        while not _stop.is_set():
            time.sleep(1)
    finally:
        _stop.set()
        _close_db()
        logger.info(
            "退出。总轮次=%d  总事件=%d  写入=%d",
            _scan_stats['round'],
            _scan_stats['total_events'],
            _scan_stats['total_saved'],
        )


if __name__ == '__main__':
    main()