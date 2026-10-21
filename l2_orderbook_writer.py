"""
PPro8 L2 Raw + OrderBook Writer (Redis 消费版)
=====================================================

定位:
    不直接向 PPro8 发送 Register/SetOutput/Deregister，也不绑定 UDP 端口
    监听 L2/L1 —— 这些只有 ppro8_feed_hub.py 一个进程会做(原因见该文件的
    说明: PPro8 的订阅命令只用 symbol+feedtype 定位，没有客户端标识字段，
    多进程并发调用时无法确认服务端是否按调用者隔离状态，为避免冲突统一
    收口到一个进程)。本程序纯读 Redis，不碰 PPro8。

本程序是把两份已有程序的逻辑组合起来用在新场景:
    - 内存 OrderBook 结构 / Redis 同步逻辑      参考 l2_alert_writer_hub.py
    - 声明式按日分区(PARTITION BY RANGE) + COPY 批量写入  参考 tos_trades_writer.py
    l2_alert_writer_hub.py 本身只用 trade_date 列 + 普通索引，没有真正按
    PostgreSQL 分区表切分；这次要的"按日自动分区"是 tos_trades_writer.py
    那一套，不是 l2_alert_writer_hub.py 的那一套，两者不是一回事。

数据流:
    ppro8_feed_hub.py
        ↓ 写入 Redis (ppro8:l2:{symbol}:bids/asks, ppro8:l1:{symbol})
    _sync_from_redis_loop()  每 --sync-interval 秒批量拉取，整体替换本地
    OrderBook 的 bids/asks/l1 (跟 l2_alert_writer_hub.py 完全一致的同步方式)
        ↓
    内存 OrderBook (SortedPriceLevels + bisect，结构不变)
        ├─ _raw_snapshot_loop()   每 --raw-interval 秒
        │     book.raw_dump() → 不过滤/不截断，每个 (symbol,side,price,mmid)
        │     一行，对应 Redis Hash 当时的原始内容
        │     ↓
        │   PostgreSQL {table_raw}  (按 snapshot_at 自动按日分区)
        │
        └─ _book_snapshot_loop()  每 --book-interval 秒
              book.snapshot() → 以 L1 中间价为锚点，±3%/$5 内取前
              --max-levels 档，按价位汇总所有 mmid 的总量(跟
              l2_alert_writer_hub.py 的大单检测用的是同一份聚合视图)
              ↓
            PostgreSQL {table_book}  (按 snapshot_at 自动按日分区)

⚠️ 数据精度的源头限制(不是本程序能绕开的):
    hub 写进 Redis 的 ppro8:l2:{symbol}:bids/asks 本身就是"当前状态"的
    Hash，撤单时 hub 直接 hdel，Redis 里不保留"这一档曾经存在过"的历史。
    所以"L2原始数据"的精度上限就是采样间隔 --raw-interval；两次采样之间
    同一档位的增删如果最终复原，是看不到的。如果需要逐笔级别的精度，
    必须改 hub 把 UDP 收到的每条 L2 更新都落一份原始日志，这是另一个
    量级的改动，不在本程序范围内。

用法:
    python l2_orderbook_writer.py --file BL.txt
    python l2_orderbook_writer.py --file BL.txt --table-raw market_data.l2_raw_quotes_bl --table-book market_data.l2_order_book_bl
    python l2_orderbook_writer.py --file BL.txt --raw-interval 5 --book-interval 1 --max-levels 10

依赖:
    pip install redis psycopg2-binary

环境变量 (可选，覆盖默认值):
    DB_HOST / DB_PORT / DB_NAME / DB_USER / DB_PASSWORD
    REDIS_HOST / REDIS_PORT / REDIS_PASSWORD
"""

import os
import sys
import time
import signal
import bisect
import logging
import argparse
import threading
import io
from datetime import datetime, timezone, timedelta, date
from typing import Optional, Dict, Tuple

try:
    import redis
    HAS_REDIS = True
except ImportError:
    HAS_REDIS = False
    print("错误: 未找到 redis 库，无法读取行情数据。pip install redis")

try:
    import psycopg2
    HAS_PSYCOPG2 = True
except ImportError:
    HAS_PSYCOPG2 = False
    print("错误: 未找到 psycopg2。pip install psycopg2-binary")

# ══════════════════════════════════════════════════════════════════
# 1. 参数
# ══════════════════════════════════════════════════════════════════

parser = argparse.ArgumentParser(description='PPro8 L2原始数据+订单簿写入程序(Redis消费版，按日自动分区)')
parser.add_argument('--file',        type=str,   required=True, help='股票白名单 txt 文件')
parser.add_argument('--max-levels',  type=int,   default=10,    help='订单簿每侧最多保留档数')
parser.add_argument('--sync-interval', type=float, default=0.5,
                    help='从Redis同步OrderBook的间隔秒')
parser.add_argument('--raw-interval',  type=float, default=5.0,
                    help='L2原始数据采样写库间隔秒(独立于sync-interval，控制写入量)')
parser.add_argument('--book-interval', type=float, default=1.0,
                    help='订单簿聚合快照采样写库间隔秒')
parser.add_argument('--partition-ahead-days', type=int, default=1,
                    help='提前创建未来几天的分区(默认1，即总是保证"今天+明天"两个分区已存在)')
parser.add_argument('--retain-days', type=int, default=0,
                    help='自动清理超过N天的旧分区，0=不清理(默认)，需要时设为正整数')
parser.add_argument('--table-raw',  type=str, default='market_data.l2_raw_quotes_bl',
                    help='L2原始数据目标表名(含schema)')
parser.add_argument('--table-book', type=str, default='market_data.l2_order_book_bl',
                    help='订单簿聚合数据目标表名(含schema)')
parser.add_argument('--market-open-hour', type=int, default=8,
                    help='开盘时间(本机时间,24小时制小时数,默认8)，早于此时间不写库')
# Redis 连接(读取 ppro8_feed_hub.py 写入的行情快照)
parser.add_argument('--redis-host',     type=str, default=os.getenv('REDIS_HOST', '127.0.0.1'))
parser.add_argument('--redis-port',     type=int, default=int(os.getenv('REDIS_PORT', '6379')))
parser.add_argument('--redis-db',       type=int, default=0)
parser.add_argument('--redis-password', type=str, default=os.getenv('REDIS_PASSWORD', None))
parser.add_argument('--key-prefix',     type=str, default='ppro8', help='Redis key 前缀(需与hub一致)')
args = parser.parse_args()

PFX = args.key_prefix

DB_CONFIG = {
    'host':     os.getenv('DB_HOST',     'localhost'),
    'port':     int(os.getenv('DB_PORT', '5432')),
    'dbname':   os.getenv('DB_NAME',     'ppro8_market_data'),
    'user':     os.getenv('DB_USER',     'postgres'),
    'password': os.getenv('DB_PASSWORD', 'postgres'),
    'connect_timeout': 10,
    # lock_timeout: 等不到锁(比如分区DDL被别的会话的事务卡住)就直接报错退出，
    # 不会无限期挂起看起来像没反应。statement_timeout 兜底防止任何单条语句
    # (包括COPY大批量写入)卡死整个连接。两者都可以用环境变量覆盖。
    'options': (
        f"-c lock_timeout={os.getenv('DB_LOCK_TIMEOUT_MS', '10000')} "
        f"-c statement_timeout={os.getenv('DB_STATEMENT_TIMEOUT_MS', '60000')}"
    ),
}

# ══════════════════════════════════════════════════════════════════
# 2. 日志
# ══════════════════════════════════════════════════════════════════

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(threadName)s] [%(levelname)s] %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S',
    stream=sys.stdout,
)
logger = logging.getLogger('l2_orderbook_writer')

_stop = threading.Event()

def _handle_signal(signum, _frame):
    logger.info("收到信号 %s，准备退出...", signal.Signals(signum).name)
    _stop.set()

signal.signal(signal.SIGINT, _handle_signal)
signal.signal(signal.SIGTERM, _handle_signal)

def is_market_open() -> bool:
    """本机时间是否已到开盘时间(--market-open-hour，默认8点)。"""
    return datetime.now().hour >= args.market_open_hour

# ══════════════════════════════════════════════════════════════════
# 3. 白名单加载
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
# 4. 内存订单簿 (与 l2_alert_writer_hub.py 完全一致的结构，原样复用)
# ══════════════════════════════════════════════════════════════════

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
        """用 Redis 快照整体替换某一侧簿子(bids 或 asks)。

        Redis Hash 里的内容本身就是当前完整状态(hub 收到撤单时已经 hdel
        掉了)，所以这里直接重建 SortedPriceLevels，而不是逐条比对 seq 做
        增量更新——避免本地残留 Redis 里早已不存在的旧价位。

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

    def raw_dump(self) -> list:
        """L2原始数据: 不做L1锚点过滤、不截断档数，每个(side,price,mmid)
        一条，对应当前 Redis Hash 的原始内容(因为 replace_l2_side 是整体
        替换，本地状态在每次同步后就是 Redis 内容的镜像)。
        返回 [(side, price, mmid, volume, seq), ...]，side 用 'B'/'A'
        (跟 Redis 原始字段值一致，不转译成 bid/ask)。"""
        out = []
        with self._lock:
            for sk in self.bids._keys:
                md = self.bids.get(sk)
                if not md:
                    continue
                p = -sk
                for mmid, pl in md.items():
                    out.append(('B', p, mmid, pl.volume, pl.seq))
            for sk in self.asks._keys:
                md = self.asks.get(sk)
                if not md:
                    continue
                for mmid, pl in md.items():
                    out.append(('A', sk, mmid, pl.volume, pl.seq))
        return out

    def snapshot(self) -> Tuple[list, list]:
        """订单簿聚合视图: 以L1中间价为锚点，±3%/$5内取前max_levels档，
        每档汇总所有mmid的总量。跟 l2_alert_writer_hub.py 的大单检测
        用的是同一份聚合逻辑(那边用它做中位数倍数判断，这里直接落库)。"""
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
                # 还没收到过这只股票的有效L1，没有锚点就不返回任何档位，
                # 比"假装有锚点但其实没过滤"更安全(详见 l2_alert_writer_hub.py
                # 对应注释)；等下一轮同步真的拿到 L1 数据后自然恢复。
                return [], []

            off = min(anchor * MAX_SP, MAX_ABS)
            lo, hi = anchor - off, anchor + off
            l1b, l1a = self.l1_bid, self.l1_ask
            bids, asks = [], []

            for k in self.bids._keys:
                p = -k
                if p > l1b > 0: continue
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
                if l1a > 0 and p < l1a: continue
                md = self.asks.get(k)
                if not md: continue
                mm = {m: pl.volume for m, pl in md.items()}
                asks.append([p, sum(mm.values()), mm])
                if len(asks) >= N: break

            return bids, asks

# ══════════════════════════════════════════════════════════════════
# 5. 从 Redis 同步 OrderBook (与 l2_alert_writer_hub.py 完全一致)
# ══════════════════════════════════════════════════════════════════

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

# ══════════════════════════════════════════════════════════════════
# 6. 数据库连接 (按 slot 分配独立连接，每个写入线程用自己专属的一条)
# ══════════════════════════════════════════════════════════════════
# psycopg2 的连接不是线程安全的：两个线程同时在同一条连接上跑 COPY/execute
# 会互相破坏对方的协议状态(典型症状: "no COPY in progress"、"current
# transaction is aborted")。tos_trades_writer.py / l2_alert_writer_hub.py
# 都只有一个线程写DB，从未暴露这个问题；这里原始L2和订单簿是两个独立线程
# 各自定时写，必须各用各的连接，不能共享一个全局连接对象。
# 每个 slot 独立连接 + 独立锁(锁本身只防同一slot内部的并发调用，不同slot
# 之间天然不会互相影响)。

_db_conns: dict = {}
_db_locks: dict = {
    'raw':   threading.Lock(),
    'book':  threading.Lock(),
    'maint': threading.Lock(),
}

def get_db_conn(slot: str = 'maint'):
    lock = _db_locks[slot]
    with lock:
        conn = _db_conns.get(slot)
        if conn is not None:
            try:
                if not conn.closed:
                    conn.cursor().execute('SELECT 1')
                    return conn
            except Exception:
                try: conn.close()
                except Exception: pass
                _db_conns.pop(slot, None)
        if not HAS_PSYCOPG2:
            return None
        try:
            conn = psycopg2.connect(**DB_CONFIG)
            conn.autocommit = False
            logger.info("DB 连接成功[%s]: %s:%s/%s", slot,
                        DB_CONFIG['host'], DB_CONFIG['port'], DB_CONFIG['dbname'])
            _db_conns[slot] = conn
            return conn
        except Exception as e:
            logger.error("DB 连接失败[%s]: %s", slot, e)
            return None

def _copy_escape(val: str) -> str:
    """COPY text 格式的字段内转义：反斜杠/Tab/换行需要转义，否则会被
    误解析成列分隔符或行结束符，把这一行数据错位到别的列里。"""
    return val.replace('\\', '\\\\').replace('\t', '\\t').replace('\n', '\\n').replace('\r', '\\r')

def _split_table(table: str):
    """'market_data.l2_raw_quotes_bl' -> ('market_data', 'l2_raw_quotes_bl')；
    不带schema则用public。"""
    if '.' in table:
        schema, name = table.split('.', 1)
    else:
        schema, name = 'public', table
    return schema, name

# ══════════════════════════════════════════════════════════════════
# 7. 按日分区管理 (与 tos_trades_writer.py 一致，抽成通用函数同时管两张表)
# ══════════════════════════════════════════════════════════════════

RAW_COLUMNS_SQL = """
    id          BIGSERIAL,
    symbol      TEXT          NOT NULL,
    side        TEXT          NOT NULL,   -- 'B' / 'A'，原始Redis字段值
    price       NUMERIC(18,6) NOT NULL,
    mmid        TEXT          NOT NULL,
    volume      BIGINT        NOT NULL,
    seq         BIGINT,
    snapshot_at TIMESTAMPTZ   NOT NULL
"""

BOOK_COLUMNS_SQL = """
    id          BIGSERIAL,
    symbol      TEXT          NOT NULL,
    side        TEXT          NOT NULL,   -- 'bid' / 'ask'，聚合视图语义
    level       SMALLINT      NOT NULL,   -- 1=最优价，依次递增
    price       NUMERIC(18,6) NOT NULL,
    volume      BIGINT        NOT NULL,   -- 该价位所有mmid汇总总量
    mmid_count  SMALLINT      NOT NULL,   -- 该价位有几个mmid挂单
    l1_bid      NUMERIC(18,6),
    l1_ask      NUMERIC(18,6),
    snapshot_at TIMESTAMPTZ   NOT NULL
"""

# 索引定义: [(索引名后缀, 列定义), ...]
# l2_raw_quotes_bl  最常见查法: 某只股票某时段的原始挂单明细；偶尔按mmid查
# l2_book_snapshot_bl 最常见查法: 某只股票某时刻的聚合盘口
RAW_INDEXES = [
    ('symbol_time', 'symbol, snapshot_at DESC'),
    ('mmid_time',   'mmid, snapshot_at DESC'),
]
BOOK_INDEXES = [
    ('symbol_time', 'symbol, snapshot_at DESC'),
]

def _verify_partitioned_table(conn, table: str, partition_col: str) -> bool:
    """确认 table 真的是按 partition_col 做 RANGE 分区的表，不是别的程序建的
    同名表。CREATE TABLE IF NOT EXISTS 只检查名字存不存在，不检查结构是否
    兼容——如果别的程序已经用这个名字建了张普通表，IF NOT EXISTS 会静默
    跳过，让脚本误以为"父表已就绪"，实际上后面创建分区会去操作一张根本没
    声明分区的表，导致 DDL 卡死，还会连带卡住那个其他程序原本对这张表的
    正常写入。这个校验就是为了在卡死之前直接报错退出。"""
    schema, name = _split_table(table)
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT a.attname
                FROM pg_class c
                JOIN pg_namespace n ON n.oid = c.relnamespace
                JOIN pg_partitioned_table pt ON pt.partrelid = c.oid
                JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = ANY(pt.partattrs)
                WHERE c.relname = %s AND n.nspname = %s
            """, (name, schema))
            cols = [row[0] for row in cur.fetchall()]
        conn.commit()  # 只读查询也要收尾事务，保持连接事务卫生一致
    except Exception as e:
        conn.rollback()
        logger.error("校验分区表结构失败 %s: %s", table, e)
        return False
    if partition_col not in cols:
        logger.error(
            "表 %s 已存在，但不是按 %s 做 RANGE 分区的表(实际分区键=%s)。"
            "很可能是别的程序建的同名表，结构不兼容——继续往下创建分区会"
            "导致 DDL 卡死，还可能连带卡住那个其他程序的正常写入。"
            "请换一个不冲突的表名(--table-raw / --table-book)。",
            table, partition_col, cols or '无(这根本不是分区表)')
        return False
    return True

def ensure_parent_table(conn, table: str, columns_sql: str) -> bool:
    """创建分区父表(若不存在)。按 snapshot_at 做 RANGE 分区(每天一个分区)，
    本身不存任何数据，必须先有对应日期的子分区才能写入。"""
    schema, name = _split_table(table)
    try:
        with conn.cursor() as cur:
            cur.execute(f'CREATE SCHEMA IF NOT EXISTS "{schema}"')
            cur.execute(f'''
                CREATE TABLE IF NOT EXISTS "{schema}"."{name}" (
                    {columns_sql}
                ) PARTITION BY RANGE (snapshot_at)
            ''')
        conn.commit()
    except Exception as e:
        conn.rollback()
        logger.error("创建父表失败 %s: %s", table, e)
        return False
    if not _verify_partitioned_table(conn, table, 'snapshot_at'):
        return False
    logger.info("父表已就绪: %s.%s (按 snapshot_at 按天分区，分区边界为 UTC 自然日)", schema, name)
    return True

def ensure_indexes(conn, table: str, index_defs: list):
    """在分区父表上建索引。

    安全考虑: 直接对父表跑一次性 CREATE INDEX 会级联到所有已存在的分区，
    对"今天"这种已经有大量数据在持续写入的分区，会长时间锁住，阻塞同时
    在跑的 COPY 写入(今天已经因为锁的问题出过一次事故，这里要避免重蹈)。
    正确做法:
      1. CREATE INDEX ... ON ONLY parent (...)   只在父表挂一个空的索引
         定义，不碰任何分区数据，瞬间完成。
      2. 对每个已存在的分区单独 CREATE INDEX CONCURRENTLY，不阻塞该分区
         上正在进行的读写。
      3. 用 ALTER INDEX ... ATTACH PARTITION 把每个分区索引挂回父索引。
    之后新建的分区(都是空分区，--partition-ahead-days 提前建的)会被 PG
    自动带上同一份索引定义，不需要再手动处理。
    index_defs: [(索引名后缀, 列定义), ...]"""
    schema, name = _split_table(table)
    for suffix, columns_sql in index_defs:
        idx_name = f"idx_{name}_{suffix}"

        try:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT indisvalid FROM pg_index i
                    JOIN pg_class c ON c.oid = i.indexrelid
                    JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE c.relname = %s AND n.nspname = %s
                """, (idx_name, schema))
                row = cur.fetchone()
            conn.commit()  # 只读查询也要收尾事务，否则后面切autocommit会报错
        except Exception as e:
            conn.rollback()
            logger.error("查询索引状态失败 %s: %s", idx_name, e)
            continue
        if row and row[0]:
            logger.info("索引已存在且有效，跳过: %s.%s", schema, idx_name)
            continue

        try:
            with conn.cursor() as cur:
                cur.execute(
                    f'CREATE INDEX IF NOT EXISTS "{idx_name}" '
                    f'ON ONLY "{schema}"."{name}" ({columns_sql})'
                )
            conn.commit()
        except Exception as e:
            conn.rollback()
            logger.error("创建分区索引定义失败 %s: %s", idx_name, e)
            continue

        try:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT child.relname
                    FROM pg_inherits
                    JOIN pg_class parent ON pg_inherits.inhparent = parent.oid
                    JOIN pg_class child  ON pg_inherits.inhrelid  = child.oid
                    JOIN pg_namespace ns ON parent.relnamespace    = ns.oid
                    WHERE parent.relname = %s AND ns.nspname = %s
                """, (name, schema))
                partitions = [r[0] for r in cur.fetchall()]
            conn.commit()  # 同上：必须先收尾事务，否则下面切autocommit会报错
        except Exception as e:
            conn.rollback()
            logger.error("查询分区列表失败 %s: %s", table, e)
            continue

        conn.autocommit = True   # CREATE INDEX CONCURRENTLY 不能在事务块里跑
        try:
            # 建索引是一次性维护操作，今天这种已经攒了大量数据的分区可能
            # 真的需要超过平时写入用的 statement_timeout(60秒默认)才能建完。
            # 临时关掉超时，建完这批索引后再恢复，不影响脚本平时写入用的
            # 超时保护。
            with conn.cursor() as cur:
                cur.execute("SET statement_timeout = 0")

            for part in partitions:
                part_idx = f"idx_{part}_{suffix}"
                try:
                    # 上次如果是被statement_timeout/手动取消打断的，会留下
                    # 一个indisvalid=false的无效索引对象。CREATE INDEX
                    # CONCURRENTLY IF NOT EXISTS 只看名字存不存在，看不出
                    # 它是不是无效的，会误判"已经建好"直接跳过——必须先查
                    # 出来手动删掉再重建，否则这个分区的索引永远建不成功。
                    with conn.cursor() as cur:
                        cur.execute("""
                            SELECT indisvalid FROM pg_index i
                            JOIN pg_class c ON c.oid = i.indexrelid
                            JOIN pg_namespace n ON n.oid = c.relnamespace
                            WHERE c.relname = %s AND n.nspname = %s
                        """, (part_idx, schema))
                        existing = cur.fetchone()
                    if existing and not existing[0]:
                        logger.warning(
                            "发现上次建索引失败/被取消遗留的无效索引 %s.%s，先删除重建",
                            schema, part_idx)
                        with conn.cursor() as cur:
                            cur.execute(
                                f'DROP INDEX CONCURRENTLY IF EXISTS "{schema}"."{part_idx}"')

                    with conn.cursor() as cur:
                        cur.execute(
                            f'CREATE INDEX CONCURRENTLY IF NOT EXISTS "{part_idx}" '
                            f'ON "{schema}"."{part}" ({columns_sql})'
                        )
                        cur.execute(
                            f'ALTER INDEX "{schema}"."{idx_name}" '
                            f'ATTACH PARTITION "{schema}"."{part_idx}"'
                        )
                    logger.info("分区索引已就绪: %s.%s", schema, part_idx)
                except Exception as e:
                    logger.error("分区索引创建/挂载失败 %s: %s", part_idx, e)
        finally:
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        f"SET statement_timeout = "
                        f"{os.getenv('DB_STATEMENT_TIMEOUT_MS', '60000')}")
            except Exception:
                pass
            conn.autocommit = False  # 恢复成脚本其余部分依赖的手动提交模式

        logger.info("索引已就绪: %s.%s (%s)，覆盖 %d 个已存在分区",
                    schema, idx_name, columns_sql, len(partitions))

def ensure_partition(conn, table: str, day: date) -> Optional[str]:
    """确保某个 UTC 自然日的分区表存在，分区名形如 l2_raw_quotes_bl_p20260625。
    幂等：CREATE TABLE IF NOT EXISTS，重复调用不会报错也不会重建。"""
    schema, name = _split_table(table)
    part_name = f"{name}_p{day.strftime('%Y%m%d')}"
    start = day.strftime('%Y-%m-%d')
    end = (day + timedelta(days=1)).strftime('%Y-%m-%d')
    try:
        with conn.cursor() as cur:
            cur.execute(
                f'CREATE TABLE IF NOT EXISTS "{schema}"."{part_name}" '
                f'PARTITION OF "{schema}"."{name}" '
                f'FOR VALUES FROM (%s) TO (%s)',
                (f"{start} 00:00:00+00", f"{end} 00:00:00+00"),
            )
        conn.commit()
        return part_name
    except Exception as e:
        conn.rollback()
        logger.error("创建分区 %s 失败: %s", part_name, e)
        return None

def ensure_partitions_ahead(conn, table: str):
    """保证'今天'到'今天+N天'(N=--partition-ahead-days)的分区全部存在。"""
    today = datetime.now(timezone.utc).date()
    for offset in range(0, args.partition_ahead_days + 1):
        d = today + timedelta(days=offset)
        part = ensure_partition(conn, table, d)
        if part:
            logger.info("分区已就绪: %s", part)

def drop_old_partitions(conn, table: str, retain_days: int):
    """删除超过 retain_days 天的旧分区。retain_days<=0 时不做任何事
    (默认关闭，需要显式设置 --retain-days 才会启用，避免意外删数据)。"""
    if retain_days <= 0:
        return
    schema, name = _split_table(table)
    cutoff = datetime.now(timezone.utc).date() - timedelta(days=retain_days)
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT child.relname
                FROM pg_inherits
                JOIN pg_class parent ON pg_inherits.inhparent = parent.oid
                JOIN pg_class child  ON pg_inherits.inhrelid  = child.oid
                JOIN pg_namespace ns ON parent.relnamespace    = ns.oid
                WHERE parent.relname = %s AND ns.nspname = %s
            """, (name, schema))
            children = [row[0] for row in cur.fetchall()]
        conn.commit()  # 只读查询也要收尾事务，避免遗留给后面的连接操作
    except Exception as e:
        logger.error("[分区清理] 查询子分区列表失败 %s: %s", table, e)
        try: conn.rollback()
        except Exception: pass
        return

    prefix = f"{name}_p"
    for child in children:
        if not child.startswith(prefix):
            continue
        date_str = child[len(prefix):]
        try:
            part_day = datetime.strptime(date_str, '%Y%m%d').date()
        except ValueError:
            continue
        if part_day >= cutoff:
            continue
        try:
            with conn.cursor() as cur:
                cur.execute(f'DROP TABLE IF EXISTS "{schema}"."{child}"')
            conn.commit()
            logger.info("[分区清理] 已删除过期分区 %s.%s (分区日期%s早于保留期%d天)",
                        schema, child, part_day, retain_days)
        except Exception as e:
            conn.rollback()
            logger.error("[分区清理] 删除 %s.%s 失败: %s", schema, child, e)

def _partition_maintenance_loop():
    """后台线程：每小时巡检一次，保证两张表未来几天的分区提前建好，
    并按需清理过期分区。跨天运行不会因为分区还没创建导致写入失败。"""
    while not _stop.wait(3600):
        conn = get_db_conn('maint')
        if conn is None:
            continue
        ensure_partitions_ahead(conn, args.table_raw)
        ensure_partitions_ahead(conn, args.table_book)
        drop_old_partitions(conn, args.table_raw, args.retain_days)
        drop_old_partitions(conn, args.table_book, args.retain_days)

# ══════════════════════════════════════════════════════════════════
# 8. 批量写入 (COPY，与 tos_trades_writer.py 一致)
# ══════════════════════════════════════════════════════════════════

_stats = {'raw_rows': 0, 'book_rows': 0}

def write_raw_rows(rows: list) -> int:
    """rows: [(symbol, side, price, mmid, volume, seq, snapshot_at_dt), ...]"""
    if not rows:
        return 0
    conn = get_db_conn('raw')
    if conn is None:
        return 0
    buf = io.StringIO()
    for symbol, side, price, mmid, volume, seq, snap_dt in rows:
        snap_str = snap_dt.strftime('%Y-%m-%d %H:%M:%S.%f%z')
        buf.write(
            f"{_copy_escape(symbol)}\t{side}\t{price:.6f}\t{_copy_escape(mmid)}\t"
            f"{volume}\t{seq}\t{snap_str}\n"
        )
    buf.seek(0)
    try:
        with conn.cursor() as cur:
            cur.copy_expert(
                f"COPY {args.table_raw} "
                f"(symbol, side, price, mmid, volume, seq, snapshot_at) "
                f"FROM STDIN WITH (FORMAT text)",
                buf,
            )
        conn.commit()
        _stats['raw_rows'] += len(rows)
        return len(rows)
    except Exception as e:
        logger.error("[原始L2] 写入失败(本批%d条回滚): %s", len(rows), e)
        try: conn.rollback()
        except Exception: pass
        return 0

def write_book_rows(rows: list) -> int:
    """rows: [(symbol, side, level, price, volume, mmid_count, l1_bid, l1_ask, snapshot_at_dt), ...]"""
    if not rows:
        return 0
    conn = get_db_conn('book')
    if conn is None:
        return 0
    NULL = '\\N'
    buf = io.StringIO()
    for symbol, side, level, price, volume, mmid_count, l1_bid, l1_ask, snap_dt in rows:
        snap_str = snap_dt.strftime('%Y-%m-%d %H:%M:%S.%f%z')
        l1b_str = f"{l1_bid:.6f}" if l1_bid else NULL
        l1a_str = f"{l1_ask:.6f}" if l1_ask else NULL
        buf.write(
            f"{_copy_escape(symbol)}\t{side}\t{level}\t{price:.6f}\t{volume}\t"
            f"{mmid_count}\t{l1b_str}\t{l1a_str}\t{snap_str}\n"
        )
    buf.seek(0)
    try:
        with conn.cursor() as cur:
            cur.copy_expert(
                f"COPY {args.table_book} "
                f"(symbol, side, level, price, volume, mmid_count, l1_bid, l1_ask, snapshot_at) "
                f"FROM STDIN WITH (FORMAT text)",
                buf,
            )
        conn.commit()
        _stats['book_rows'] += len(rows)
        return len(rows)
    except Exception as e:
        logger.error("[订单簿] 写入失败(本批%d条回滚): %s", len(rows), e)
        try: conn.rollback()
        except Exception: pass
        return 0

# ══════════════════════════════════════════════════════════════════
# 9. 采样写库主循环
# ══════════════════════════════════════════════════════════════════

def _raw_snapshot_loop():
    logger.info("L2原始数据采样线程启动，间隔 %.1fs", args.raw_interval)
    while not _stop.is_set():
        t0 = time.monotonic()
        if is_market_open():
            snap_dt = datetime.now(timezone.utc)
            with _books_lock:
                syms = list(_books.keys())
            rows = []
            for sym in syms:
                b = _books.get(sym)
                if not b:
                    continue
                for side, price, mmid, volume, seq in b.raw_dump():
                    rows.append((sym, side, price, mmid, volume, seq, snap_dt))
            if rows:
                write_raw_rows(rows)
        elapsed = time.monotonic() - t0
        _stop.wait(max(0.0, args.raw_interval - elapsed))

def _book_snapshot_loop():
    logger.info("订单簿快照线程启动，间隔 %.1fs，每侧最多 %d 档",
                args.book_interval, args.max_levels)
    while not _stop.is_set():
        t0 = time.monotonic()
        if is_market_open():
            snap_dt = datetime.now(timezone.utc)
            with _books_lock:
                syms = list(_books.keys())
            rows = []
            for sym in syms:
                b = _books.get(sym)
                if not b:
                    continue
                bids, asks = b.snapshot()
                l1_bid, l1_ask = b.l1_bid, b.l1_ask
                for level, lv in enumerate(bids, 1):
                    price, volume, mm = lv
                    rows.append((sym, 'bid', level, price, volume, len(mm), l1_bid, l1_ask, snap_dt))
                for level, lv in enumerate(asks, 1):
                    price, volume, mm = lv
                    rows.append((sym, 'ask', level, price, volume, len(mm), l1_bid, l1_ask, snap_dt))
            if rows:
                write_book_rows(rows)
        elapsed = time.monotonic() - t0
        _stop.wait(max(0.0, args.book_interval - elapsed))

# ══════════════════════════════════════════════════════════════════
# 10. 心跳
# ══════════════════════════════════════════════════════════════════

def _heartbeat_loop():
    while not _stop.is_set():
        _stop.wait(30)
        logger.info("[心跳] 累计写入: 原始L2=%d  订单簿=%d",
                    _stats['raw_rows'], _stats['book_rows'])

# ══════════════════════════════════════════════════════════════════
# 11. 入口
# ══════════════════════════════════════════════════════════════════

def main():
    logger.info("=" * 60)
    logger.info("PPro8 L2 Raw + OrderBook Writer (Redis 消费版)")
    logger.info("Redis: %s:%s/%s  前缀=%s", args.redis_host, args.redis_port, args.redis_db, PFX)
    logger.info("DB:    %s:%s/%s", DB_CONFIG['host'], DB_CONFIG['port'], DB_CONFIG['dbname'])
    logger.info("表:    原始=%s  订单簿=%s", args.table_raw, args.table_book)
    logger.info("间隔:  同步=%.1fs  原始采样=%.1fs  订单簿采样=%.1fs  每侧%d档",
                args.sync_interval, args.raw_interval, args.book_interval, args.max_levels)
    logger.info("规则:  开盘时间>=%d点才写入数据库", args.market_open_hour)
    logger.info("分区:  提前%d天  保留策略=%s", args.partition_ahead_days,
                f"{args.retain_days}天" if args.retain_days > 0 else "不自动清理")
    logger.info("=" * 60)

    symbols = load_symbols()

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

    if check_hub_alive():
        logger.info("检测到 ppro8_feed_hub 心跳正常")
    else:
        logger.warning("未检测到 ppro8_feed_hub 心跳，行情数据可能为空或已过期。"
                        "请确认 ppro8_feed_hub.py 正在运行，"
                        "且 --redis-host/--key-prefix 与本程序一致。")

    conn = get_db_conn('maint')
    if conn is None:
        logger.error("DB 连接失败，无法写入，退出")
        sys.exit(1)
    if not ensure_parent_table(conn, args.table_raw, RAW_COLUMNS_SQL):
        sys.exit(1)
    if not ensure_parent_table(conn, args.table_book, BOOK_COLUMNS_SQL):
        sys.exit(1)
    ensure_partitions_ahead(conn, args.table_raw)
    ensure_partitions_ahead(conn, args.table_book)
    ensure_indexes(conn, args.table_raw, RAW_INDEXES)
    ensure_indexes(conn, args.table_book, BOOK_INDEXES)

    # 先跑一轮同步，确保两个采样线程启动时本地 OrderBook 已有数据
    logger.info("首轮 Redis 同步中...")
    t0 = time.monotonic()
    BATCH = 200
    for i in range(0, len(symbols), BATCH):
        _sync_one_batch(r, symbols[i:i + BATCH])
    logger.info("首轮同步完成，耗时 %.1fs", time.monotonic() - t0)

    threads = [
        threading.Thread(target=_sync_from_redis_loop, args=(symbols,),
                          daemon=True, name='RedisSync'),
        threading.Thread(target=_raw_snapshot_loop, daemon=True, name='RawSnapshot'),
        threading.Thread(target=_book_snapshot_loop, daemon=True, name='BookSnapshot'),
        threading.Thread(target=_partition_maintenance_loop, daemon=True, name='PartitionMaint'),
        threading.Thread(target=_heartbeat_loop, daemon=True, name='Heartbeat'),
    ]
    for t in threads:
        t.start()

    logger.info("系统就绪 (Ctrl+C 停止)")
    try:
        while not _stop.is_set():
            time.sleep(1)
    finally:
        _stop.set()
        logger.info("退出。累计写入: 原始L2=%d  订单簿=%d",
                    _stats['raw_rows'], _stats['book_rows'])

if __name__ == '__main__':
    main()
