"""
PPro8 Last-Price Writer — 实时最新价表维护 (PostgreSQL)
=========================================================

读取 ppro8_feed_hub.py 写入 Redis 的 TOS Stream,把每只股票的
"最后成交价"维护到:

  1. Redis Hash  ppro8:last_price        sym -> "<price>"
     - 热路径,下游读最新价唯一入口。HGET 亚毫秒返回。
  2. Redis Hash  ppro8:last_price_meta   sym -> JSON{price,size,ts,market_time}
     - 需要看时间戳/成交量的下游用这个。
  3. PostgreSQL  market_data.last_price  每只股票一行,持续 UPSERT。
     - 只保留每只股票的"最新成交价"快照,不保留历史成交。
     - 进程重启 / SQL 查询 / 跨进程共享用。

DB 连接配置与 active_trading_detector.py 完全一致(环境变量 DB_HOST/
DB_PORT/DB_NAME/DB_USER/DB_PASSWORD),库结构沿用 market_data schema 风格。

为什么数据源用 TOS,不用 L1 / GetLv1:
  - GetLv1 是 HTTP 轮询(hub 默认 30s)→ 延迟最大
  - L1 (BidPrice/AskPrice) 是 BBO 报价,不是成交价
  - TOS Type=0 是实时成交,语义最准、延迟最低
  (不动 hub 是有意的: hub 已经把 TOS 写进 Redis Stream 了,本程序只挂
   在 Redis 后面,hub 重启/出问题不影响下游读最新价的语义。)

延迟链路 (本机 Redis + 本机 Postgres):
  PPro8 ─UDP─> Hub ─XADD─> Stream ─XREAD BLOCK 0─> 本进程内存 dict
                                                       │
                                  50ms 攒批 ───────────┴─────── 1s 攒批
                                       ↓                            ↓
                              Redis Hash (HGET 读)         Postgres UPSERT
                              (亚毫秒,下游热路径)         (持久化,冷路径)

下游用法 (Python):
    import redis, json
    r = redis.Redis(decode_responses=True)
    # 单只 (亚毫秒)
    px = float(r.hget('ppro8:last_price', 'AAPL.NQ'))
    # 全表快照
    px_map = r.hgetall('ppro8:last_price')
    # 想看时间戳/成交量
    meta = json.loads(r.hget('ppro8:last_price_meta', 'AAPL.NQ'))

下游用法 (SQL):
    SELECT symbol, price, ts FROM market_data.last_price WHERE symbol='AAPL.NQ';
    SELECT * FROM market_data.last_price ORDER BY updated_at DESC LIMIT 20;

启动:
    python ppro8_last_price_writer.py
    python ppro8_last_price_writer.py --redis-unix-socket /tmp/redis.sock

依赖:
    pip install redis psycopg2-binary
    需要 ppro8_feed_hub.py 已经在跑。

环境变量 (与 active_trading_detector.py 共用):
    DB_HOST / DB_PORT / DB_NAME / DB_USER / DB_PASSWORD
    REDIS_HOST / REDIS_PORT / REDIS_PASSWORD
"""

import os
import sys
import time
import json
import signal
import logging
import argparse
import datetime
import threading

try:
    import redis
except ImportError:
    print("错误: 未找到 redis 库。pip install redis")
    sys.exit(1)

try:
    import psycopg2
    import psycopg2.extras
except ImportError:
    print("错误: 未找到 psycopg2。pip install psycopg2-binary")
    sys.exit(1)

# ══════════════════════════════════════════════════════════════════
# 1. 参数
# ══════════════════════════════════════════════════════════════════

parser = argparse.ArgumentParser(description='PPro8 最新价 → Redis Hash + PostgreSQL 表')
# Redis
parser.add_argument('--redis-host',     type=str, default=os.getenv('REDIS_HOST', '127.0.0.1'))
parser.add_argument('--redis-port',     type=int, default=int(os.getenv('REDIS_PORT', '6379')))
parser.add_argument('--redis-db',       type=int, default=0)
parser.add_argument('--redis-password', type=str, default=os.getenv('REDIS_PASSWORD'))
parser.add_argument('--redis-unix-socket', type=str, default=None,
                    help='Redis UNIX 域套接字路径 (本机部署比 TCP 再省 ~0.1ms)')
parser.add_argument('--key-prefix',     type=str, default='ppro8',
                    help='Redis key 前缀 (需与 hub 一致)')
# Postgres
parser.add_argument('--table', type=str,
                    default='market_data.last_price',
                    help='最新价表名 (含 schema)')
# 延迟调节
parser.add_argument('--db-flush-interval',    type=float, default=1.0,
                    help='Postgres 落库间隔(秒)。越大越省 DB IO,越小越实时')
parser.add_argument('--redis-flush-interval', type=float, default=0.05,
                    help='Redis Hash 刷新间隔(秒)。决定下游 HGET 看到的延迟下限')
parser.add_argument('--xread-block-ms', type=int, default=500,
                    help='XREAD BLOCK 毫秒,越短关闭越快、空转越多')
parser.add_argument('--xread-count',    type=int, default=200,
                    help='每次 XREAD 单流最多取多少条')
parser.add_argument('--chunk-size',     type=int, default=200,
                    help='每个 XREAD 线程订阅的股票数')
parser.add_argument('--upsert-page-size', type=int, default=500,
                    help='execute_values 批量大小')
parser.add_argument('--hub-wait-timeout', type=float, default=30.0)
args = parser.parse_args()

PFX           = args.key_prefix
LAST_KEY      = f"{PFX}:last_price"
LAST_META_KEY = f"{PFX}:last_price_meta"
HUB_SYMS_KEY  = f"{PFX}:hub:symbols"
HUB_HB_KEY    = f"{PFX}:hub:heartbeat"

# Postgres 连接配置 (与 active_trading_detector.py 同套环境变量)
DB_CONFIG = {
    'host':     os.getenv('DB_HOST',     'localhost'),
    'port':     int(os.getenv('DB_PORT', '5432')),
    'dbname':   os.getenv('DB_NAME',     'ppro8_market_data'),
    'user':     os.getenv('DB_USER',     'postgres'),
    'password': os.getenv('DB_PASSWORD', 'postgres'),
    'connect_timeout': 10,
}

# ══════════════════════════════════════════════════════════════════
# 2. 日志
# ══════════════════════════════════════════════════════════════════

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S',
    stream=sys.stdout,
)
logger = logging.getLogger('last_price')

# ══════════════════════════════════════════════════════════════════
# 3. Redis 连接池 (优先 UNIX socket)
# ══════════════════════════════════════════════════════════════════

if args.redis_unix_socket:
    _pool = redis.ConnectionPool(
        connection_class=redis.UnixDomainSocketConnection,
        path=args.redis_unix_socket, db=args.redis_db,
        password=args.redis_password, decode_responses=True,
        max_connections=64,
    )
    _conn_desc = f"unix://{args.redis_unix_socket}"
else:
    _pool = redis.ConnectionPool(
        host=args.redis_host, port=args.redis_port, db=args.redis_db,
        password=args.redis_password, decode_responses=True,
        max_connections=64, socket_keepalive=True,
    )
    _conn_desc = f"tcp://{args.redis_host}:{args.redis_port}/{args.redis_db}"

def get_redis() -> 'redis.Redis':
    return redis.Redis(connection_pool=_pool)

_stop = threading.Event()

# ══════════════════════════════════════════════════════════════════
# 4. 内存最新价表 (热缓存)
# ══════════════════════════════════════════════════════════════════
# TOS 消费 → _latest[sym] = (price, size, ts, market_time)
# 同时把 sym 加进 _redis_dirty / _db_dirty 两个集合。
# Redis flush(50ms) 和 DB flush(1s) 各消费各的脏位,互不影响。
# DB 偶尔慢一拍,不会让下游读最新价跟着抖。

_latest:      dict = {}
_redis_dirty: set  = set()
_db_dirty:    set  = set()
_lock = threading.Lock()

# ══════════════════════════════════════════════════════════════════
# 5. PostgreSQL 连接 & 建表
# ══════════════════════════════════════════════════════════════════
# 复用 active_trading_detector.py 的连接管理模式:
#   - 全局 _db_conn,SELECT 1 健康检查
#   - 失败时关掉重连
#   - autocommit=False,显式 commit/rollback

_db_conn = None
_db_conn_lock = threading.Lock()

def get_db_conn():
    """返回可用的 Postgres 连接,失败时返回 None (调用方自行 retry)。"""
    global _db_conn
    with _db_conn_lock:
        if _db_conn is not None:
            try:
                if not _db_conn.closed:
                    with _db_conn.cursor() as cur:
                        cur.execute('SELECT 1')
                    return _db_conn
            except Exception:
                try: _db_conn.close()
                except Exception: pass
                _db_conn = None
        try:
            _db_conn = psycopg2.connect(**DB_CONFIG)
            _db_conn.autocommit = False
            logger.info("DB 连接成功: %s:%d/%s",
                        DB_CONFIG['host'], DB_CONFIG['port'], DB_CONFIG['dbname'])
            return _db_conn
        except Exception as e:
            logger.error("DB 连接失败: %s", e)
            return None

# 表结构说明:
#   symbol       PPro8 格式的代码 (AAPL.NQ / 0700.HK 等)
#   price        NUMERIC(20,6) 保留 6 位小数,行情常见 4 位足够,留 2 位余量
#                (期货价格换算后小数位可能更多)
#   size         最新一笔成交股数
#   market_time  PPro8 的 MarketTime 字符串原样保留 (HH:MM:SS.sss)
#   ts           成交时刻 (从 TOS Stream 的 ts 字段转 TIMESTAMPTZ)
#   updated_at   本进程把这行写进 DB 的时刻
# 主键 symbol,做 UPSERT。

CREATE_TABLE_SQL = """
CREATE SCHEMA IF NOT EXISTS market_data;

CREATE TABLE IF NOT EXISTS {table} (
    symbol       VARCHAR(20)   NOT NULL,
    price        NUMERIC(20,6) NOT NULL,
    size         INTEGER,
    market_time  VARCHAR(20),
    ts           TIMESTAMPTZ   NOT NULL,
    updated_at   TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    PRIMARY KEY (symbol)
);

CREATE INDEX IF NOT EXISTS ix_{idx_table}_updated_at
    ON {table} (updated_at DESC);
"""

def ensure_table(conn):
    # market_data.last_price → last_price (索引名只用表名段)
    idx_table = args.table.split('.')[-1]
    try:
        with conn.cursor() as cur:
            cur.execute(CREATE_TABLE_SQL.format(table=args.table, idx_table=idx_table))
        conn.commit()
        logger.info("表已就绪: %s", args.table)
    except Exception as e:
        logger.error("建表失败: %s", e)
        try: conn.rollback()
        except Exception: pass
        raise

def truncate_table(conn):
    try:
        with conn.cursor() as cur:
            cur.execute(f"TRUNCATE TABLE {args.table};")
        conn.commit()
        logger.info("已清空表: %s", args.table)
    except Exception as e:
        logger.error("清空表失败: %s", e)
        try: conn.rollback()
        except Exception: pass

# UPSERT: WHERE EXCLUDED.ts >= {table}.ts 防止乱序的旧数据覆盖新数据。
# (TOS 一般按时间顺序到达,但极端情况下网络抖动可能造成乱序)
UPSERT_SQL = """
INSERT INTO {table} (symbol, price, size, market_time, ts, updated_at)
VALUES %s
ON CONFLICT (symbol) DO UPDATE SET
    price       = EXCLUDED.price,
    size        = EXCLUDED.size,
    market_time = EXCLUDED.market_time,
    ts          = EXCLUDED.ts,
    updated_at  = EXCLUDED.updated_at
WHERE EXCLUDED.ts >= {table}.ts
"""

# ══════════════════════════════════════════════════════════════════
# 6. 等待 Hub 就绪并拿到 symbol 列表
# ══════════════════════════════════════════════════════════════════

def wait_for_hub() -> list:
    r = get_redis()
    t0 = time.time()
    while time.time() - t0 < args.hub_wait_timeout and not _stop.is_set():
        hb = r.get(HUB_HB_KEY)
        if hb:
            syms = sorted(r.smembers(HUB_SYMS_KEY))
            if syms:
                logger.info("Hub 已就绪,共 %d 只股票", len(syms))
                return syms
        logger.info("等待 Hub (heartbeat=%s) ...", hb)
        time.sleep(1.0)
    logger.error("等待 Hub 超时,请确认 ppro8_feed_hub 已启动")
    sys.exit(1)

# ══════════════════════════════════════════════════════════════════
# 7. TOS Stream 消费 (核心,热路径)
# ══════════════════════════════════════════════════════════════════
# 多个 chunk 线程并行 XREAD,每个 chunk 监听 chunk_size 只股票的 TOS Stream。
# 单个 XREAD 流个数太多 (>~500) 会拖慢响应,所以切片成多个并行。
#
# 第一次用 '$' = "只读新增不读历史";后续记住每个流的 last_id,
# 这样 hub 在我们启动前已经塞了几百条历史 TOS 也不会被回放。

def tos_consume_loop(symbols: list):
    chunks = [symbols[i:i + args.chunk_size]
              for i in range(0, len(symbols), args.chunk_size)]
    logger.info("TOS 消费: %d 个 chunk × ~%d 只 (每 chunk 一个 XREAD 线程)",
                len(chunks), args.chunk_size)
    threads = []
    for idx, ck in enumerate(chunks):
        t = threading.Thread(target=_tos_consume_chunk, args=(idx, ck),
                             daemon=True, name=f'TOS-c{idx}')
        t.start()
        threads.append(t)
    
    # 避免 Windows 下无超时的 t.join() 阻塞主线程导致无法响应 Ctrl+C
    while not _stop.is_set():
        _stop.wait(1.0)

def _tos_consume_chunk(idx: int, syms: list):
    r = get_redis()
    streams: dict = {f"{PFX}:tos:{s}": '$' for s in syms}
    logger.info("[chunk-%d] 启动,监听 %d 只", idx, len(syms))
    while not _stop.is_set():
        try:
            resp = r.xread(streams, count=args.xread_count,
                           block=args.xread_block_ms)
        except redis.RedisError as e:
            logger.error("[chunk-%d] XREAD 错误: %s", idx, e)
            time.sleep(0.5)
            continue
        if not resp:
            continue
        # 锁外预解析,锁内只 dict 赋值,缩短临界区
        # 由于只维护"最新价"快照,每个流只取最后一条(最新),
        # 中间漏掉的成交价对当前快照无意义。
        updates: list = []
        for key, msgs in resp:
            # key 形如 'ppro8:tos:AAPL.NQ'
            sym = key.rsplit(':', 1)[1]
            last_id, last_fields = msgs[-1]
            streams[key] = last_id
            try:
                price = float(last_fields['price'])
            except (KeyError, ValueError, TypeError):
                continue
            if price <= 0:
                continue
            try:    size = int(last_fields.get('size') or 0)
            except: size = 0
            try:    ts = float(last_fields.get('ts') or time.time())
            except: ts = time.time()
            mt = last_fields.get('market_time', '')
            updates.append((sym, price, size, ts, mt))
        if not updates:
            continue
        with _lock:
            for sym, price, size, ts, mt in updates:
                _latest[sym] = (price, size, ts, mt)
                _redis_dirty.add(sym)
                _db_dirty.add(sym)

# ══════════════════════════════════════════════════════════════════
# 8. Redis Hash 刷新 (热路径,默认 50ms)
# ══════════════════════════════════════════════════════════════════

def _flush_redis_once(r: 'redis.Redis') -> int:
    with _lock:
        if not _redis_dirty:
            return 0
        pending = {s: _latest[s] for s in _redis_dirty if s in _latest}
        _redis_dirty.clear()
    if not pending:
        return 0
    try:
        price_map = {s: f"{v[0]:.6f}" for s, v in pending.items()}
        meta_map  = {s: json.dumps({
            'price': v[0], 'size': v[1], 'ts': v[2], 'market_time': v[3],
        }, separators=(',', ':')) for s, v in pending.items()}
        pipe = r.pipeline(transaction=False)
        pipe.hset(LAST_KEY,      mapping=price_map)
        pipe.hset(LAST_META_KEY, mapping=meta_map)
        pipe.execute()
        return len(pending)
    except Exception as e:
        logger.error("Redis flush 失败: %s", e)
        # 失败的 symbol 不重新加回 dirty: 下一条 TOS 会再写一次,
        # 不需要保证"每条都到",只需要保证"最新那条尽快到"。
        return 0

def redis_flush_loop():
    r = get_redis()
    while not _stop.is_set():
        time.sleep(args.redis_flush_interval)
        _flush_redis_once(r)
    try: _flush_redis_once(r)
    except Exception: pass

# ══════════════════════════════════════════════════════════════════
# 9. Postgres 落库 (冷路径,默认 1s)
# ══════════════════════════════════════════════════════════════════
# 对脏 symbol 做 UPSERT。即便 DB 卡 100ms,只是 SQL 表晚 100ms 看到,
# Redis Hash 热路径不受影响。
# 失败时把脏位放回去,下次重试(避免短暂网络抖动丢数据)。

def _flush_db_once() -> int:
    with _lock:
        if not _db_dirty:
            return 0
        pending = {s: _latest[s] for s in _db_dirty if s in _latest}
        _db_dirty.clear()
    if not pending:
        return 0

    conn = get_db_conn()
    if conn is None:
        with _lock:
            _db_dirty.update(pending.keys())
        return 0

    now_dt = datetime.datetime.now(datetime.timezone.utc)
    # ts (float, Unix 秒) → datetime,psycopg2 自动适配成 TIMESTAMPTZ
    def _to_dt(ts: float) -> datetime.datetime:
        return datetime.datetime.fromtimestamp(ts, tz=datetime.timezone.utc)

    rows = [
        (s, v[0], v[1], v[3], _to_dt(v[2]), now_dt)
        for s, v in pending.items()
    ]

    try:
        with conn.cursor() as cur:
            psycopg2.extras.execute_values(
                cur, UPSERT_SQL.format(table=args.table),
                rows, page_size=args.upsert_page_size,
            )
        conn.commit()
        return len(rows)
    except Exception as e:
        logger.error("DB 写入失败: %s", e)
        try: conn.rollback()
        except Exception: pass
        # 失败时放回脏位,下次重试
        with _lock:
            _db_dirty.update(pending.keys())
        return 0

def db_flush_loop():
    while not _stop.is_set():
        time.sleep(args.db_flush_interval)
        n = _flush_db_once()
        if n:
            logger.info("DB UPSERT %d 行", n)
    try:
        n = _flush_db_once()
        if n:
            logger.info("DB UPSERT %d 行 (退出前)", n)
    except Exception: pass

# ══════════════════════════════════════════════════════════════════
# 10. 信号处理
# ══════════════════════════════════════════════════════════════════

def _handle_signal(signum, _frame):
    logger.info("收到信号 %s,准备退出...", signal.Signals(signum).name)
    _stop.set()

signal.signal(signal.SIGTERM, _handle_signal)
signal.signal(signal.SIGINT,  _handle_signal)

# ══════════════════════════════════════════════════════════════════
# 11. 入口
# ══════════════════════════════════════════════════════════════════

def main():
    logger.info("=" * 60)
    logger.info("PPro8 最新价表 (PostgreSQL 版)")
    logger.info("Redis: %s  前缀=%s", _conn_desc, PFX)
    logger.info("DB:    %s:%d/%s  表=%s",
                DB_CONFIG['host'], DB_CONFIG['port'], DB_CONFIG['dbname'],
                args.table)
    logger.info("热路径: Redis Hash `%s` (刷新 %.0fms)",
                LAST_KEY, args.redis_flush_interval * 1000)
    logger.info("冷路径: Postgres `%s` (落库 %.1fs)",
                args.table, args.db_flush_interval)
    logger.info("=" * 60)

    # 自检 Redis
    try:
        get_redis().ping()
        logger.info("Redis 连接成功")
    except Exception as e:
        logger.error("Redis 连接失败: %s", e)
        sys.exit(1)

    # 自检 Postgres + 建表
    conn = get_db_conn()
    if conn is None:
        logger.error("DB 连接失败,退出")
        sys.exit(1)
    ensure_table(conn)
    truncate_table(conn)

    # 等 hub
    symbols = wait_for_hub()

    # 非 daemon 线程,主流程退出时 join,保证最后一次 flush 跑完
    flush_threads = [
        threading.Thread(target=redis_flush_loop, name='RedisFlush'),
        threading.Thread(target=db_flush_loop,    name='DBFlush'),
    ]
    for t in flush_threads:
        t.start()

    logger.info("最新价表运行中 (Ctrl+C 停止)")
    try:
        tos_consume_loop(symbols)   # 阻塞直到 _stop
    finally:
        _stop.set()
        for t in flush_threads:
            t.join(timeout=max(args.db_flush_interval,
                               args.redis_flush_interval) + 3.0)
        try:
            if _db_conn is not None and not _db_conn.closed:
                _db_conn.close()
        except Exception: pass
        logger.info("已退出")

if __name__ == '__main__':
    main()
