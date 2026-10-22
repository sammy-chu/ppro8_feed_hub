"""
PPro8 TOS 成交写入程序 (Redis 消费版)

不直接向 PPro8 发送 Register/SetOutput/Deregister，也不绑定 UDP 端口监听
TOS —— 这些只有 ppro8_feed_hub.py 一个进程会做(原因见该文件的说明: PPro8
的订阅命令只用 symbol+feedtype 定位，没有客户端标识字段，多进程并发调用
时无法确认服务端是否按调用者隔离状态，为避免冲突统一收口到一个进程)。

本程序是上一版 tos_trades_writer.py(直连 PPro8 订阅版)的替代版本：上一版
会和 ppro8_feed_hub.py 抢 SetOutput，导致 hub 那边断流(已在实际运行中
观察到，HQ.BL 等股票的 TOS 数据冻结了 65 分钟)。这一版改用跟
active_trading_detector.py 一样的模式：纯读 Redis，不碰 PPro8。

数据流:
    ppro8_feed_hub.py
        ↓ 写入 Redis (ppro8:tos:{symbol} Stream:
                       price/size/ts/market_time/condition/tick/mmid/side)
    本程序每 --interval 秒批量读取全部白名单的新增TOS成交(增量游标,
    跟 active_trading_detector.py 一样用 XRANGE，避免重复处理同一条)
        ↓
    PostgreSQL  tos_trades (逐笔成交历史，不去重、不覆盖，持续增长)

⚠️ 前提条件: ppro8_feed_hub.py 必须已经更新到会往 Stream 里写
    market_time/condition/tick/mmid/side 这五个字段的版本(配套的
    ppro8_feed_hub.py 已经改好)。如果 hub 还是旧版本，这五个字段在
    Redis 里不存在，本程序会把它们当空字符串处理，最终这几列全是 NULL，
    和没改之前没有区别。

字段映射(Redis Stream 字段 → tos_trades 列):
    symbol        → symbol         (Stream key 自带)
    market_time   → market_time 和 trade_time（两列存同一个值，已确认
                    trade_time 是 market_time 的别名列，不是独立字段）
    price         → price
    size          → size
    condition     → condition
    tick          → tick      （hub 已经按官方字段名 MmId/原始 Tick 读取，
                                这里不需要再做大小写兼容或 tick rule 推断，
                                hub 写进 Redis 的就是 PPro8 原始值）
    mmid          → mmid
    side          → side      （同上，hub 写的是原始值；如果某条记录的
                                原始 Side 本身就是空，这里也保持空，不在
                                本程序里二次推断，避免两层推断逻辑打架）
    (处理瞬间)    → local_time    (不带时区，处理这条 Redis 记录时的本机时间)
    (写入瞬间)    → received_at / created_at
                                  （两列存同一个值：程序在这一批数据
                                  落库时生成的时间戳，已与用户确认两者
                                  相等）

防重复机制:
    游标(每个symbol在Stream里读到的最后一个entry-id)保存在内存里，
    每次都是"上次游标之后"的增量读取，不会重复处理同一条成交。
    进程重启后游标会从 0 重新开始，会把 Stream 里当前还留存的全部历史
    （受 ppro8_feed_hub.py 的 --tos-stream-max 截断长度限制）重新写入
    一次——如果你需要"进程重启不重复入库"，需要把游标也持久化到 Redis
    或数据库，目前这版和 active_trading_detector.py 一样是内存游标，
    重启会重新消费当前 Stream 里还留着的部分。

用法:
    tos_trades_bl 表
    python tos_trades_writer.py --file BL.txt --interval 1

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
import logging
import argparse
import threading
import io
from datetime import datetime, timezone, timedelta, date
from typing import Optional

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

# ══════════════════════════════════════════════
# 1. 参数
# ══════════════════════════════════════════════

parser = argparse.ArgumentParser(description='PPro8 TOS Writer(Redis消费版，写入 tos_trades 表)')
parser.add_argument('--file',        type=str, required=True,  help='股票白名单 txt 文件')
parser.add_argument('--interval',    type=float, default=1.0,  help='轮询间隔秒(默认1秒)')
parser.add_argument('--table',       type=str, default='market_data.tos_trades_bl', help='目标表名(含schema)')
parser.add_argument('--batch-size',  type=int, default=200,    help='单只股票单次XRANGE最多读取条数')
parser.add_argument('--partition-ahead-days', type=int, default=1,
                    help='提前创建未来几天的分区(默认1，即总是保证"今天+明天"两个分区已存在)')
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
}

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(threadName)s] [%(levelname)s] %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S',
    stream=sys.stdout,
)
logger = logging.getLogger('tos_trades_writer')

_stop = threading.Event()

def _handle_signal(signum, _frame):
    logger.info("收到信号 %s，准备退出...", signal.Signals(signum).name)
    _stop.set()

signal.signal(signal.SIGINT, _handle_signal)
signal.signal(signal.SIGTERM, _handle_signal)

# ══════════════════════════════════════════════
# 2. 白名单
# ══════════════════════════════════════════════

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

# ══════════════════════════════════════════════
# 3. Redis 连接
# ══════════════════════════════════════════════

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

# ══════════════════════════════════════════════
# 4. 增量读取 TOS Stream（游标方式，跟 active_trading_detector.py 一致）
# ══════════════════════════════════════════════

_tos_cursor: dict = {}   # symbol -> 上次读到的 Stream entry-id
_tos_cursor_lock = threading.Lock()

# 统计
_stats = {'entries': 0, 'rows': 0}


def _poll_tos_batch(r: 'redis.Redis', symbols: list) -> list:
    """批量读取这批股票自上次游标之后的新增TOS成交。
    返回待写入的行 tuple 列表（已转换好类型，缺字段时用空字符串/None兜底）。
    每行最后一个元素是 ts（hub收到时的unix时间戳），供排序用。
    """
    with _tos_cursor_lock:
        cursors = {s: _tos_cursor.get(s, '0') for s in symbols}
    pipe = r.pipeline(transaction=False)
    for sym in symbols:
        last_id = cursors[sym]
        start = '0' if last_id == '0' else f"{int(last_id.split('-')[0])}-{int(last_id.split('-')[1]) + 1}"
        pipe.xrange(f"{PFX}:tos:{sym}", min=start, max='+', count=args.batch_size)
    try:
        results = pipe.execute()
    except Exception as e:
        logger.error("Redis 读取失败: %s", e)
        return []

    rows = []
    new_cursors = {}
    for sym, entries in zip(symbols, results):
        if not entries:
            continue
        for entry_id, fields in entries:
            _stats['entries'] += 1
            try:
                price = float(fields.get('price', 0) or 0)
            except (ValueError, TypeError):
                continue
            if price <= 0:
                continue
            try:
                size = int(float(fields.get('size', 0) or 0))
            except (ValueError, TypeError):
                size = 0
            try:
                ts = float(fields.get('ts', 0) or 0)
            except (ValueError, TypeError):
                ts = time.time()
            market_time = (fields.get('market_time') or '').strip()
            if not market_time:
                try:
                    market_time = datetime.fromtimestamp(ts).strftime('%H:%M:%S.%f')[:-3]
                except Exception:
                    market_time = datetime.now().strftime('%H:%M:%S.%f')[:-3]
            condition = (fields.get('condition') or '').strip() or None
            tick = (fields.get('tick') or '').strip() or None
            mmid = (fields.get('mmid') or '').strip() or None
            side = (fields.get('side') or '').strip() or None

            rows.append((
                sym, market_time, price, size, condition, tick, mmid, side,
                ts,  # hub 收到该笔成交的 unix 时间戳，用于排序和 local_time
            ))
        new_cursors[sym] = entries[-1][0]

    if new_cursors:
        with _tos_cursor_lock:
            _tos_cursor.update(new_cursors)
    return rows

def _tos_poll_loop(symbols: list, on_rows):
    """后台线程：定时批量读取全部白名单股票的新增TOS成交，
    收集一轮所有成交后按时间排序，再一次性批量写入。"""
    r = get_redis()
    if r is None:
        logger.error("[TOS] Redis 未连接，无法读取成交数据")
        return
    BATCH = 200
    while not _stop.is_set():
        t0 = time.monotonic()
        all_rows = []
        for i in range(0, len(symbols), BATCH):
            if _stop.is_set():
                break
            rows = _poll_tos_batch(r, symbols[i:i + BATCH])
            if rows:
                all_rows.extend(rows)
        if all_rows:
            # 按 ts（tuple 最后一个元素）排序，保证写入数据库的顺序与实际成交时间一致
            all_rows.sort(key=lambda row: row[-1])
            on_rows(all_rows)
        elapsed = time.monotonic() - t0
        _stop.wait(max(0.0, args.interval - elapsed))

# ══════════════════════════════════════════════
# 5. 数据库连接 & 写入
# ══════════════════════════════════════════════

_db_conn = None
_db_lock = threading.Lock()

def get_db_conn():
    global _db_conn
    with _db_lock:
        if _db_conn is not None:
            try:
                if not _db_conn.closed:
                    _db_conn.cursor().execute('SELECT 1')
                    return _db_conn
            except Exception:
                try: _db_conn.close()
                except Exception: pass
                _db_conn = None
        if not HAS_PSYCOPG2:
            return None
        try:
            _db_conn = psycopg2.connect(**DB_CONFIG)
            _db_conn.autocommit = False
            logger.info("DB 连接成功: %s:%s/%s", DB_CONFIG['host'], DB_CONFIG['port'], DB_CONFIG['dbname'])
            return _db_conn
        except Exception as e:
            logger.error("DB 连接失败: %s", e)
            return None

def _copy_escape(val: str) -> str:
    """COPY text 格式的字段内转义：反斜杠/Tab/换行需要转义，否则会被
    误解析成列分隔符或行结束符，把这一行数据错位到别的列里。
    另外 PostgreSQL 的 TEXT 字段不支持 0x00 (空字符)，需要剔除。"""
    return val.replace('\x00', '').replace('\\', '\\\\').replace('\t', '\\t').replace('\n', '\\n').replace('\r', '\\r')

def _split_table(table: str):
    """'market_data.tos_trades' -> ('market_data', 'tos_trades')；不带schema则用public。"""
    if '.' in table:
        schema, name = table.split('.', 1)
    else:
        schema, name = 'public', table
    return schema, name

def ensure_parent_table(conn) -> bool:
    """创建分区父表(若不存在)。按 created_at 做 RANGE 分区(每天一个分区)，
    本身不存任何数据、不能直接 COPY 进去——必须先有对应日期的子分区才能写入，
    所以这里只建父表结构，子分区由 ensure_partition() 单独创建。"""
    schema, name = _split_table(args.table)
    try:
        with conn.cursor() as cur:
            cur.execute(f'CREATE SCHEMA IF NOT EXISTS "{schema}"')
            cur.execute(f'''
                CREATE TABLE IF NOT EXISTS "{schema}"."{name}" (
                    id          BIGSERIAL,
                    symbol      TEXT          NOT NULL,
                    trade_time  TEXT,
                    market_time TEXT,
                    price       NUMERIC(18,4) NOT NULL,
                    size        BIGINT        NOT NULL DEFAULT 0,
                    condition   TEXT,
                    tick        TEXT,
                    mmid        TEXT,
                    received_at TIMESTAMPTZ   NOT NULL,
                    created_at  TIMESTAMPTZ   NOT NULL,
                    side        TEXT,
                    local_time  TIMESTAMP     NOT NULL
                ) PARTITION BY RANGE (created_at)
            ''')
        conn.commit()
        logger.info("父表已就绪: %s.%s (按 created_at 按天分区，分区边界为 UTC 自然日)", schema, name)
        return True
    except Exception as e:
        conn.rollback()
        logger.error("创建父表失败: %s", e)
        return False

def ensure_partition(conn, day: date) -> Optional[str]:
    """确保某个 UTC 自然日的分区表存在，分区名形如 tos_trades_p20260625。
    边界按 created_at 实际写入的值对齐——写入时 created_at 用的是
    datetime.now(timezone.utc)，所以这里也按 UTC 自然日切分，
    而不是本机时区的自然日(如果本机不是 UTC 时区，两者午夜不是同一时刻)。
    幂等：CREATE TABLE IF NOT EXISTS，重复调用不会报错也不会重建。"""
    schema, name = _split_table(args.table)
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

def ensure_partitions_ahead(conn):
    """保证'今天'到'今天+N天'(N=--partition-ahead-days)的分区全部存在。"""
    today = datetime.now(timezone.utc).date()
    for offset in range(0, args.partition_ahead_days + 1):
        d = today + timedelta(days=offset)
        part = ensure_partition(conn, d)
        if part:
            logger.info("分区已就绪: %s", part)

def _partition_maintenance_loop():
    """后台线程：每小时重新检查一次，保证未来几天的分区提前建好，
    跨天运行时不会因为分区还没创建导致 COPY 报错丢数据。"""
    while not _stop.wait(3600):
        conn = get_db_conn()
        if conn is None:
            continue
        ensure_partitions_ahead(conn)

def write_rows(rows: list) -> int:
    """rows: [(symbol, market_time, price, size, condition, tick, mmid,
               side, ts), ...]
    ts 是 hub 收到该笔成交的 unix 时间戳。
    """
    if not rows:
        return 0
    conn = get_db_conn()
    if conn is None:
        return 0

    NULL = '\\N'
    now_str = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S.%f%z')
    buf = io.StringIO()
    for sym, market_time, price, size, condition, tick, mmid, side, ts in rows:
        local_time_str = datetime.fromtimestamp(ts).strftime('%Y-%m-%d %H:%M:%S.%f')
        price_str = f"{price:.4f}"
        buf.write(
            f"{_copy_escape(sym)}\t{_copy_escape(market_time)}\t{_copy_escape(market_time)}\t"
            f"{price_str}\t{size}\t"
            f"{_copy_escape(condition) if condition else NULL}\t"
            f"{_copy_escape(tick) if tick else NULL}\t"
            f"{_copy_escape(mmid) if mmid else NULL}\t"
            f"{now_str}\t{now_str}\t"
            f"{_copy_escape(side) if side else NULL}\t{local_time_str}\n"
        )
    buf.seek(0)
    try:
        with conn.cursor() as cur:
            cur.copy_expert(
                f"COPY {args.table} "
                f"(symbol, trade_time, market_time, price, size, "
                f"condition, tick, mmid, received_at, created_at, side, local_time) "
                f"FROM STDIN WITH (FORMAT text)",
                buf,
            )
        conn.commit()
        _stats['rows'] += len(rows)
        return len(rows)
    except Exception as e:
        logger.error("写入失败（本批 %d 条回滚）: %s", len(rows), e)
        try:
            conn.rollback()
        except Exception:
            pass
        return 0

# ══════════════════════════════════════════════
# 6. 心跳
# ══════════════════════════════════════════════

def _heartbeat_loop():
    while not _stop.is_set():
        _stop.wait(30)
        logger.info("[心跳] 累计收到Stream条目=%d  累计写入DB=%d", _stats['entries'], _stats['rows'])

# ══════════════════════════════════════════════
# 7. 入口
# ══════════════════════════════════════════════

def main():
    logger.info("=" * 60)
    logger.info("PPro8 TOS Writer (Redis 消费版)")
    logger.info("Redis: %s:%s/%s  前缀=%s", args.redis_host, args.redis_port, args.redis_db, PFX)
    logger.info("DB:    %s:%s/%s", DB_CONFIG['host'], DB_CONFIG['port'], DB_CONFIG['dbname'])
    logger.info("表:    %s", args.table)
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

    conn = get_db_conn()
    if conn is None:
        logger.error("DB 连接失败，无法写入，退出")
        sys.exit(1)
    if not ensure_parent_table(conn):
        sys.exit(1)
    ensure_partitions_ahead(conn)

    poll_thread = threading.Thread(target=_tos_poll_loop, args=(symbols, write_rows),
                                    daemon=True, name='TosPoll')
    hb_thread = threading.Thread(target=_heartbeat_loop, daemon=True, name='Heartbeat')
    part_thread = threading.Thread(target=_partition_maintenance_loop, daemon=True, name='PartitionMaint')
    poll_thread.start()
    hb_thread.start()
    part_thread.start()

    logger.info("运行中，按 Ctrl+C 停止...")
    try:
        while not _stop.is_set():
            time.sleep(1)
    finally:
        _stop.set()
        poll_thread.join(timeout=5)
        logger.info("已退出，累计写入 %d 条", _stats['rows'])

if __name__ == '__main__':
    main()
