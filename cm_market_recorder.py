#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
CM Market Recorder — CM 期货市场数据记录程序 (Redis 消费版)
=====================================================

本程序不直接连接 PPro8，而是纯读 Redis 中由 ppro8_feed_hub.py 写入的
CM 期货合约数据(如 MES\\U26.CM、MNQ\\U26.CM)，写入 5 张独立的 PostgreSQL 表。

前提: ppro8_feed_hub.py 需要同时订阅 CM 合约(在其 --file 参数指向的白名单
中包含 CM 合约代码)，本程序只做下游消费。

数据流:
    ppro8_feed_hub.py
        ↓ 写入 Redis
        ├── ppro8:tos:{symbol}           Stream  逐笔成交
        ├── ppro8:l1:{symbol}            Hash    {bid, ask, last, ts}
        ├── ppro8:l2:{symbol}:bids       Hash    "{price}|{mmid}" -> "volume,seq,localtime,markettime"
        └── ppro8:l2:{symbol}:asks       Hash    同上
        ↓
    cm_market_recorder.py (本程序)
        ↓ 写入 PostgreSQL
        ├── market_data.cm_tos_trades            逐笔成交历史
        ├── market_data.cm_minute_bars           分钟K线
        ├── market_data.cm_l1_quotes             L1 报价快照历史
        ├── market_data.cm_l2_levels             L2 原始挂单明细
        └── market_data.cm_order_book_snapshots  聚合订单簿快照

用法:
    python cm_market_recorder.py
    python cm_market_recorder.py --file CM.txt
    python cm_market_recorder.py --file CM.txt --redis-host 192.168.1.10

依赖:
    pip install redis psycopg2-binary
"""

import os
import sys
import io
import time
import uuid
import bisect
import signal
import logging
import argparse
import threading
import traceback
from datetime import datetime, timezone, timedelta, date
from collections import defaultdict, deque
from typing import Optional, Dict, Tuple

try:
    import redis
    HAS_REDIS = True
except ImportError:
    HAS_REDIS = False
    print("错误: 未找到 redis 库。pip install redis")

try:
    import psycopg2
    import psycopg2.extras
    HAS_PSYCOPG2 = True
except ImportError:
    HAS_PSYCOPG2 = False
    print("错误: 未找到 psycopg2。pip install psycopg2-binary")


# ══════════════════════════════════════════════════════════════════
# 1. 参数
# ══════════════════════════════════════════════════════════════════

parser = argparse.ArgumentParser(description='CM 期货市场数据记录程序(Redis消费版)')
parser.add_argument('--file',        type=str, default='CM.txt', help='合约列表文件(默认 CM.txt)')
# 轮询间隔
parser.add_argument('--tos-interval',  type=float, default=1.0,  help='TOS 轮询间隔秒')
parser.add_argument('--l1-interval',   type=float, default=5.0,  help='L1 快照写库间隔秒')
parser.add_argument('--l2-interval',   type=float, default=5.0,  help='L2 原始数据采样间隔秒')
parser.add_argument('--book-interval', type=float, default=2.0,  help='订单簿聚合快照间隔秒')
parser.add_argument('--bar-flush-interval', type=float, default=5.0, help='K线落库间隔秒')
parser.add_argument('--bar-secs',    type=int, default=60,       help='K线粒度秒(默认60)')
parser.add_argument('--grace-secs',  type=float, default=5.0,    help='K线关账容忍窗口秒')
parser.add_argument('--max-levels',  type=int, default=10,       help='订单簿每侧最多保留档数')
parser.add_argument('--batch-size',  type=int, default=500,      help='单次XRANGE/COPY批大小')
# Redis
parser.add_argument('--redis-host',     type=str, default=os.getenv('REDIS_HOST', '127.0.0.1'))
parser.add_argument('--redis-port',     type=int, default=int(os.getenv('REDIS_PORT', '6379')))
parser.add_argument('--redis-db',       type=int, default=0)
parser.add_argument('--redis-password', type=str, default=os.getenv('REDIS_PASSWORD', None))
parser.add_argument('--key-prefix',     type=str, default='ppro8',
                    help='Redis key 前缀(需与 ppro8_feed_hub.py 一致，默认 ppro8)')
# DB
parser.add_argument('--tos-table',   type=str, default='market_data.cm_tos_trades')
parser.add_argument('--bar-table',   type=str, default='market_data.cm_minute_bars')
parser.add_argument('--l1-table',    type=str, default='market_data.cm_l1_quotes')
parser.add_argument('--l2-table',    type=str, default='market_data.cm_l2_levels')
parser.add_argument('--book-table',  type=str, default='market_data.cm_order_book_snapshots')
parser.add_argument('--partition-ahead-days', type=int, default=1)
parser.add_argument('--status-interval', type=float, default=60.0, help='状态打印间隔秒')
args = parser.parse_args()

PFX = args.key_prefix

DB_CONFIG = {
    'host':     os.getenv('DB_HOST',     '192.168.31.177'),
    'port':     int(os.getenv('DB_PORT', '5432')),
    'dbname':   os.getenv('DB_NAME',     'ppro8_market_data'),
    'user':     os.getenv('DB_USER',     'postgres'),
    'password': os.getenv('DB_PASSWORD', 'postgres'),
    'connect_timeout': 10,
}


# ══════════════════════════════════════════════════════════════════
# 2. 日志 & 信号
# ══════════════════════════════════════════════════════════════════

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(threadName)s] [%(levelname)s] %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S',
    stream=sys.stdout,
)
logger = logging.getLogger('cm_market_recorder')

_stop = threading.Event()

def _handle_signal(signum, _frame):
    logger.info("收到信号 %s，准备退出...", signal.Signals(signum).name)
    _stop.set()

signal.signal(signal.SIGINT, _handle_signal)
signal.signal(signal.SIGTERM, _handle_signal)

# ══════════════════════════════════════════════════════════════════
# 3. 合约列表
# ══════════════════════════════════════════════════════════════════

def load_symbols() -> list:
    path = args.file
    if not os.path.exists(path):
        logger.error("合约列表文件不存在: %s", path)
        sys.exit(1)
    for enc in ('utf-8-sig', 'utf-8', 'gbk'):
        try:
            with open(path, 'r', encoding=enc) as f:
                syms = [
                    line.strip().split(',')[0].strip()
                    for line in f
                    if line.strip() and not line.startswith('#')
                ]
            logger.info("合约列表: %s  %d 只", path, len(syms))
            return syms
        except UnicodeDecodeError:
            continue
    logger.error("无法识别合约列表文件编码: %s", path)
    sys.exit(1)

# ══════════════════════════════════════════════════════════════════
# 4. Redis 连接
# ══════════════════════════════════════════════════════════════════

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


# ══════════════════════════════════════════════════════════════════
# 5. 数据库连接 (按 slot 分配，避免多线程共用)
# ══════════════════════════════════════════════════════════════════

_db_conns: dict = {}
_db_locks: dict = {
    'tos':   threading.Lock(),
    'bar':   threading.Lock(),
    'l1':    threading.Lock(),
    'l2':    threading.Lock(),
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
    return val.replace('\\', '\\\\').replace('\t', '\\t').replace('\n', '\\n').replace('\r', '\\r')

def _split_table(table: str):
    if '.' in table:
        schema, name = table.split('.', 1)
    else:
        schema, name = 'public', table
    return schema, name


# ══════════════════════════════════════════════════════════════════
# 6. 分区管理 (通用，供所有表复用)
# ══════════════════════════════════════════════════════════════════

def ensure_parent_table(conn, table: str, columns_sql: str, partition_col: str = 'created_at') -> bool:
    schema, name = _split_table(table)
    try:
        with conn.cursor() as cur:
            cur.execute(f'CREATE SCHEMA IF NOT EXISTS "{schema}"')
            cur.execute(f'''
                CREATE TABLE IF NOT EXISTS "{schema}"."{name}" (
                    {columns_sql}
                ) PARTITION BY RANGE ({partition_col})
            ''')
        conn.commit()
        logger.info("父表已就绪: %s (按 %s 按天分区)", table, partition_col)
        return True
    except Exception as e:
        conn.rollback()
        logger.error("创建父表失败 %s: %s", table, e)
        return False


def _migrate_add_column(conn, table: str, column: str, col_type: str, default: str = None):
    """为已存在的表添加缺失列(幂等，列已存在则跳过)。
    用于表结构升级：CREATE TABLE IF NOT EXISTS 不会修改已有表。"""
    schema, name = _split_table(table)
    default_clause = f" DEFAULT {default}" if default else ""
    try:
        with conn.cursor() as cur:
            cur.execute(f"""
                DO $$
                BEGIN
                    IF NOT EXISTS (
                        SELECT 1 FROM information_schema.columns
                        WHERE table_schema = '{schema}'
                          AND table_name = '{name}'
                          AND column_name = '{column}'
                    ) THEN
                        ALTER TABLE "{schema}"."{name}" ADD COLUMN {column} {col_type}{default_clause};
                    END IF;
                END $$;
            """)
        conn.commit()
        logger.info("列迁移完成: %s.%s 列 %s", schema, name, column)
    except Exception as e:
        conn.rollback()
        logger.warning("列迁移失败 %s.%s 列 %s: %s", schema, name, column, e)


def ensure_partition(conn, table: str, day: date, partition_col: str = 'created_at') -> Optional[str]:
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


def ensure_partitions_ahead(conn, table: str, partition_col: str = 'created_at'):
    today = datetime.now(timezone.utc).date()
    for offset in range(0, args.partition_ahead_days + 1):
        d = today + timedelta(days=offset)
        part = ensure_partition(conn, table, d, partition_col)
        if part:
            logger.info("分区已就绪: %s", part)


def _partition_maintenance_loop(tables_with_col: list):
    """后台线程：每小时维护所有表的分区"""
    while not _stop.wait(3600):
        conn = get_db_conn('maint')
        if conn is None:
            continue
        for table, col in tables_with_col:
            ensure_partitions_ahead(conn, table, col)


def ensure_indexes(conn):
    """为所有大表创建查询索引 (symbol, time DESC)"""
    indexes = [
        (args.tos_table,  'idx_cm_tos_trades_symbol_time',  'symbol, created_at DESC'),
        (args.l1_table,   'idx_cm_l1_quotes_symbol_time',   'symbol, created_at DESC'),
        (args.l2_table,   'idx_cm_l2_levels_symbol_time',   'symbol, snapshot_at DESC'),
        (args.l2_table,   'idx_cm_l2_levels_snapshot_id',   'snapshot_id'),
        (args.book_table, 'idx_cm_book_snapshots_symbol_time', 'symbol, snapshot_at DESC'),
        (args.book_table, 'idx_cm_book_snapshots_snapshot_id', 'snapshot_id'),
    ]
    for table, idx_name, columns in indexes:
        schema, name = _split_table(table)
        try:
            with conn.cursor() as cur:
                cur.execute(
                    f'CREATE INDEX IF NOT EXISTS "{idx_name}" '
                    f'ON ONLY "{schema}"."{name}" ({columns})'
                )
            conn.commit()
            logger.info("索引已就绪: %s (%s)", idx_name, columns)
        except Exception as e:
            conn.rollback()
            logger.warning("创建索引 %s 失败(非致命): %s", idx_name, e)


# ══════════════════════════════════════════════════════════════════
# 7. 表结构定义
# ══════════════════════════════════════════════════════════════════

# --- cm_tos_trades: 逐笔成交 ---
TOS_COLUMNS_SQL = """
    id          BIGSERIAL,
    symbol      TEXT          NOT NULL,
    price       NUMERIC(18,6) NOT NULL,
    size        BIGINT        NOT NULL DEFAULT 0,
    market_time TEXT,
    condition   TEXT,
    tick        TEXT,
    mmid        TEXT,
    side        TEXT,
    bid         NUMERIC(18,6),
    ask         NUMERIC(18,6),
    local_time  TIMESTAMP     NOT NULL,
    created_at  TIMESTAMPTZ   NOT NULL
"""

# --- cm_minute_bars: 分钟K线 ---
BAR_COLUMNS_SQL = """
    symbol      TEXT          NOT NULL,
    trade_date  DATE          NOT NULL,
    bar_time    TIMESTAMP     NOT NULL,
    open        NUMERIC(18,6),
    high        NUMERIC(18,6),
    low         NUMERIC(18,6),
    close       NUMERIC(18,6),
    volume      BIGINT        DEFAULT 0,
    trade_count INTEGER       DEFAULT 0,
    vwap        NUMERIC(18,6),
    synthetic   BOOLEAN       DEFAULT FALSE,
    created_at  TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    PRIMARY KEY (symbol, trade_date, bar_time)
"""

# --- cm_l1_quotes: L1 报价快照 ---
L1_COLUMNS_SQL = """
    id          BIGSERIAL,
    symbol      TEXT          NOT NULL,
    bid         NUMERIC(18,6),
    ask         NUMERIC(18,6),
    last        NUMERIC(18,6),
    quote_ts    TIMESTAMPTZ,
    created_at  TIMESTAMPTZ   NOT NULL
"""

# --- cm_l2_levels: L2 原始挂单明细 ---
L2_COLUMNS_SQL = """
    id          BIGSERIAL,
    symbol      TEXT          NOT NULL,
    side        TEXT          NOT NULL,
    price       NUMERIC(18,6) NOT NULL,
    mmid        TEXT          NOT NULL,
    volume      BIGINT        NOT NULL,
    seq         BIGINT,
    snapshot_id TEXT          NOT NULL,
    snapshot_at TIMESTAMPTZ   NOT NULL
"""

# --- cm_order_book_snapshots: 聚合订单簿 ---
BOOK_COLUMNS_SQL = """
    id          BIGSERIAL,
    symbol      TEXT          NOT NULL,
    side        TEXT          NOT NULL,
    level       SMALLINT      NOT NULL,
    price       NUMERIC(18,6) NOT NULL,
    volume      BIGINT        NOT NULL,
    mmid_count  SMALLINT      NOT NULL,
    l1_bid      NUMERIC(18,6),
    l1_ask      NUMERIC(18,6),
    snapshot_id TEXT          NOT NULL,
    snapshot_at TIMESTAMPTZ   NOT NULL
"""


# ══════════════════════════════════════════════════════════════════
# 7b. 游标持久化 (Redis)
# ══════════════════════════════════════════════════════════════════
# TOS 和 Bar 各自维护独立游标，持久化到 Redis Hash，重启后从断点继续，
# 避免重复消费或漏算。
# Key: {PFX}:cm_recorder:cursors:tos   Hash {symbol -> entry_id}
# Key: {PFX}:cm_recorder:cursors:bar   Hash {symbol -> entry_id}

CURSOR_KEY_TOS = None  # 延迟初始化(PFX 在 parse_args 后才可用)
CURSOR_KEY_BAR = None


def _init_cursor_keys():
    global CURSOR_KEY_TOS, CURSOR_KEY_BAR
    CURSOR_KEY_TOS = f"{PFX}:cm_recorder:cursors:tos"
    CURSOR_KEY_BAR = f"{PFX}:cm_recorder:cursors:bar"


def _load_cursors_from_redis(r: 'redis.Redis', key: str) -> dict:
    """从 Redis 加载持久化的游标"""
    try:
        raw = r.hgetall(key)
        if raw:
            logger.info("从 Redis 恢复游标 %s: %d 只", key, len(raw))
            return dict(raw)
    except Exception as e:
        logger.warning("加载游标失败 %s: %s (将从头开始)", key, e)
    return {}


def _save_cursors_to_redis(r: 'redis.Redis', key: str, cursors: dict):
    """批量持久化游标到 Redis (定时调用，不需要每条都写)"""
    if not cursors:
        return
    try:
        r.hset(key, mapping=cursors)
    except Exception as e:
        logger.warning("保存游标失败 %s: %s", key, e)


def _cursor_persist_loop():
    """后台线程: 每 10 秒持久化一次游标到 Redis"""
    r = get_redis()
    if r is None:
        return
    while not _stop.is_set():
        _stop.wait(10)
        if _stop.is_set():
            break
        with _tos_cursor_lock:
            tos_snap = dict(_tos_cursor)
        with _bar_tos_cursor_lock:
            bar_snap = dict(_bar_tos_cursor)
        _save_cursors_to_redis(r, CURSOR_KEY_TOS, tos_snap)
        _save_cursors_to_redis(r, CURSOR_KEY_BAR, bar_snap)


# ══════════════════════════════════════════════════════════════════
# 8. 统计
# ══════════════════════════════════════════════════════════════════

_stats = {
    'tos_entries': 0,
    'tos_rows': 0,
    'bar_built': 0,
    'bar_flushed': 0,
    'l1_rows': 0,
    'l2_rows': 0,
    'book_rows': 0,
}
_stats_lock = threading.Lock()


# ══════════════════════════════════════════════════════════════════
# 9. TOS 成交采集 → cm_tos_trades
# ══════════════════════════════════════════════════════════════════

_tos_cursor: dict = {}
_tos_cursor_lock = threading.Lock()


def _poll_tos(r: 'redis.Redis', symbols: list) -> list:
    """增量读取 TOS Stream，返回待写入的行列表"""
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
        logger.error("[TOS] Redis 读取失败: %s", e)
        return []

    rows = []
    new_cursors = {}
    for sym, entries in zip(symbols, results):
        if not entries:
            continue
        for entry_id, fields in entries:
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
            condition = (fields.get('condition') or '').strip() or None
            tick = (fields.get('tick') or '').strip() or None
            mmid = (fields.get('mmid') or '').strip() or None
            side = (fields.get('side') or '').strip() or None
            try:
                bid = float(fields.get('bid', 0) or 0) or None
            except (ValueError, TypeError):
                bid = None
            try:
                ask = float(fields.get('ask', 0) or 0) or None
            except (ValueError, TypeError):
                ask = None

            rows.append((sym, price, size, market_time, condition, tick,
                         mmid, side, bid, ask, ts))
        new_cursors[sym] = entries[-1][0]

    if new_cursors:
        with _tos_cursor_lock:
            _tos_cursor.update(new_cursors)

    with _stats_lock:
        _stats['tos_entries'] += len(rows)
    return rows


def _write_tos_rows(rows: list) -> int:
    if not rows:
        return 0
    conn = get_db_conn('tos')
    if conn is None:
        return 0

    NULL = '\\N'
    now_str = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S.%f%z')
    buf = io.StringIO()
    for sym, price, size, market_time, condition, tick, mmid, side, bid, ask, ts in rows:
        local_time_str = datetime.fromtimestamp(ts).strftime('%Y-%m-%d %H:%M:%S.%f')
        buf.write(
            f"{_copy_escape(sym)}\t{price:.6f}\t{size}\t"
            f"{_copy_escape(market_time) if market_time else NULL}\t"
            f"{_copy_escape(condition) if condition else NULL}\t"
            f"{_copy_escape(tick) if tick else NULL}\t"
            f"{_copy_escape(mmid) if mmid else NULL}\t"
            f"{_copy_escape(side) if side else NULL}\t"
            f"{f'{bid:.6f}' if bid else NULL}\t"
            f"{f'{ask:.6f}' if ask else NULL}\t"
            f"{local_time_str}\t{now_str}\n"
        )
    buf.seek(0)
    try:
        with conn.cursor() as cur:
            cur.copy_expert(
                f"COPY {args.tos_table} "
                f"(symbol, price, size, market_time, condition, tick, "
                f"mmid, side, bid, ask, local_time, created_at) "
                f"FROM STDIN WITH (FORMAT text)", buf)
        conn.commit()
        with _stats_lock:
            _stats['tos_rows'] += len(rows)
        return len(rows)
    except Exception as e:
        logger.error("[TOS] 写入失败(%d条回滚): %s", len(rows), e)
        try: conn.rollback()
        except Exception: pass
        return 0


def _tos_loop(symbols: list):
    r = get_redis()
    if r is None:
        return
    while not _stop.is_set():
        t0 = time.monotonic()
        all_rows = []
        for i in range(0, len(symbols), args.batch_size):
            if _stop.is_set():
                break
            rows = _poll_tos(r, symbols[i:i + args.batch_size])
            if rows:
                all_rows.extend(rows)
        if all_rows:
            all_rows.sort(key=lambda r: r[-1])  # 按 ts 排序
            _write_tos_rows(all_rows)
        elapsed = time.monotonic() - t0
        _stop.wait(max(0.0, args.tos_interval - elapsed))


# ══════════════════════════════════════════════════════════════════
# 10. 分钟K线 → cm_minute_bars
# ══════════════════════════════════════════════════════════════════

# TOS 缓冲: symbol → deque[(ts, price, size)]
_bar_tos: dict = defaultdict(lambda: deque(maxlen=50000))
_bar_tos_lock = threading.Lock()
_bar_tos_cursor: dict = {}
_bar_tos_cursor_lock = threading.Lock()

# 已完成的K线待入库
_pending_bars: dict = defaultdict(list)
_pending_bars_lock = threading.Lock()

# 每只合约最后一根真实K线的收盘价(用于补 synthetic 平盘)
_last_close: dict = {}
_last_close_lock = threading.Lock()
_last_bar_time: dict = {}
_last_bar_time_lock = threading.Lock()


def _bar_start(ts: float) -> float:
    """按 bar_secs 对齐到分钟边界。"""
    return ts - (ts % args.bar_secs)


def _parse_market_time_to_order(market_time_str: str) -> float:
    """将 market_time 字符串解析为"日内秒数"(0~86400)。
    用于 K 线分钟边界对齐和分钟内排序。
    PPro8 market_time 格式: 'HH:MM:SS.fff'
    返回: 日内秒数(float)，解析失败返回 -1。
    """
    if not market_time_str:
        return -1.0
    try:
        parts = market_time_str.split('.')
        time_parts = parts[0].split(':')
        if len(time_parts) < 3:
            return -1.0
        h, m, s = int(time_parts[0]), int(time_parts[1]), int(time_parts[2])
        frac = 0.0
        if len(parts) > 1:
            frac = float('0.' + parts[1])
        return h * 3600 + m * 60 + s + frac
    except (ValueError, TypeError, IndexError):
        return -1.0


def _mt_bar_start(mt_order: float) -> float:
    """按 bar_secs 对齐 market_time 日内秒数到分钟边界。
    例如 mt_order=24966.534 (06:59:26.534) → 24960.0 (06:59:00)"""
    return mt_order - (mt_order % args.bar_secs)


# 时区偏移: local_time - market_time (秒)。
# 运行时通过第一批数据自动计算。
_tz_offset: Optional[float] = None
_tz_offset_lock = threading.Lock()


def _compute_tz_offset(ts: float, mt_order: float) -> float:
    """计算本机时间与交易所时间的时区偏移(秒)，取整到小时。
    ts 是 unix 时间戳，mt_order 是交易所日内秒数。
    offset = local_day_seconds - mt_order，然后四舍五入到最近的整小时。
    例如: local=19:58:54 (71934s) vs market=06:59:00 (25140s)
          raw_offset=46794s → round to hour = 46800s = 13h
    """
    local_dt = datetime.fromtimestamp(ts)
    local_day_secs = local_dt.hour * 3600 + local_dt.minute * 60 + local_dt.second + local_dt.microsecond / 1e6
    raw_offset = local_day_secs - mt_order
    # 四舍五入到最近的整小时(时区差一定是整小时或半小时)
    offset_hours = round(raw_offset / 3600 * 2) / 2  # 支持半小时时区(如印度+5:30)
    return offset_hours * 3600


def _mt_bar_start_to_local_ts(mt_bar: float, reference_ts: float) -> float:
    """把 market_time 的分钟边界(日内秒数)转换为本机 unix 时间戳。
    用于存储 bar_time。"""
    global _tz_offset
    if _tz_offset is None:
        return reference_ts - (reference_ts % args.bar_secs)
    # 用 reference_ts 的日期 + (mt_bar + offset) 的时间
    ref_dt = datetime.fromtimestamp(reference_ts)
    local_day_secs = mt_bar + _tz_offset
    # 处理跨日(极少见，但防止负数或超过86400)
    if local_day_secs < 0:
        local_day_secs += 86400
    elif local_day_secs >= 86400:
        local_day_secs -= 86400
    h = int(local_day_secs // 3600)
    m = int((local_day_secs % 3600) // 60)
    s = int(local_day_secs % 60)
    local_bar_dt = ref_dt.replace(hour=h, minute=m, second=s, microsecond=0)
    return local_bar_dt.timestamp()


def _poll_bar_tos(r: 'redis.Redis', symbols: list):
    """读取 TOS Stream 供 K 线合成(独立游标，不影响 TOS 写库)。
    存储 4 元组: (ts, mt_order, price, size)
    - ts: hub 接收时间(unix timestamp)，用于 grace 判断和 bar_time 转换
    - mt_order: 交易所 market_time 的日内秒数，用于 K 线分钟边界对齐和排序
    """
    global _tz_offset

    with _bar_tos_cursor_lock:
        cursors = {s: _bar_tos_cursor.get(s, '0') for s in symbols}

    pipe = r.pipeline(transaction=False)
    for sym in symbols:
        last_id = cursors[sym]
        start = '0' if last_id == '0' else f"{int(last_id.split('-')[0])}-{int(last_id.split('-')[1]) + 1}"
        pipe.xrange(f"{PFX}:tos:{sym}", min=start, max='+', count=5000)
    try:
        results = pipe.execute()
    except Exception as e:
        logger.error("[Bar-TOS] Redis 读取失败: %s", e)
        return

    for sym, entries in zip(symbols, results):
        if not entries:
            continue
        for entry_id, fields in entries:
            try:
                price = float(fields.get('price', 0) or 0)
                size = int(float(fields.get('size', 0) or 0))
                ts = float(fields.get('ts', 0) or time.time())
            except (ValueError, TypeError):
                continue
            if price <= 0:
                continue
            market_time_str = (fields.get('market_time') or '').strip()
            mt_order = _parse_market_time_to_order(market_time_str)

            # 首次收到有效 market_time 时计算时区偏移
            if _tz_offset is None and mt_order >= 0:
                with _tz_offset_lock:
                    if _tz_offset is None:
                        _tz_offset = _compute_tz_offset(ts, mt_order)
                        logger.info("[Bar] 时区偏移已计算: %.0f秒 (本机比交易所快%.1f小时)",
                                    _tz_offset, _tz_offset / 3600)

            with _bar_tos_lock:
                _bar_tos[sym].append((ts, mt_order, price, size))
        with _bar_tos_cursor_lock:
            _bar_tos_cursor[sym] = entries[-1][0]


def _build_bars(symbols: list):
    """合成已关账的分钟K线。
    核心改动: 使用 market_time(mt_order) 做分钟边界对齐，
    而非 local_time(ts)。保证 K 线与交易所时间完全一致。
    """
    now = time.time()
    # grace 判断仍用本机时间(因为是判断"距现在多久前的bar可以关账")
    # 但换算成 market_time 的等价值
    now_mt = None
    if _tz_offset is not None:
        now_local_dt = datetime.fromtimestamp(now)
        now_local_secs = now_local_dt.hour * 3600 + now_local_dt.minute * 60 + now_local_dt.second
        now_mt = now_local_secs - _tz_offset
        if now_mt < 0:
            now_mt += 86400
        elif now_mt >= 86400:
            now_mt -= 86400

    for sym in symbols:
        with _bar_tos_lock:
            buf = list(_bar_tos[sym])

        if not buf:
            continue

        # 如果还没算出偏移，跳过(等下一轮)
        if now_mt is None:
            continue

        safe_cutoff_mt = _mt_bar_start(now_mt - args.grace_secs)

        # 保留未关账的数据
        with _bar_tos_lock:
            keep = deque(
                (t for t in buf if t[1] >= 0 and _mt_bar_start(t[1]) >= safe_cutoff_mt),
                maxlen=50000
            )
            # 也保留 mt_order == -1 的(解析失败的，按 ts 兜底)
            for t in buf:
                if t[1] < 0 and _bar_start(t[0]) >= _bar_start(now - args.grace_secs):
                    keep.append(t)
            _bar_tos[sym] = keep

        # 按 market_time 的分钟边界分组
        groups: dict = defaultdict(list)
        for ts, mt_order, price, size in buf:
            if mt_order >= 0:
                bs = _mt_bar_start(mt_order)
                if bs < safe_cutoff_mt:
                    groups[bs].append((mt_order, price, size))
            else:
                # mt_order 解析失败，用 ts 兜底
                local_dt = datetime.fromtimestamp(ts)
                local_secs = local_dt.hour * 3600 + local_dt.minute * 60 + local_dt.second
                fallback_mt = local_secs - _tz_offset
                if fallback_mt < 0:
                    fallback_mt += 86400
                bs = _mt_bar_start(fallback_mt)
                if bs < safe_cutoff_mt:
                    groups[bs].append((fallback_mt, price, size))

        with _last_bar_time_lock:
            last_t = _last_bar_time.get(sym)
        with _last_close_lock:
            last_close = _last_close.get(sym)

        if last_t is not None:
            start_t = last_t + args.bar_secs
        elif groups:
            start_t = min(groups.keys())
        else:
            continue

        new_bars = []
        t = start_t
        while t < safe_cutoff_mt:
            if t in groups:
                trades = groups[t]
                # 按 market_time 排序保证 Open=最早, Close=最晚
                trades.sort(key=lambda x: x[0])
                prices = [p for _, p, _ in trades]
                sizes = [s for _, _, s in trades]
                vol = sum(sizes)
                vwap = sum(p * s for _, p, s in trades) / vol if vol > 0 else prices[0]
                bar = {
                    't': t, 'o': prices[0], 'h': max(prices),
                    'l': min(prices), 'c': prices[-1],
                    'vol': vol, 'trades': len(trades),
                    'vwap': round(vwap, 6), 'synthetic': False,
                    '_ref_ts': time.time(),
                }
                last_close = bar['c']
            else:
                if last_close is None:
                    t += args.bar_secs
                    continue
                bar = {
                    't': t, 'o': last_close, 'h': last_close,
                    'l': last_close, 'c': last_close,
                    'vol': 0, 'trades': 0, 'vwap': None, 'synthetic': True,
                    '_ref_ts': time.time(),
                }
            new_bars.append(bar)
            t += args.bar_secs

        if not new_bars:
            continue

        with _pending_bars_lock:
            _pending_bars[sym].extend(new_bars)
        with _last_bar_time_lock:
            _last_bar_time[sym] = new_bars[-1]['t']
        real_bars = [b for b in new_bars if not b['synthetic']]
        if real_bars:
            with _last_close_lock:
                _last_close[sym] = real_bars[-1]['c']
        with _stats_lock:
            _stats['bar_built'] += len(new_bars)


def _flush_bars():
    """把 pending bars 批量写入 DB"""
    with _pending_bars_lock:
        snapshot = {sym: bars[:] for sym, bars in _pending_bars.items() if bars}
        for sym in snapshot:
            _pending_bars[sym] = []

    if not snapshot:
        return

    conn = get_db_conn('bar')
    if conn is None:
        with _pending_bars_lock:
            for sym, bars in snapshot.items():
                _pending_bars[sym] = bars + _pending_bars[sym]
        return

    INSERT_BAR = f"""
        INSERT INTO {args.bar_table}
            (symbol, trade_date, bar_time, open, high, low, close,
             volume, trade_count, vwap, synthetic, created_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (symbol, trade_date, bar_time) DO UPDATE SET
            open = EXCLUDED.open,
            high = EXCLUDED.high,
            low = EXCLUDED.low,
            close = EXCLUDED.close,
            volume = EXCLUDED.volume,
            trade_count = EXCLUDED.trade_count,
            vwap = EXCLUDED.vwap,
            synthetic = EXCLUDED.synthetic,
            created_at = EXCLUDED.created_at
    """
    total = 0
    now_utc = datetime.now(timezone.utc)
    rows = []
    for sym, bars in snapshot.items():
        for b in bars:
            # b['t'] 是 market_time 的日内秒数(分钟边界),需要转换为本机时间戳
            # 用一个 reference ts 来获取日期
            ref_ts = b.get('_ref_ts', time.time())
            bar_ts = _mt_bar_start_to_local_ts(b['t'], ref_ts)
            dt = datetime.fromtimestamp(bar_ts)
            rows.append((
                sym, dt.date(), dt,
                b['o'], b['h'], b['l'], b['c'],
                b['vol'], b['trades'], b['vwap'], b['synthetic'],
                now_utc,
            ))

    for i in range(0, len(rows), args.batch_size):
        chunk = rows[i:i + args.batch_size]
        try:
            with conn.cursor() as cur:
                psycopg2.extras.execute_batch(cur, INSERT_BAR, chunk)
            conn.commit()
            total += len(chunk)
        except Exception as e:
            logger.error("[Bar] 写入失败(%d条): %s", len(chunk), e)
            try: conn.rollback()
            except Exception: pass

    if total:
        with _stats_lock:
            _stats['bar_flushed'] += total


def _bar_poll_loop(symbols: list):
    """后台线程：轮询 TOS 数据供K线合成"""
    r = get_redis()
    if r is None:
        return
    while not _stop.is_set():
        t0 = time.monotonic()
        _poll_bar_tos(r, symbols)
        elapsed = time.monotonic() - t0
        _stop.wait(max(0.0, args.tos_interval - elapsed))


def _bar_build_loop(symbols: list):
    """后台线程：每秒合成K线"""
    while not _stop.is_set():
        time.sleep(1)
        try:
            _build_bars(symbols)
        except Exception as e:
            logger.error("[Bar] 合成异常: %s", e)
            traceback.print_exc()


def _bar_flush_loop():
    """后台线程：定时落库"""
    while not _stop.is_set():
        _stop.wait(args.bar_flush_interval)
        if _stop.is_set():
            break
        try:
            _flush_bars()
        except Exception as e:
            logger.error("[Bar] flush异常: %s", e)
            traceback.print_exc()


# ══════════════════════════════════════════════════════════════════
# 11. L1 报价快照 → cm_l1_quotes
# ══════════════════════════════════════════════════════════════════

_l1_last_ts: dict = {}  # symbol → 上次写入时的 Redis ts，避免重复写未更新的数据


def _poll_and_write_l1(r: 'redis.Redis', symbols: list):
    """批量读取 L1 Hash，写入有变化的快照"""
    pipe = r.pipeline(transaction=False)
    for sym in symbols:
        pipe.hgetall(f"{PFX}:l1:{sym}")
    try:
        results = pipe.execute()
    except Exception as e:
        logger.error("[L1] Redis 读取失败: %s", e)
        return

    rows = []
    now_str = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S.%f%z')
    for sym, raw in zip(symbols, results):
        if not raw:
            continue
        try:
            ts_val = float(raw.get('ts', 0) or 0)
        except (ValueError, TypeError):
            continue
        if ts_val <= 0:
            continue
        # 跳过未更新的数据
        if _l1_last_ts.get(sym) == ts_val:
            continue
        _l1_last_ts[sym] = ts_val

        try:
            bid = float(raw.get('bid')) if raw.get('bid') not in (None, '') else None
        except (ValueError, TypeError):
            bid = None
        try:
            ask = float(raw.get('ask')) if raw.get('ask') not in (None, '') else None
        except (ValueError, TypeError):
            ask = None
        try:
            last = float(raw.get('last')) if raw.get('last') not in (None, '') else None
        except (ValueError, TypeError):
            last = None

        if bid is None and ask is None and last is None:
            continue

        quote_ts = datetime.fromtimestamp(ts_val, tz=timezone.utc).strftime('%Y-%m-%d %H:%M:%S.%f%z')
        rows.append((sym, bid, ask, last, quote_ts, now_str))

    if not rows:
        return

    conn = get_db_conn('l1')
    if conn is None:
        logger.warning("[L1] DB 连接失败，本次采样 %d 条数据丢失(L1 Hash是当前态，无法恢复)", len(rows))
        return

    NULL = '\\N'
    buf = io.StringIO()
    for sym, bid, ask, last, quote_ts, created_at in rows:
        buf.write(
            f"{_copy_escape(sym)}\t"
            f"{f'{bid:.6f}' if bid is not None else NULL}\t"
            f"{f'{ask:.6f}' if ask is not None else NULL}\t"
            f"{f'{last:.6f}' if last is not None else NULL}\t"
            f"{quote_ts}\t{created_at}\n"
        )
    buf.seek(0)
    try:
        with conn.cursor() as cur:
            cur.copy_expert(
                f"COPY {args.l1_table} "
                f"(symbol, bid, ask, last, quote_ts, created_at) "
                f"FROM STDIN WITH (FORMAT text)", buf)
        conn.commit()
        with _stats_lock:
            _stats['l1_rows'] += len(rows)
    except Exception as e:
        logger.error("[L1] 写入失败(%d条丢失，L1 Hash是当前态无法恢复): %s", len(rows), e)
        try: conn.rollback()
        except Exception: pass


def _l1_loop(symbols: list):
    r = get_redis()
    if r is None:
        return
    while not _stop.is_set():
        t0 = time.monotonic()
        try:
            _poll_and_write_l1(r, symbols)
        except Exception as e:
            logger.error("[L1] 异常: %s", e)
        elapsed = time.monotonic() - t0
        _stop.wait(max(0.0, args.l1_interval - elapsed))


# ══════════════════════════════════════════════════════════════════
# 12. L2 原始挂单 + 聚合订单簿 → cm_l2_levels & cm_order_book_snapshots
# ══════════════════════════════════════════════════════════════════

class PriceLevel:
    __slots__ = ('volume', 'order_count', 'seq')
    def __init__(self, volume: int, order_count: int, seq: int):
        self.volume = volume
        self.order_count = order_count
        self.seq = seq


class SortedPriceLevels:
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
    __slots__ = ('symbol', 'asks', 'bids', '_lock', 'l1_bid', 'l1_ask', 'l1_last')

    def __init__(self, symbol: str):
        self.symbol = symbol
        self.asks = SortedPriceLevels()
        self.bids = SortedPriceLevels()
        self._lock = threading.Lock()
        self.l1_bid = 0.0
        self.l1_ask = 0.0
        self.l1_last = 0.0

    def update_l1(self, bid=None, ask=None, last=None):
        with self._lock:
            if bid is not None: self.l1_bid = bid
            if ask is not None: self.l1_ask = ask
            if last is not None: self.l1_last = last

    def replace_l2_side(self, side: str, levels: Dict[str, Tuple[int, int]]):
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
        """返回 [(side, price, mmid, volume, seq), ...]"""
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
        """聚合订单簿: ±3%/$5 内前 max_levels 档"""
        MAX_SP = 0.03
        MAX_ABS = 5.0
        N = args.max_levels
        with self._lock:
            if self.l1_bid > 0 and self.l1_ask > 0:
                anchor = (self.l1_bid + self.l1_ask) / 2
            elif self.l1_last > 0:
                anchor = self.l1_last
            else:
                return [], []

            off = min(anchor * MAX_SP, MAX_ABS)
            lo, hi = anchor - off, anchor + off
            bids, asks = [], []

            for k in self.bids._keys:
                p = -k
                if p > self.l1_bid > 0:
                    continue
                if p >= hi:
                    continue
                if p <= lo:
                    break
                md = self.bids.get(k)
                if not md:
                    continue
                mm = {m: pl.volume for m, pl in md.items()}
                bids.append([p, sum(mm.values()), mm])
                if len(bids) >= N:
                    break

            for k in self.asks._keys:
                p = k
                if p <= lo:
                    continue
                if p >= hi:
                    break
                if self.l1_ask > 0 and p < self.l1_ask:
                    continue
                md = self.asks.get(k)
                if not md:
                    continue
                mm = {m: pl.volume for m, pl in md.items()}
                asks.append([p, sum(mm.values()), mm])
                if len(asks) >= N:
                    break

            return bids, asks


# 内存订单簿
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


def _parse_l2_hash(raw: dict) -> Dict[str, Tuple[int, int]]:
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


def _sync_books(r: 'redis.Redis', symbols: list):
    """从 Redis 同步 L1 + L2 到内存 OrderBook"""
    pipe = r.pipeline(transaction=False)
    for sym in symbols:
        pipe.hgetall(f"{PFX}:l1:{sym}")
        pipe.hgetall(f"{PFX}:l2:{sym}:bids")
        pipe.hgetall(f"{PFX}:l2:{sym}:asks")
    try:
        results = pipe.execute()
    except Exception as e:
        logger.error("[L2] Redis 同步失败: %s", e)
        return

    for i, sym in enumerate(symbols):
        l1_raw = results[i * 3]
        bids_raw = results[i * 3 + 1]
        asks_raw = results[i * 3 + 2]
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


def _write_l2_raw(symbols: list) -> Optional[str]:
    """采样并写入 L2 原始挂单明细。返回本次 snapshot_id 供订单簿关联。"""
    snap_dt = datetime.now(timezone.utc)
    snap_str = snap_dt.strftime('%Y-%m-%d %H:%M:%S.%f%z')
    snapshot_id = f"{snap_dt.strftime('%Y%m%d%H%M%S%f')}_{uuid.uuid4().hex[:8]}"
    rows = []
    for sym in symbols:
        book = _books.get(sym)
        if not book:
            continue
        for side, price, mmid, volume, seq in book.raw_dump():
            rows.append((sym, side, price, mmid, volume, seq, snapshot_id, snap_str))

    if not rows:
        return None

    conn = get_db_conn('l2')
    if conn is None:
        logger.warning("[L2] DB 连接失败，本次采样 %d 条数据丢失(L2 Hash 是当前态，无法恢复)", len(rows))
        return None

    NULL = '\\N'
    buf = io.StringIO()
    for sym, side, price, mmid, volume, seq, sid, snap_str in rows:
        buf.write(
            f"{_copy_escape(sym)}\t{side}\t{price:.6f}\t{_copy_escape(mmid)}\t"
            f"{volume}\t{seq if seq else NULL}\t{_copy_escape(sid)}\t{snap_str}\n"
        )
    buf.seek(0)
    try:
        with conn.cursor() as cur:
            cur.copy_expert(
                f"COPY {args.l2_table} "
                f"(symbol, side, price, mmid, volume, seq, snapshot_id, snapshot_at) "
                f"FROM STDIN WITH (FORMAT text)", buf)
        conn.commit()
        with _stats_lock:
            _stats['l2_rows'] += len(rows)
        return snapshot_id
    except Exception as e:
        logger.error("[L2] 写入失败(%d条丢失，L2 Hash是当前态无法恢复): %s", len(rows), e)
        try: conn.rollback()
        except Exception: pass
        return None


def _write_book_snapshot(symbols: list, snapshot_id: Optional[str] = None):
    """采样并写入聚合订单簿快照，使用与 L2 raw 相同的 snapshot_id 关联"""
    snap_dt = datetime.now(timezone.utc)
    snap_str = snap_dt.strftime('%Y-%m-%d %H:%M:%S.%f%z')
    if snapshot_id is None:
        snapshot_id = f"{snap_dt.strftime('%Y%m%d%H%M%S%f')}_{uuid.uuid4().hex[:8]}"
    rows = []
    for sym in symbols:
        book = _books.get(sym)
        if not book:
            continue
        bids, asks = book.snapshot()
        l1_bid, l1_ask = book.l1_bid, book.l1_ask
        for level, lv in enumerate(bids, 1):
            price, volume, mm = lv
            rows.append((sym, 'bid', level, price, volume, len(mm), l1_bid, l1_ask, snapshot_id, snap_str))
        for level, lv in enumerate(asks, 1):
            price, volume, mm = lv
            rows.append((sym, 'ask', level, price, volume, len(mm), l1_bid, l1_ask, snapshot_id, snap_str))

    if not rows:
        return

    conn = get_db_conn('book')
    if conn is None:
        logger.warning("[Book] DB 连接失败，本次采样 %d 条数据丢失(订单簿是当前态，无法恢复)", len(rows))
        return

    NULL = '\\N'
    buf = io.StringIO()
    for sym, side, level, price, volume, mmid_count, l1b, l1a, sid, snap_str in rows:
        l1b_str = f"{l1b:.6f}" if l1b else NULL
        l1a_str = f"{l1a:.6f}" if l1a else NULL
        buf.write(
            f"{_copy_escape(sym)}\t{side}\t{level}\t{price:.6f}\t{volume}\t"
            f"{mmid_count}\t{l1b_str}\t{l1a_str}\t{_copy_escape(sid)}\t{snap_str}\n"
        )
    buf.seek(0)
    try:
        with conn.cursor() as cur:
            cur.copy_expert(
                f"COPY {args.book_table} "
                f"(symbol, side, level, price, volume, mmid_count, l1_bid, l1_ask, snapshot_id, snapshot_at) "
                f"FROM STDIN WITH (FORMAT text)", buf)
        conn.commit()
        with _stats_lock:
            _stats['book_rows'] += len(rows)
    except Exception as e:
        logger.error("[Book] 写入失败(%d条丢失，订单簿是当前态无法恢复): %s", len(rows), e)
        try: conn.rollback()
        except Exception: pass


def _l2_sync_loop(symbols: list):
    """后台线程: 定时从 Redis 同步 L2 到内存"""
    r = get_redis()
    if r is None:
        return
    while not _stop.is_set():
        t0 = time.monotonic()
        try:
            _sync_books(r, symbols)
        except Exception as e:
            logger.error("[L2-Sync] 异常: %s", e)
        elapsed = time.monotonic() - t0
        _stop.wait(max(0.0, 0.5 - elapsed))  # 同步频率 0.5s


def _l2_raw_loop(symbols: list):
    """后台线程: 定时采样 L2 原始数据并写库。
    同时触发一次订单簿快照(共享 snapshot_id)以保证两表可关联回放。"""
    while not _stop.is_set():
        t0 = time.monotonic()
        try:
            sid = _write_l2_raw(symbols)
            # L2 raw 和 book snapshot 共享同一个 snapshot_id，保证可关联
            if sid:
                _write_book_snapshot(symbols, snapshot_id=sid)
        except Exception as e:
            logger.error("[L2-Raw] 异常: %s", e)
        elapsed = time.monotonic() - t0
        _stop.wait(max(0.0, args.l2_interval - elapsed))


def _book_snapshot_loop(symbols: list):
    """后台线程: 在 L2 raw 采样间隔之间额外采样聚合订单簿(独立 snapshot_id)。
    如果 book_interval >= l2_interval 则本线程基本不额外触发(L2 raw 线程已附带)。"""
    while not _stop.is_set():
        t0 = time.monotonic()
        try:
            _write_book_snapshot(symbols)
        except Exception as e:
            logger.error("[Book] 异常: %s", e)
        elapsed = time.monotonic() - t0
        _stop.wait(max(0.0, args.book_interval - elapsed))


# ══════════════════════════════════════════════════════════════════
# 13. 状态打印
# ══════════════════════════════════════════════════════════════════

def _status_loop():
    while not _stop.is_set():
        _stop.wait(args.status_interval)
        if _stop.is_set():
            break
        with _stats_lock:
            s = dict(_stats)
        now_str = datetime.now().strftime('%H:%M:%S')
        logger.info(
            "[状态 %s] TOS读=%d 写=%d | K线生成=%d 落库=%d | "
            "L1=%d | L2=%d | Book=%d",
            now_str, s['tos_entries'], s['tos_rows'],
            s['bar_built'], s['bar_flushed'],
            s['l1_rows'], s['l2_rows'], s['book_rows']
        )


# ══════════════════════════════════════════════════════════════════
# 14. 入口
# ══════════════════════════════════════════════════════════════════

def main():
    logger.info("=" * 60)
    logger.info("  CM Market Recorder (Redis 消费版)")
    logger.info("  Redis: %s:%s/%s  前缀=%s",
                args.redis_host, args.redis_port, args.redis_db, PFX)
    logger.info("  DB:    %s:%s/%s",
                DB_CONFIG['host'], DB_CONFIG['port'], DB_CONFIG['dbname'])
    logger.info("  表:    TOS=%s", args.tos_table)
    logger.info("         Bar=%s", args.bar_table)
    logger.info("         L1=%s", args.l1_table)
    logger.info("         L2=%s", args.l2_table)
    logger.info("         Book=%s", args.book_table)
    logger.info("  间隔:  TOS=%.1fs  L1=%.1fs  L2=%.1fs  Book=%.1fs  BarFlush=%.1fs",
                args.tos_interval, args.l1_interval, args.l2_interval,
                args.book_interval, args.bar_flush_interval)
    logger.info("  K线:   %d秒粒度  grace=%.1fs", args.bar_secs, args.grace_secs)
    logger.info("=" * 60)

    if not HAS_REDIS:
        logger.error("缺少 redis 库，无法运行")
        sys.exit(1)
    if not HAS_PSYCOPG2:
        logger.error("缺少 psycopg2 库，无法运行")
        sys.exit(1)

    symbols = load_symbols()
    if not symbols:
        logger.error("合约列表为空")
        sys.exit(1)

    # 验证 Redis
    r = get_redis()
    try:
        r.ping()
        logger.info("Redis 连接成功")
    except Exception as e:
        logger.error("Redis 连接失败: %s", e)
        sys.exit(1)

    if check_hub_alive():
        logger.info("检测到 ppro8_feed_hub 心跳正常")
    else:
        logger.warning("未检测到 ppro8_feed_hub 心跳，数据可能为空或过期。"
                       "请确认 ppro8_feed_hub.py 正在运行且订阅了 CM 合约。")

    # 初始化游标持久化 key 并从 Redis 恢复游标
    _init_cursor_keys()
    saved_tos = _load_cursors_from_redis(r, CURSOR_KEY_TOS)
    saved_bar = _load_cursors_from_redis(r, CURSOR_KEY_BAR)
    if saved_tos:
        with _tos_cursor_lock:
            _tos_cursor.update(saved_tos)
    if saved_bar:
        with _bar_tos_cursor_lock:
            _bar_tos_cursor.update(saved_bar)

    # 建表 & 分区
    conn = get_db_conn('maint')
    if conn is None:
        logger.error("DB 连接失败，退出")
        sys.exit(1)

    tables_info = [
        (args.tos_table,  TOS_COLUMNS_SQL,  'created_at'),
        (args.l1_table,   L1_COLUMNS_SQL,   'created_at'),
        (args.l2_table,   L2_COLUMNS_SQL,   'snapshot_at'),
        (args.book_table, BOOK_COLUMNS_SQL, 'snapshot_at'),
    ]
    for table, cols, part_col in tables_info:
        if not ensure_parent_table(conn, table, cols, part_col):
            sys.exit(1)
        ensure_partitions_ahead(conn, table, part_col)

    # 迁移：为已存在的 L2/Book 表添加 snapshot_id 列(新建的表已包含该列，
    # 这里是为了兼容升级前已建好的表)
    _migrate_add_column(conn, args.l2_table, 'snapshot_id', "TEXT NOT NULL", "'migrated'")
    _migrate_add_column(conn, args.book_table, 'snapshot_id', "TEXT NOT NULL", "'migrated'")

    # cm_minute_bars 不做按天分区(主键约束+ON CONFLICT保证幂等)，直接建普通表
    bar_schema, bar_name = _split_table(args.bar_table)
    try:
        with conn.cursor() as cur:
            cur.execute(f'CREATE SCHEMA IF NOT EXISTS "{bar_schema}"')
            cur.execute(f'''
                CREATE TABLE IF NOT EXISTS "{bar_schema}"."{bar_name}" (
                    {BAR_COLUMNS_SQL}
                )
            ''')
        conn.commit()
        logger.info("K线表已就绪: %s", args.bar_table)
    except Exception as e:
        conn.rollback()
        logger.error("创建K线表失败: %s", e)
        sys.exit(1)

    # 首轮同步 L2
    logger.info("首轮 L2 同步...")
    _sync_books(r, symbols)

    # 创建索引
    ensure_indexes(conn)

    # 启动所有后台线程
    tables_with_col = [(t, c) for t, _, c in tables_info]
    threads = [
        threading.Thread(target=_tos_loop, args=(symbols,), daemon=True, name='TOS'),
        threading.Thread(target=_bar_poll_loop, args=(symbols,), daemon=True, name='BarPoll'),
        threading.Thread(target=_bar_build_loop, args=(symbols,), daemon=True, name='BarBuild'),
        threading.Thread(target=_bar_flush_loop, daemon=True, name='BarFlush'),
        threading.Thread(target=_l1_loop, args=(symbols,), daemon=True, name='L1'),
        threading.Thread(target=_l2_sync_loop, args=(symbols,), daemon=True, name='L2Sync'),
        threading.Thread(target=_l2_raw_loop, args=(symbols,), daemon=True, name='L2Raw'),
        threading.Thread(target=_book_snapshot_loop, args=(symbols,), daemon=True, name='BookSnap'),
        threading.Thread(target=_partition_maintenance_loop, args=(tables_with_col,),
                         daemon=True, name='Partition'),
        threading.Thread(target=_cursor_persist_loop, daemon=True, name='CursorPersist'),
        threading.Thread(target=_status_loop, daemon=True, name='Status'),
    ]
    for t in threads:
        t.start()

    logger.info("系统就绪 (Ctrl+C 停止)")
    try:
        while not _stop.is_set():
            time.sleep(1)
    finally:
        _stop.set()
        # 退出前最后一次落库
        try:
            _flush_bars()
        except Exception:
            pass
        # 退出前持久化游标到 Redis
        try:
            with _tos_cursor_lock:
                tos_snap = dict(_tos_cursor)
            with _bar_tos_cursor_lock:
                bar_snap = dict(_bar_tos_cursor)
            _save_cursors_to_redis(r, CURSOR_KEY_TOS, tos_snap)
            _save_cursors_to_redis(r, CURSOR_KEY_BAR, bar_snap)
            logger.info("游标已持久化: TOS=%d只  Bar=%d只", len(tos_snap), len(bar_snap))
        except Exception as e:
            logger.warning("退出时保存游标失败: %s", e)
        with _stats_lock:
            s = dict(_stats)
        logger.info("已退出。累计: TOS=%d  K线=%d  L1=%d  L2=%d  Book=%d",
                    s['tos_rows'], s['bar_flushed'], s['l1_rows'],
                    s['l2_rows'], s['book_rows'])


if __name__ == '__main__':
    main()
