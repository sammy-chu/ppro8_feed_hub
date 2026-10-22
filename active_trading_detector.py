"""
活跃成交检测程序 — 检测"过去60秒内成交次数 > 3次"的股票 (Redis 消费版)
并同时检测 "过去2秒内同一股数成交 > 3次" 的冰山订单，分两张表存储。

数据流:
    ppro8_feed_hub.py
        ↓ 写入 Redis (ppro8:tos:{symbol} Stream: price/size/ts)
    本程序每 --interval 秒批量读取全部白名单的新增TOS成交(增量游标)
        ↓ 本地维护每只股票最近60秒的成交时间戳列表(滚动窗口)
    判定1: 60秒内成交次数 > --min-count(默认3) 即为"活跃" -> 写入 active_trading_symbols
    判定2: 2秒内同一股数成交 > --iceberg-count(默认3) 即为"冰山" -> 写入 iceberg_symbols (带3分钟保鲜期)

用法:
    python active_trading_detector.py --file BL.txt --window-secs 60 --min-count 3

依赖:
    pip install redis psycopg2-binary
"""

import os
import sys
import time
import signal
import argparse
import datetime
import threading
from collections import deque
from typing import Optional

try:
    import redis
    HAS_REDIS = True
except ImportError:
    HAS_REDIS = False
    print("错误: 未找到 redis 库，无法读取行情数据。pip install redis")

try:
    import psycopg2
    import psycopg2.extras
    HAS_PSYCOPG2 = True
except ImportError:
    HAS_PSYCOPG2 = False
    print("警告: 未找到 psycopg2，DB 写入不可用。pip install psycopg2-binary")

# ══════════════════════════════════════════════
# 1. 参数
# ══════════════════════════════════════════════

parser = argparse.ArgumentParser(description='活跃成交检测程序(Redis消费版)')
parser.add_argument('--file',        type=str, required=True,  help='股票白名单 txt 文件')
parser.add_argument('--window-secs', type=float, default=60.0, help='滚动检测窗口秒数(默认60秒)')
parser.add_argument('--min-count',   type=int,   default=3,    help='窗口内成交次数阈值,>此值算活跃(默认3)')
parser.add_argument('--iceberg-window', type=float, default=2.0, help='冰山订单连击检测窗口秒数(默认2秒)')
parser.add_argument('--iceberg-count', type=int,   default=3,    help='冰山订单连击次数阈值(默认3次)')
parser.add_argument('--interval',    type=float, default=1.0,  help='检测刷新间隔秒(默认1秒)')
parser.add_argument('--table',       type=str, default='market_data.active_trading_symbols',
                    help='活跃股票目标表名(含schema)')
parser.add_argument('--iceberg-table', type=str, default='market_data.iceberg_symbols',
                    help='冰山连击股票目标表名(含schema)')
parser.add_argument('--cross-iceberg-table', type=str, 
                    default='market_data.cross_iceberg_symbols', 
                    help='跨股票同秒同股数检测目标表名')
parser.add_argument('--cross-min-seconds', type=int, default=2, 
                    help='跨股票匹配最少不同秒数(默认2)')
parser.add_argument('--trade-table',  type=str, default='market_data.tos_trade_detail',
                    help='逐笔成交明细表名(含schema,存储price/size/ts)')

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

_stop = False

def _handle_signal(signum, _frame):
    global _stop
    _stop = True

signal.signal(signal.SIGINT, _handle_signal)
signal.signal(signal.SIGTERM, _handle_signal)

def _ts() -> str:
    return datetime.datetime.now().strftime('%H:%M:%S')

# ══════════════════════════════════════════════
# 2. 白名单
# ══════════════════════════════════════════════

def load_symbols() -> list:
    path = args.file
    if not os.path.exists(path):
        print(f"白名单文件不存在: {path}")
        sys.exit(1)
    for enc in ('utf-8-sig', 'utf-8', 'gbk'):
        try:
            with open(path, 'r', encoding=enc) as f:
                syms = [
                    line.strip().split(',')[0].strip().upper()
                    for line in f
                    if line.strip() and not line.startswith('#')
                ]
            print(f"白名单: {path}  {len(syms)} 只")
            return syms
        except UnicodeDecodeError:
            continue
    print(f"无法识别白名单文件编码: {path}")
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
# 4. 本地状态: 每只股票最近 window_secs 内的成交时间戳(滚动窗口)
# ══════════════════════════════════════════════

_trade_times: dict = {}        # symbol -> deque[tuple[float, int]] (成交时间戳, size)
_trade_times_lock = threading.Lock()

_tos_cursor: dict = {}         # symbol -> 上次读到的 Stream entry-id
_tos_cursor_lock = threading.Lock()

# 逐笔成交明细缓冲: 后台TOS线程写入, 主循环统一flush到DB
_trade_detail_buf: list = []   # [(sym, price, size, ts), ...]
_trade_detail_lock = threading.Lock()

def _next_stream_id(last_id: str) -> str:
    """返回 last_id 之后的下一个 Stream ID。

    Redis 5.x 不支持 XRANGE 的 `(` 排他区间（6.2 才引入），
    因此通过递增游标的方式等价实现“读取该 ID 之后的新增数据”。
    """
    if last_id == '0':
        return '0'
    ms, seq = last_id.split('-', 1)
    ms = int(ms)
    seq = int(seq)
    if seq < 0xFFFFFFFFFFFFFFFF:
        return f"{ms}-{seq + 1}"
    return f"{ms + 1}-0"

def _poll_tos_batch(r: 'redis.Redis', symbols: list):
    """批量读取这批股票自上次游标之后的新增TOS成交，更新 _trade_times。"""
    with _tos_cursor_lock:
        cursors = {s: _tos_cursor.get(s, '0') for s in symbols}
    pipe = r.pipeline(transaction=False)
    for sym in symbols:
        last_id = cursors[sym]
        start = _next_stream_id(last_id)
        pipe.xrange(f"{PFX}:tos:{sym}", min=start, max='+', count=2000)
    try:
        results = pipe.execute()
    except Exception as e:
        print(f"[{_ts()}] Redis 读取失败: {e}")
        return

    new_cursors = {}
    with _trade_times_lock:
        for sym, entries in zip(symbols, results):
            if not entries:
                continue
            if sym not in _trade_times:
                _trade_times[sym] = deque()
            for entry_id, fields in entries:
                try:
                    ts = float(fields.get('ts', 0) or 0)
                    size = int(fields.get('size', 0) or 0)
                    price = float(fields.get('price', 0) or 0)
                except (ValueError, TypeError):
                    continue
                if ts <= 0:
                    continue
                _trade_times[sym].append((ts, size))
                with _trade_detail_lock:
                    _trade_detail_buf.append((sym, price, size, ts))
            new_cursors[sym] = entries[-1][0]

    if new_cursors:
        with _tos_cursor_lock:
            _tos_cursor.update(new_cursors)

def _prune_and_count(now: float) -> dict:
    """清掉所有股票超过窗口期的旧记录，返回包含统计信息的字典。"""
    cutoff_active = now - args.window_secs
    cutoff_iceberg = now - args.iceberg_window
    results = {}
    
    with _trade_times_lock:
        # 使用 list() 防止在迭代时修改字典
        for sym in list(_trade_times.keys()):
            records = _trade_times[sym]
            
            # 以最长的窗口 (active window, 默认60s) 作为清理边界
            while records and records[0][0] < cutoff_active:
                records.popleft()
                
            if not records:
                # 记录为空，从字典中删除，避免内存泄漏，且不返回在结果中
                del _trade_times[sym]
            else:
                # 活跃检测基于完整记录 (例如60秒)
                total_count = len(records)
                
                # 冰山检测只看最近 N 秒 (例如2秒)
                size_counts = {}
                for ts, sz in reversed(records):
                    if ts >= cutoff_iceberg:
                        size_counts[sz] = size_counts.get(sz, 0) + 1
                    else:
                        break # 因为是从新到旧遍历，一旦遇到老于 2秒 的，后面的肯定更老
                        
                is_iceberg = False
                iceberg_size = None
                iceberg_count = 0
                
                # 找出同一股数出现次数超过 iceberg_count 的最大记录
                for sz, cnt in size_counts.items():
                    if cnt > args.iceberg_count and cnt > iceberg_count:
                        is_iceberg = True
                        iceberg_size = sz
                        iceberg_count = cnt
                        
                results[sym] = {
                    'trade_count': total_count,
                    'is_iceberg': is_iceberg,
                    'iceberg_size': iceberg_size,
                    'iceberg_count': iceberg_count
                }
    return results

def _detect_cross_iceberg() -> list:
    """
    检测过去60秒内，不同股票在 ≥cross_min_seconds 个不同秒以相同股数成交的组合。
    
    返回: [{'symbols': sorted_list, 'size': int, 'matched_seconds': sorted_list_of_seconds}]
    """
    from collections import defaultdict
    
    # 1. 构建索引: (second_int, size) -> set(symbols)
    sec_size_to_symbols = defaultdict(set)
    
    with _trade_times_lock:
        for sym, records in _trade_times.items():
            for ts, size in records:
                sec_int = int(ts)
                sec_size_to_symbols[(sec_int, size)].add(sym)
    
    # 2. 按 size 分组: size -> {symbol -> set(seconds)}
    size_to_sym_secs = defaultdict(lambda: defaultdict(set))
    
    for (sec_int, size), symbols in sec_size_to_symbols.items():
        if len(symbols) >= 2:  # 该秒该股数至少2只股票
            for sym in symbols:
                size_to_sym_secs[size][sym].add(sec_int)
    
    # 3. 对每个 size，找出 ≥2只股票共享 ≥cross_min_seconds 个相同秒的组合
    results = []
    
    for size, sym_secs in size_to_sym_secs.items():
        syms = list(sym_secs.keys())
        if len(syms) < 2:
            continue
        
        # 两两比较找交集（白名单股票数有限，O(n^2) 可接受）
        for i in range(len(syms)):
            for j in range(i + 1, len(syms)):
                common_secs = sym_secs[syms[i]] & sym_secs[syms[j]]
                if len(common_secs) >= args.cross_min_seconds:
                    results.append({
                        'symbols': sorted([syms[i], syms[j]]),
                        'size': size,
                        'matched_seconds': sorted(common_secs),
                    })
    
    return results

def _tos_poll_loop(symbols: list):
    """后台线程：定时批量读取全部白名单股票的新增TOS成交。"""
    r = get_redis()
    if r is None:
        print("[TOS] Redis 未连接，无法读取成交数据")
        return
    BATCH = 200
    while not _stop:
        t0 = time.monotonic()
        for i in range(0, len(symbols), BATCH):
            if _stop:
                break
            _poll_tos_batch(r, symbols[i:i + BATCH])
        elapsed = time.monotonic() - t0
        # 轮询频率与检测频率解耦但保持接近,避免成交堆积太久才被读到
        time.sleep(max(0.0, min(args.interval, 1.0) - elapsed))

# ══════════════════════════════════════════════
# 5. 数据库连接 & 建表
# ══════════════════════════════════════════════

_db_conn = None

def get_db_conn():
    global _db_conn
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
        print("错误: psycopg2 未安装，无法写入数据库")
        return None
    try:
        _db_conn = psycopg2.connect(**DB_CONFIG)
        _db_conn.autocommit = False
        print(f"[{_ts()}] DB 连接成功: {DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['dbname']}")
        return _db_conn
    except Exception as e:
        print(f"[{_ts()}] DB 连接失败: {e}")
        return None

CREATE_TABLE_SQL = """
CREATE SCHEMA IF NOT EXISTS market_data;

CREATE TABLE IF NOT EXISTS {table} (
    symbol             VARCHAR(20)  NOT NULL,
    trade_count        INTEGER      NOT NULL,
    window_secs        INTEGER      NOT NULL,
    first_detected_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at         TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    PRIMARY KEY (symbol)
);
"""

CREATE_ICEBERG_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS {iceberg_table} (
    symbol              VARCHAR(20)  NOT NULL,
    iceberg_size        INTEGER      NOT NULL,
    iceberg_count       INTEGER      NOT NULL,
    iceberg_detected_at TIMESTAMPTZ  NOT NULL,
    updated_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    PRIMARY KEY (symbol)
);
"""

CREATE_CROSS_ICEBERG_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS {cross_iceberg_table} (
    symbol_group        TEXT         NOT NULL,
    trade_size          INTEGER      NOT NULL,
    match_count         INTEGER      NOT NULL,
    matched_times       TEXT[]       NOT NULL,
    detected_at         TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    PRIMARY KEY (symbol_group, trade_size)
);
"""

CREATE_TRADE_DETAIL_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS {trade_table} (
    id           BIGSERIAL        PRIMARY KEY,
    symbol       VARCHAR(20)      NOT NULL,
    price        DOUBLE PRECISION NOT NULL,
    size         INTEGER          NOT NULL,
    trade_ts     DOUBLE PRECISION NOT NULL,
    received_at  TIMESTAMPTZ      NOT NULL DEFAULT NOW()
);
"""

def ensure_table(conn):
    try:
        with conn.cursor() as cur:
            cur.execute(CREATE_TABLE_SQL.format(table=args.table))
            cur.execute(CREATE_ICEBERG_TABLE_SQL.format(iceberg_table=args.iceberg_table))
            cur.execute(CREATE_CROSS_ICEBERG_TABLE_SQL.format(cross_iceberg_table=args.cross_iceberg_table))
            cur.execute(CREATE_TRADE_DETAIL_TABLE_SQL.format(trade_table=args.trade_table))
            
            # 由于之前版本在 active_trading_symbols 中添加了 iceberg 字段，
            # 我们可以保留它们不报错，或者什么都不做（如果它们存在也不会影响新逻辑）
            # 新逻辑不再写入这些字段，因此恢复到了原始功能。
        conn.commit()
        print(f"[{_ts()}] 表已就绪: {args.table}、{args.iceberg_table}、{args.cross_iceberg_table} 和 {args.trade_table}")
    except Exception as e:
        print(f"[{_ts()}] 建表失败: {e}")
        conn.rollback()

def clear_table(conn):
    try:
        with conn.cursor() as cur:
            cur.execute(f"TRUNCATE TABLE {args.table};")
            cur.execute(f"TRUNCATE TABLE {args.iceberg_table};")
            cur.execute(f"TRUNCATE TABLE {args.cross_iceberg_table};")
            cur.execute(f"TRUNCATE TABLE {args.trade_table};")
        conn.commit()
        print(f"[{_ts()}] 启动初始化: 已清空表 {args.table}、{args.iceberg_table}、{args.cross_iceberg_table} 和 {args.trade_table}")
    except Exception as e:
        print(f"[{_ts()}] 清空表失败: {e}")
        conn.rollback()

# ══════════════════════════════════════════════════════════════════
# 6. 同步逻辑
# ══════════════════════════════════════════════════════════════════

# -- 活跃名单同步 (60秒) --
UPSERT_ACTIVE_SQL = """
INSERT INTO {table} (symbol, trade_count, window_secs, first_detected_at, updated_at)
VALUES %s
ON CONFLICT (symbol) DO UPDATE SET
    trade_count   = EXCLUDED.trade_count,
    window_secs   = EXCLUDED.window_secs,
    updated_at    = EXCLUDED.updated_at
"""

DELETE_ACTIVE_SQL = "DELETE FROM {table} WHERE symbol = ANY(%s)"

_prev_active: set = set()

def sync_active_symbols(conn, active_stats: dict) -> tuple:
    global _prev_active
    now_dt = datetime.datetime.now(datetime.timezone.utc)
    final_active_set = set(active_stats.keys())
    
    newly_active = final_active_set - _prev_active
    still_active = final_active_set & _prev_active
    no_longer_active = _prev_active - final_active_set

    try:
        with conn.cursor() as cur:
            if no_longer_active:
                cur.execute(DELETE_ACTIVE_SQL.format(table=args.table), (list(no_longer_active),))

            upsert_syms = newly_active | still_active
            if upsert_syms:
                values = []
                for sym in upsert_syms:
                    trade_count = active_stats[sym]['trade_count']
                    values.append((
                        sym, 
                        trade_count, 
                        int(args.window_secs), 
                        now_dt, 
                        now_dt
                    ))
                psycopg2.extras.execute_values(
                    cur, UPSERT_ACTIVE_SQL.format(table=args.table), values, page_size=500,
                )
        conn.commit()
    except Exception as e:
        print(f"[{_ts()}] 活跃名单同步失败: {e}")
        try: conn.rollback()
        except Exception: pass
        return 0, 0, 0

    _prev_active = final_active_set
    return len(newly_active), len(still_active), len(no_longer_active)

# -- 冰山连击名单同步 (2秒触发，3分钟保鲜) --
UPSERT_ICEBERG_SQL = """
INSERT INTO {table} (symbol, iceberg_size, iceberg_count, iceberg_detected_at, updated_at)
VALUES %s
ON CONFLICT (symbol) DO UPDATE SET
    iceberg_size        = EXCLUDED.iceberg_size,
    iceberg_count       = EXCLUDED.iceberg_count,
    iceberg_detected_at = EXCLUDED.iceberg_detected_at,
    updated_at          = EXCLUDED.updated_at
"""

DELETE_ICEBERG_SQL = "DELETE FROM {table} WHERE symbol = ANY(%s)"

_prev_iceberg: set = set()
_iceberg_memory: dict = {}  # symbol -> (expire_time, size, count, detected_at_dt)

def sync_iceberg_symbols(conn, iceberg_stats: dict) -> tuple:
    global _prev_iceberg, _iceberg_memory
    
    now_dt = datetime.datetime.now(datetime.timezone.utc)
    now_ts = now_dt.timestamp()
    
    # 1. 触发冰山，更新记忆(保质期 3 分钟)
    for sym, data in iceberg_stats.items():
        _iceberg_memory[sym] = (
            now_ts + 180, 
            data['iceberg_size'], 
            data['iceberg_count'],
            now_dt
        )
            
    # 2. 清理过期记忆，构建本轮冰山集合
    final_iceberg_set = set()
    for sym in list(_iceberg_memory.keys()):
        expire_time, mem_size, mem_count, mem_dt = _iceberg_memory[sym]
        if now_ts <= expire_time:
            final_iceberg_set.add(sym)
        else:
            del _iceberg_memory[sym]
            
    newly_iceberg = final_iceberg_set - _prev_iceberg
    still_iceberg = final_iceberg_set & _prev_iceberg
    no_longer_iceberg = _prev_iceberg - final_iceberg_set
    
    try:
        with conn.cursor() as cur:
            if no_longer_iceberg:
                cur.execute(DELETE_ICEBERG_SQL.format(table=args.iceberg_table), (list(no_longer_iceberg),))

            upsert_syms = newly_iceberg | still_iceberg
            if upsert_syms:
                values = []
                for sym in upsert_syms:
                    expire_time, mem_size, mem_count, mem_dt = _iceberg_memory[sym]
                    values.append((
                        sym, 
                        mem_size, 
                        mem_count, 
                        mem_dt, 
                        now_dt
                    ))
                psycopg2.extras.execute_values(
                    cur, UPSERT_ICEBERG_SQL.format(table=args.iceberg_table), values, page_size=500,
                )
        conn.commit()
    except Exception as e:
        print(f"[{_ts()}] 冰山名单同步失败: {e}")
        try: conn.rollback()
        except Exception: pass
        return 0, 0, 0

    _prev_iceberg = final_iceberg_set
    return len(newly_iceberg), len(still_iceberg), len(no_longer_iceberg)

# -- 跨股票同秒同股数同步 --
UPSERT_CROSS_ICEBERG_SQL = """
INSERT INTO {table} (symbol_group, trade_size, match_count, matched_times, detected_at, updated_at)
VALUES %s
ON CONFLICT (symbol_group, trade_size) DO UPDATE SET
    match_count   = EXCLUDED.match_count,
    matched_times = EXCLUDED.matched_times,
    updated_at    = EXCLUDED.updated_at
"""

DELETE_STALE_CROSS_ICEBERG_SQL = """
DELETE FROM {table} WHERE updated_at < %s
"""

def sync_cross_iceberg(conn, cross_results: list) -> int:
    """写入跨股票检测结果，返回写入条数。清理超过60秒未更新的旧记录。"""
    now_dt = datetime.datetime.now(datetime.timezone.utc)
    
    try:
        with conn.cursor() as cur:
            if cross_results:
                values = []
                for r in cross_results:
                    symbol_group = ','.join(r['symbols'])
                    times_str = [datetime.datetime.fromtimestamp(s).strftime('%H:%M:%S')
                                 for s in r['matched_seconds']]
                    values.append((
                        symbol_group,
                        r['size'],
                        len(r['matched_seconds']),
                        times_str,
                        now_dt,
                        now_dt,
                    ))
                psycopg2.extras.execute_values(
                    cur,
                    UPSERT_CROSS_ICEBERG_SQL.format(table=args.cross_iceberg_table),
                    values, page_size=500,
                )
            
            # 清理60秒前未更新的记录（已不在窗口内）
            stale_cutoff = now_dt - datetime.timedelta(seconds=args.window_secs)
            cur.execute(
                DELETE_STALE_CROSS_ICEBERG_SQL.format(table=args.cross_iceberg_table),
                (stale_cutoff,)
            )
        conn.commit()
        return len(cross_results)
    except Exception as e:
        print(f"[{_ts()}] 跨股票检测同步失败: {e}")
        try: conn.rollback()
        except Exception: pass
        return 0

# -- 逐笔成交明细同步 (保留 price/size/ts) --
INSERT_TRADE_DETAIL_SQL = """
INSERT INTO {table} (symbol, price, size, trade_ts)
VALUES %s
"""

def sync_trade_details(conn) -> int:
    """把后台TOS线程累积的逐笔成交明细批量写入DB，返回写入条数。失败时放回缓冲重试。"""
    global _trade_detail_buf
    with _trade_detail_lock:
        if not _trade_detail_buf:
            return 0
        batch = _trade_detail_buf
        _trade_detail_buf = []
    try:
        with conn.cursor() as cur:
            psycopg2.extras.execute_values(
                cur, INSERT_TRADE_DETAIL_SQL.format(table=args.trade_table),
                batch, page_size=500,
            )
        conn.commit()
        return len(batch)
    except Exception as e:
        print(f"[{_ts()}] 逐笔明细写入失败: {e}")
        try: conn.rollback()
        except Exception: pass
        # 放回缓冲待下轮重试，避免丢失成交明细
        with _trade_detail_lock:
            _trade_detail_buf = batch + _trade_detail_buf
        return 0

# ══════════════════════════════════════════════
# 7. 主循环
# ══════════════════════════════════════════════

def run_once(conn, round_num: int):
    t0 = time.monotonic()
    now = time.time()
    stats = _prune_and_count(now)
    
    # 1. 活跃检测名单 (60s内成交 > min_count)
    active_stats = {
        s: res for s, res in stats.items() 
        if res['trade_count'] > args.min_count
    }
    
    # 2. 冰山检测名单 (当前这1秒内触发了冰山连击的)
    iceberg_stats = {
        s: res for s, res in stats.items() 
        if res['is_iceberg']
    }

    n_new = n_upd = n_del = 0
    i_new = i_upd = i_del = 0
    
    # 3. 跨股票同秒同股数检测
    cross_results = _detect_cross_iceberg()
    cross_count = 0
    trade_detail_count = 0

    if conn is not None:
        n_new, n_upd, n_del = sync_active_symbols(conn, active_stats)
        i_new, i_upd, i_del = sync_iceberg_symbols(conn, iceberg_stats)
        cross_count = sync_cross_iceberg(conn, cross_results)
        trade_detail_count = sync_trade_details(conn)

    elapsed = time.monotonic() - t0
    
    # 提取连击信息打印
    iceberg_msgs = [f"{s}({res['iceberg_count']}x{res['iceberg_size']})" 
                    for s, res in iceberg_stats.items()]
    iceberg_str = f" [触发连击: {', '.join(iceberg_msgs)}]" if iceberg_msgs else ""
    
    # 控制台打印跨股票信息
    cross_str = ""
    if cross_results:
        cross_msgs = [f"{','.join(r['symbols'])}({r['size']}x{len(r['matched_seconds'])}s)"
                      for r in cross_results[:5]]  # 最多显示5条
        cross_str = f" [跨股: {'; '.join(cross_msgs)}]"
    
    print(f"[{_ts()}] 第{round_num}轮 | 活跃 {len(active_stats):3d} (新{n_new:2d} 删{n_del:2d}) | "
          f"冰山保鲜 {len(_iceberg_memory):3d} (新{i_new:2d} 删{i_del:2d}) | "
          f"跨股 {cross_count:2d} | 逐笔 {trade_detail_count:4d} | 耗时 {elapsed:.3f}s{iceberg_str}{cross_str}")

def main():
    print("=" * 60)
    print("  活跃成交检测程序 (双表解耦版)")
    print(f"  Redis: {args.redis_host}:{args.redis_port}/{args.redis_db}  前缀={PFX}")
    print(f"  DB:    {DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['dbname']}")
    print(f"  表1(活跃): {args.table}")
    print(f"  表2(冰山): {args.iceberg_table}")
    print(f"  表3(跨股): {args.cross_iceberg_table}")
    print(f"  表4(逐笔明细): {args.trade_table}")
    print(f"  规则1(活跃): 过去{args.window_secs:.0f}秒内成交次数 > {args.min_count} 次")
    print(f"  规则2(冰山): 过去{args.iceberg_window:.0f}秒内同一股数连击 > {args.iceberg_count} 次 (置顶3分钟)")
    print(f"  规则3(跨股): 过去{args.window_secs:.0f}秒内 ≥2只股票在 ≥{args.cross_min_seconds}个不同秒以相同股数成交")
    print(f"  检测间隔: {args.interval}s")
    print("=" * 60)

    symbols = load_symbols()

    r = get_redis()
    if r is None:
        print("未安装 redis 库，无法运行")
        sys.exit(1)
    try:
        r.ping()
        print(f"[{_ts()}] Redis 连接成功")
    except Exception as e:
        print(f"[{_ts()}] Redis 连接失败: {e}")
        sys.exit(1)

    if check_hub_alive():
        print(f"[{_ts()}] 检测到 ppro8_feed_hub 心跳正常")
    else:
        print(f"[{_ts()}] 警告: 未检测到 ppro8_feed_hub 心跳，"
              f"行情数据可能为空或已过期。请确认 ppro8_feed_hub.py 正在运行，"
              f"且 --redis-host/--key-prefix 与本程序一致。")

    conn = get_db_conn()
    if conn is not None:
        ensure_table(conn)
        clear_table(conn)
    else:
        print(f"[{_ts()}] 警告: DB 连接失败，结果将无法写入")

    # 后台线程持续拉取TOS增量
    poll_thread = threading.Thread(target=_tos_poll_loop, args=(symbols,),
                                    daemon=True, name='TosPoll')
    poll_thread.start()

    print(f"[{_ts()}] 运行中，按 Ctrl+C 停止...\n")
    round_num = 0
    while not _stop:
        round_num += 1
        conn = get_db_conn()  # 自动重连
        run_once(conn, round_num)
        for _ in range(int(args.interval * 10)):
            if _stop:
                break
            time.sleep(0.1)

    print(f"\n[{_ts()}] 已停止，共运行 {round_num} 轮")

if __name__ == '__main__':
    main()
