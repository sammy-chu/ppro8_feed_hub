"""
活跃成交检测程序 — 检测"过去60秒内成交次数 > 3次"的股票 (Redis 消费版)

不直接向 PPro8 发送 Register/SetOutput/Deregister，也不绑定 UDP 端口监听
TOS —— 这些只有 ppro8_feed_hub.py 一个进程会做(原因见该文件的说明: PPro8
的订阅命令只用 symbol+feedtype 定位，没有客户端标识字段，多进程并发调用
时无法确认服务端是否按调用者隔离状态，为避免冲突统一收口到一个进程)。

数据流:
    ppro8_feed_hub.py
        ↓ 写入 Redis (ppro8:tos:{symbol} Stream: price/size/ts)
    本程序每 --interval 秒批量读取全部白名单的新增TOS成交(增量游标)
        ↓ 本地维护每只股票最近60秒的成交时间戳列表(滚动窗口)
    判定: 60秒内成交次数 > --min-count(默认3) 即为"活跃"
        ↓ 与表中现有记录比较: 新活跃的 INSERT，不再活跃的 DELETE，
          仍活跃的 UPDATE 计数(不做无意义的全表重写)
    PostgreSQL  market_data.active_trading_symbols (只保留当前活跃的股票)

用法:
    python active_trading_detector.py --file BL.txt
    python active_trading_detector.py --file BL.txt --window-secs 60 --min-count 3
    python active_trading_detector.py --file BL.txt --interval 1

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
import argparse
import datetime
import threading
from collections import deque, Counter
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
parser.add_argument('--interval',    type=float, default=1.0,  help='检测刷新间隔秒(默认1秒)')
parser.add_argument('--table',       type=str, default='market_data.active_trading_symbols',
                    help='目标表名(含schema)')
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
# 用 deque 存时间戳,每轮清掉超过窗口期的旧记录。
# 跟 volatility_tracker.py/market_monitor_clean.py 一样用 Stream 游标
# 增量读取，避免重复处理同一条成交。

_trade_times: dict = {}        # symbol -> deque[(float, int)] (成交时刻, 股数)
_trade_times_lock = threading.Lock()

_tos_cursor: dict = {}         # symbol -> 上次读到的 Stream entry-id
_tos_cursor_lock = threading.Lock()

def _poll_tos_batch(r: 'redis.Redis', symbols: list):
    """批量读取这批股票自上次游标之后的新增TOS成交，更新 _trade_times。"""
    with _tos_cursor_lock:
        cursors = {s: _tos_cursor.get(s, '0') for s in symbols}
    pipe = r.pipeline(transaction=False)
    for sym in symbols:
        last_id = cursors[sym]
        start = f"({last_id}" if last_id != '0' else '0'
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
                except (ValueError, TypeError):
                    continue
                if ts <= 0 or size <= 0:
                    continue
                _trade_times[sym].append((ts, size))
            new_cursors[sym] = entries[-1][0]

    if new_cursors:
        with _tos_cursor_lock:
            _tos_cursor.update(new_cursors)

def _prune_and_count(now: float) -> dict:
    """清掉所有股票超过窗口期的旧时间戳，返回 {symbol: (最大同股数出现次数, 触发的股数)}。"""
    cutoff = now - args.window_secs
    counts = {}
    with _trade_times_lock:
        for sym, times in _trade_times.items():
            while times and times[0][0] < cutoff:
                times.popleft()
            if times:
                sizes = [size for ts, size in times]
                size_counts = Counter(sizes)
                # most_common(1) 返回类似 [(100, 4)]
                trigger_size, max_freq = size_counts.most_common(1)[0]
                counts[sym] = (max_freq, trigger_size)
    return counts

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
    trigger_size       INTEGER      NOT NULL DEFAULT 0,
    window_secs        INTEGER      NOT NULL,
    first_detected_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at         TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    PRIMARY KEY (symbol)
);
"""

def ensure_table(conn):
    try:
        with conn.cursor() as cur:
            cur.execute(CREATE_TABLE_SQL.format(table=args.table))
        conn.commit()
        # 尝试升级表结构：添加 trigger_size 字段
        try:
            with conn.cursor() as cur:
                cur.execute(f"ALTER TABLE {args.table} ADD COLUMN trigger_size INTEGER NOT NULL DEFAULT 0;")
            conn.commit()
            print(f"[{_ts()}] 成功升级表结构：已添加 trigger_size 字段")
        except Exception:
            # 字段可能已存在
            conn.rollback()
            
        print(f"[{_ts()}] 表已就绪: {args.table}")
    except Exception as e:
        print(f"[{_ts()}] 建表失败: {e}")
        conn.rollback()

def clear_table(conn):
    try:
        with conn.cursor() as cur:
            cur.execute(f"TRUNCATE TABLE {args.table};")
        conn.commit()
        print(f"[{_ts()}] 启动初始化: 已清空表 {args.table}")
    except Exception as e:
        print(f"[{_ts()}] 清空表失败: {e}")
        conn.rollback()

# ══════════════════════════════════════════════════════════════════
# 6. 同步活跃股票集合进数据库
# ══════════════════════════════════════════════════════════════════
# 策略: 只对"状态发生变化"的股票做写操作，不做全表重写。
#   - 新活跃(本轮达标，表里没有)   -> INSERT
#   - 仍活跃(本轮达标，表里已存在) -> UPDATE 计数和 updated_at
#   - 不再活跃(表里有，本轮不达标) -> DELETE
# 这样即使全市场几千只股票，每轮真正变化的通常只是其中一小部分，
# 写入量远小于"每轮整表删了重插"。

UPSERT_SQL = """
INSERT INTO {table} (symbol, trade_count, trigger_size, window_secs, first_detected_at, updated_at)
VALUES %s
ON CONFLICT (symbol) DO UPDATE SET
    trade_count  = EXCLUDED.trade_count,
    trigger_size = EXCLUDED.trigger_size,
    window_secs  = EXCLUDED.window_secs,
    updated_at   = EXCLUDED.updated_at
"""

DELETE_SQL = "DELETE FROM {table} WHERE symbol = ANY(%s)"

_prev_active: set = set()   # 上一轮判定为活跃的股票集合(本地缓存,避免每轮查表)

def sync_active_symbols(conn, counts: dict) -> tuple:
    """counts: {symbol: (最大同股数出现次数, 触发的股数)}，只含 max_freq > min_count 的判定在外层做。
    返回 (新增数, 更新数, 删除数)。
    """
    global _prev_active
    now_active = set(counts.keys())
    newly_active = now_active - _prev_active
    still_active = now_active & _prev_active
    no_longer_active = _prev_active - now_active

    now_dt = datetime.datetime.now(datetime.timezone.utc)

    try:
        with conn.cursor() as cur:
            if no_longer_active:
                cur.execute(DELETE_SQL.format(table=args.table), (list(no_longer_active),))

            upsert_syms = newly_active | still_active
            if upsert_syms:
                values = [
                    (sym, counts[sym][0], counts[sym][1], int(args.window_secs), now_dt, now_dt)
                    for sym in upsert_syms
                ]
                psycopg2.extras.execute_values(
                    cur, UPSERT_SQL.format(table=args.table), values, page_size=500,
                )
        conn.commit()
    except Exception as e:
        print(f"[{_ts()}] 同步失败: {e}")
        try: conn.rollback()
        except Exception: pass
        return 0, 0, 0

    _prev_active = now_active
    return len(newly_active), len(still_active), len(no_longer_active)

# ══════════════════════════════════════════════
# 7. 主循环
# ══════════════════════════════════════════════

def run_once(conn, round_num: int):
    t0 = time.monotonic()
    now = time.time()
    counts = _prune_and_count(now)
    # 只保留真正超过阈值的(>min_count，严格大于，符合"次数>3"的要求)
    # c[0] 是 max_freq
    active_counts = {s: c for s, c in counts.items() if c[0] > args.min_count}

    n_new = n_upd = n_del = 0
    if conn is not None:
        n_new, n_upd, n_del = sync_active_symbols(conn, active_counts)

    elapsed = time.monotonic() - t0
    print(f"[{_ts()}] 第{round_num}轮  活跃{len(active_counts)}只  "
          f"新增{n_new} 持续{n_upd} 移除{n_del}  耗时{elapsed:.3f}s")

def main():
    print("=" * 60)
    print("  活跃成交检测程序 (Redis 消费版)")
    print(f"  Redis: {args.redis_host}:{args.redis_port}/{args.redis_db}  前缀={PFX}")
    print(f"  DB:    {DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['dbname']}")
    print(f"  表:    {args.table}")
    print(f"  规则:  过去{args.window_secs:.0f}秒内成交次数 > {args.min_count} 次")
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
