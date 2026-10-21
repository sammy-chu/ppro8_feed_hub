"""
PPro8 L1 报价历史快照写入程序 (Redis 消费版)

不直接向 PPro8 发送 Register/SetOutput/Deregister，也不绑定 UDP 端口监听
L1 —— 这些只有 ppro8_feed_hub.py 一个进程会做(原因见该文件的说明: PPro8
的订阅命令只用 symbol+feedtype 定位，没有客户端标识字段，多进程并发调用
时无法确认服务端是否按调用者隔离状态，为避免冲突统一收口到一个进程)。

数据流:
    ppro8_feed_hub.py
        ↓ 写入 Redis (ppro8:l1:{symbol} Hash: bid/ask/last/ts)
    本程序每 --interval 秒批量 HGETALL 全部白名单
        ↓ 无条件全量 INSERT(纯历史快照，不去重、不覆盖、表会持续增长)
    PostgreSQL  l1_quote_bl

字段映射:
    symbol      = 白名单代码
    bid / ask   = Redis ppro8:l1:{symbol} 的 bid/ask
    last        = 同上 Hash 的 last(hub 有写，顺手带上)
    bid_size / ask_size / volume / tick / market_time
                = 从 Redis 读取，若缺失则为 NULL
    received_at = 本程序写入时的当前时间(数据库 NOW())

只有 Redis 里存在 bid 和 ask 都不为空的股票才会写入一行；缺失任一方的
股票本轮跳过(常见于该股票还没收到过 hub 的 L1 推送，是正常现象，不是错误)。

用法:python l1_quote_writer.py --file BL.txt
    
    python l1_quote_writer.py --file BL.txt --interval 10
    python l1_quote_writer.py --file BL.txt --redis-host 192.168.1.10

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

parser = argparse.ArgumentParser(description='PPro8 L1 报价历史快照写入程序(Redis消费版)')
parser.add_argument('--file',       type=str, required=True,  help='股票白名单 txt 文件')
parser.add_argument('--interval',   type=float, default=10.0, help='写入间隔秒(默认10秒)')
parser.add_argument('--table',      type=str, default='market_data.l1_quote_bl', help='目标表名(含schema)')
parser.add_argument('--batch-size', type=int, default=500,    help='单次executemany的批大小')
parser.add_argument('--once',       action='store_true',      help='只运行一轮后退出')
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
# 4. 从 Redis 批量读取 L1 快照
# ══════════════════════════════════════════════

# 用于记录上一次写入的 Redis 时间戳，避免重复写入未更新的数据
_last_written_ts = {}

def fetch_l1_batch(r: 'redis.Redis', symbols: list) -> list:
    """一次 pipeline 批量 HGETALL 所有股票的 l1 快照。
    只返回 bid 和 ask 都存在且能转成 float 的行，并且仅返回 ts 更新过的数据。
    返回: [(sym, bid, ask, last, ts, bid_size, ask_size, volume, tick, market_time), ...]
    """
    try:
        pipe = r.pipeline(transaction=False)
        for sym in symbols:
            pipe.hgetall(f"{PFX}:l1:{sym}")
        raws = pipe.execute()
    except Exception as e:
        print(f"[{_ts()}] Redis 批量读取失败: {e}")
        return []

    rows = []
    for sym, raw in zip(symbols, raws):
        if not raw:
            continue
        try:
            bid = float(raw.get('bid')) if raw.get('bid') not in (None, '') else None
            ask = float(raw.get('ask')) if raw.get('ask') not in (None, '') else None
            ts_val = float(raw.get('ts')) if raw.get('ts') not in (None, '') else 0.0
        except (ValueError, TypeError):
            continue
            
        if bid is None or ask is None or ts_val == 0.0:
            continue
            
        # 检查是否与上次写入的时间戳相同，如果相同说明盘口没变，跳过
        if _last_written_ts.get(sym) == ts_val:
            continue
            
        try:
            last = float(raw.get('last')) if raw.get('last') not in (None, '') else None
        except (ValueError, TypeError):
            last = None
            
        try:
            bid_size = int(float(raw.get('bid_size'))) if raw.get('bid_size') not in (None, '') else None
        except (ValueError, TypeError):
            bid_size = None
            
        try:
            ask_size = int(float(raw.get('ask_size'))) if raw.get('ask_size') not in (None, '') else None
        except (ValueError, TypeError):
            ask_size = None
            
        try:
            volume = int(float(raw.get('volume'))) if raw.get('volume') not in (None, '') else None
        except (ValueError, TypeError):
            volume = None
            
        tick = raw.get('tick') if raw.get('tick') not in (None, '') else None
        market_time = raw.get('market_time') if raw.get('market_time') not in (None, '') else None

        rows.append((sym, bid, ask, last, ts_val, bid_size, ask_size, volume, tick, market_time))
        # 更新内存中该股票的最后写入时间戳
        _last_written_ts[sym] = ts_val
        
    return rows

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
    id           BIGSERIAL       PRIMARY KEY,
    symbol       VARCHAR(20)     NOT NULL,
    bid          NUMERIC(20, 8)  NOT NULL,
    ask          NUMERIC(20, 8)  NOT NULL,
    bid_size     INTEGER,
    ask_size     INTEGER,
    last         NUMERIC(20, 8),
    volume       BIGINT,
    tick         VARCHAR(5),
    market_time  VARCHAR(30),
    quote_ts     TIMESTAMPTZ,    -- 记录 Redis 中真实的 L1 盘口更新时间
    received_at  TIMESTAMPTZ     NOT NULL DEFAULT NOW()
);

-- 如果表已存在，可能需要添加 quote_ts 列
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = split_part('{table}', '.', 1) AND table_name = split_part('{table}', '.', 2) AND column_name = 'quote_ts') THEN
        ALTER TABLE {table} ADD COLUMN quote_ts TIMESTAMPTZ;
    END IF;
END $$;
"""

def ensure_table(conn):
    try:
        with conn.cursor() as cur:
            cur.execute(CREATE_TABLE_SQL.format(table=args.table))
        conn.commit()
        print(f"[{_ts()}] 表已就绪: {args.table}")
    except Exception as e:
        print(f"[{_ts()}] 建表失败: {e}")
        conn.rollback()

# ══════════════════════════════════════════════
# 6. 批量写入(纯历史快照: 每轮无条件全量INSERT，不去重不覆盖)
# ══════════════════════════════════════════════

INSERT_SQL = """
INSERT INTO {table} (symbol, bid, ask, bid_size, ask_size, last, volume, tick, market_time, quote_ts)
VALUES %s
"""

def write_rows(conn, rows: list) -> int:
    """rows: [(sym, bid, ask, last, ts, bid_size, ask_size, volume, tick, market_time), ...]
    """
    if not rows:
        return 0
    
    # 将时间戳转换为 PostgreSQL 接受的 datetime 对象
    def _to_dt(ts: float) -> datetime.datetime:
        return datetime.datetime.fromtimestamp(ts, tz=datetime.timezone.utc)
        
    values = [(sym, bid, ask, bid_size, ask_size, last, volume, tick, market_time, _to_dt(ts))
              for sym, bid, ask, last, ts, bid_size, ask_size, volume, tick, market_time in rows]
    try:
        with conn.cursor() as cur:
            psycopg2.extras.execute_values(
                cur, INSERT_SQL.format(table=args.table), values,
                page_size=args.batch_size,
            )
        conn.commit()
        return len(values)
    except Exception as e:
        print(f"[{_ts()}] 写入失败: {e}")
        try: conn.rollback()
        except Exception: pass
        return 0

# ══════════════════════════════════════════════
# 7. 主循环
# ══════════════════════════════════════════════

def run_once(r, conn, symbols: list, round_num: int):
    t0 = time.monotonic()
    rows = fetch_l1_batch(r, symbols)
    n_written = 0
    if conn is not None and rows:
        n_written = write_rows(conn, rows)
    elapsed = time.monotonic() - t0
    print(f"[{_ts()}] 第{round_num}轮  读取{len(rows)}/{len(symbols)}只  "
          f"写入{n_written}行  耗时{elapsed:.2f}s")

def main():
    print("=" * 60)
    print("  PPro8 L1 报价历史快照写入程序 (Redis 消费版)")
    print(f"  Redis: {args.redis_host}:{args.redis_port}/{args.redis_db}  前缀={PFX}")
    print(f"  DB:    {DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['dbname']}")
    print(f"  表:    {args.table}")
    print(f"  间隔:  {args.interval}s  (每轮无条件全量INSERT，纯历史快照)")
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
    else:
        print(f"[{_ts()}] 警告: DB 连接失败，本轮数据将无法写入")

    round_num = 0
    if args.once:
        round_num += 1
        run_once(r, conn, symbols, round_num)
        return

    print(f"[{_ts()}] 运行中，按 Ctrl+C 停止...\n")
    while not _stop:
        round_num += 1
        conn = get_db_conn()  # 自动重连
        run_once(r, conn, symbols, round_num)
        for _ in range(int(args.interval * 10)):
            if _stop:
                break
            time.sleep(0.1)

    print(f"\n[{_ts()}] 已停止，共运行 {round_num} 轮")

if __name__ == '__main__':
    main()
