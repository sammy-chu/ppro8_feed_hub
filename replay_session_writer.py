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
import os, sys, json, time, signal, logging, argparse, threading
from datetime import datetime, date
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
p.add_argument('--spool-dir',      type=str,   default='spool')
p.add_argument('--once-flush',     action='store_true', help='只做一次 flush 后退出（手工补写）')
p.add_argument('--flush-date',     type=str,   default=None, help='配合 --once-flush 指定日期')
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
BAR_MS = 60_000
_stop  = threading.Event()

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
);
CREATE INDEX IF NOT EXISTS idx_replay_session_date
    ON {args.table} (trade_date, tos_count DESC);
"""
ALTER_SQL = f"ALTER TABLE {args.table} ALTER COLUMN payload SET STORAGE EXTERNAL;"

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
# 建表
# ============================================================

def ensure_table(conn) -> bool:
    try:
        with conn.cursor() as cur:
            cur.execute(DDL_SQL)
            cur.execute(ALTER_SQL)
        conn.commit()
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

    if args.dry_run:
        logger.info("dry-run 模式，不建表不写库")
    else:
        conn = get_db_conn()
        if not ensure_table(conn):
            logger.error("建表失败，退出")
            sys.exit(1)

    logger.info("replay_session_writer 已就绪，等待退出信号...")
    _stop.wait()
    logger.info("退出完成")


if __name__ == '__main__':
    main()
