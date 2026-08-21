import os, sys, time, signal, logging, argparse, threading
from datetime import datetime, date

try:
    import psycopg2, psycopg2.extras
except ImportError:
    print("错误: pip install psycopg2-binary")
    sys.exit(1)

try:
    import redis
except ImportError:
    print("错误: pip install redis")
    sys.exit(1)

p = argparse.ArgumentParser(description='一分钟K线回撤指标落库(成交量>阈值 且 回撤>1/3)')
p.add_argument('--file', type=str, required=True, help='白名单')
p.add_argument('--interval', type=float, default=5.0, help='轮询间隔')
p.add_argument('--min-vol', type=int, default=100, help='最小成交量(命中需大于该值)')
p.add_argument('--retrace-ratio', type=float, default=0.333, help='回撤比阈值(相对振幅, 默认1/3)')
p.add_argument('--truncate-on-start', action='store_true', help='启动时清空表')
p.add_argument('--market-open-hour', type=int, default=14, help='开盘小时')
# Redis (分钟K线由 ppro8:tos:{symbol} 逐笔成交实时合成, 与 tos_trades_writer 同源)
p.add_argument('--redis-host', type=str, default=os.getenv('REDIS_HOST', '127.0.0.1'))
p.add_argument('--redis-port', type=int, default=int(os.getenv('REDIS_PORT', '6379')))
p.add_argument('--redis-db', type=int, default=0)
p.add_argument('--redis-password', type=str, default=os.getenv('REDIS_PASSWORD', None))
p.add_argument('--key-prefix', type=str, default='ppro8', help='Redis key 前缀')
p.add_argument('--bar-secs', type=int, default=60, help='K线秒数(默认60=1分钟)')
p.add_argument('--grace-secs', type=float, default=3.0, help='迟到成交容忍窗口秒(过后才关账)')
p.add_argument('--backfill-secs', type=int, default=1800, help='启动时回溯多少秒的逐笔以建立历史')
p.add_argument('--stale-secs', type=float, default=120.0, help='最新bar超过该秒数视为过期不告警')
args = p.parse_args()

PFX = args.key_prefix

DB_CONFIG = {
    'host': os.getenv('DB_HOST', 'localhost'),
    'port': int(os.getenv('DB_PORT', '5432')),
    'dbname': os.getenv('DB_NAME', 'ppro8_market_data'),
    'user': os.getenv('DB_USER', 'postgres'),
    'password': os.getenv('DB_PASSWORD', 'postgres'),
    'connect_timeout': 10
}

logging.basicConfig(level=logging.INFO, stream=sys.stdout,
                    format='%(asctime)s [%(threadName)s] [%(levelname)s] %(message)s')
logger = logging.getLogger('vol_down_alert')

_stop = threading.Event()
def _sig(s, _f):
    logger.info("收到退出信号")
    _stop.set()
signal.signal(signal.SIGINT, _sig)
signal.signal(signal.SIGTERM, _sig)

_conn = None
_db_lock = threading.Lock()

def get_db_conn():
    global _conn
    with _db_lock:
        if _conn is not None:
            try:
                if not _conn.closed:
                    with _conn.cursor() as c: c.execute('SELECT 1')
                    return _conn
            except Exception:
                try: _conn.close()
                except Exception: pass
                _conn = None
        try:
            _conn = psycopg2.connect(**DB_CONFIG)
            _conn.autocommit = False
            logger.info("DB 连接成功: %s/%s", DB_CONFIG['host'], DB_CONFIG['dbname'])
            return _conn
        except Exception as e:
            logger.error("DB 连接失败: %s", e)
            return None

# ── Redis: 分钟K线由 ppro8:tos 逐笔实时合成 ───────────────────────
from tos_bar_feed import TosBarFeed

_redis_client = None
def get_redis():
    global _redis_client
    if _redis_client is None:
        _redis_client = redis.Redis(
            host=args.redis_host, port=args.redis_port, db=args.redis_db,
            password=args.redis_password, decode_responses=True,
            socket_keepalive=True,
        )
    return _redis_client

_feed = None   # TosBarFeed 实例, 在 main 中初始化

CREATE_SQL = """
CREATE SCHEMA IF NOT EXISTS market_data;
CREATE TABLE IF NOT EXISTS market_data.vol_down_alert_tr (
    symbol TEXT NOT NULL,
    trade_date DATE NOT NULL,
    bar_time TIMESTAMPTZ NOT NULL,
    direction TEXT,
    open NUMERIC, high NUMERIC, low NUMERIC, close NUMERIC,
    volume BIGINT, bar_range NUMERIC, amp_pct NUMERIC, retrace_pct NUMERIC, chg_pct NUMERIC,
    detected_at TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (symbol, trade_date, bar_time)
);
"""

# 兼容旧表: 旧列名 range/created_at 重命名为 bar_range/detected_at (幂等)
MIGRATE_SQL = """
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM information_schema.columns
             WHERE table_schema='market_data' AND table_name='vol_down_alert_tr'
               AND column_name='range') THEN
    ALTER TABLE market_data.vol_down_alert_tr RENAME COLUMN "range" TO bar_range;
  END IF;
  IF EXISTS (SELECT 1 FROM information_schema.columns
             WHERE table_schema='market_data' AND table_name='vol_down_alert_tr'
               AND column_name='created_at') THEN
    ALTER TABLE market_data.vol_down_alert_tr RENAME COLUMN created_at TO detected_at;
  END IF;
END $$;
"""

# 新增列(幂等): 方向与回撤比
ALTER_SQL = """
ALTER TABLE market_data.vol_down_alert_tr ADD COLUMN IF NOT EXISTS direction TEXT;
ALTER TABLE market_data.vol_down_alert_tr ADD COLUMN IF NOT EXISTS retrace_pct NUMERIC;
"""

def ensure_table_exists(conn):
    with conn.cursor() as c:
        c.execute(CREATE_SQL)
        c.execute(MIGRATE_SQL)
        c.execute(ALTER_SQL)
    conn.commit()
    logger.info("目标表就绪: market_data.vol_down_alert_tr")

def clear_table(conn):
    with conn.cursor() as c:
        c.execute("TRUNCATE TABLE market_data.vol_down_alert_tr")
    conn.commit()
    logger.info("表已清空 (truncate-on-start)")

def _compute(bar):
    """对一根已关账bar判定: 成交量>阈值 且 回撤>阈值, 命中返回方向与回撤指标。"""
    if bar is None or bar.get('synthetic'):
        return None
    o, h, l, c, v = bar['open'], bar['high'], bar['low'], bar['close'], bar['volume']
    if o is None or o <= 0 or h is None or l is None or c is None:
        return None
    if v <= args.min_vol:                    # 条件1 成交量 > 阈值(默认100)
        return None
    rng = h - l
    if rng <= 0:
        return None
    if c > o:
        direction = 'up'
        retrace = (h - c) / rng              # 上影回撤
    elif c < o:
        direction = 'down'
        retrace = (c - l) / rng              # 下影回撤
    else:
        return None                          # 平盘无方向
    if retrace <= args.retrace_ratio:        # 条件2 回撤 > 1/3(默认0.333)
        return None
    return {
        'symbol': bar['symbol'], 'trade_date': bar['trade_date'], 'bar_time': bar['bar_time'],
        'direction': direction,
        'open': o, 'high': h, 'low': l, 'close': c, 'volume': v,
        'range': round(rng, 6),
        'retrace_pct': round(retrace * 100, 3),
        'chg_pct': round((c - o) / o * 100, 3)
    }

from collections import defaultdict
import psycopg2.extras

INSERT_SQL = """
INSERT INTO market_data.vol_down_alert_tr (
    symbol, trade_date, bar_time, direction, open, high, low, close,
    volume, bar_range, retrace_pct, chg_pct
) VALUES %s
ON CONFLICT (symbol, trade_date, bar_time) DO NOTHING
"""

_alerted = set()
_alerted_lock = threading.Lock()
_stats = defaultdict(int)

def _insert(hits):
    if not hits:
        return
    
    new_hits = []
    with _alerted_lock:
        for h in hits:
            key = (h['symbol'], h['trade_date'], h['bar_time'])
            if key not in _alerted:
                _alerted.add(key)
                new_hits.append(h)
    
    if not new_hits:
        return

    values = [
        (h['symbol'], h['trade_date'], h['bar_time'], h['direction'],
         h['open'], h['high'], h['low'], h['close'], h['volume'],
         h['range'], h['retrace_pct'], h['chg_pct'])
        for h in new_hits
    ]
    
    conn = get_db_conn()
    if conn is None: return
    try:
        with conn.cursor() as cur:
            psycopg2.extras.execute_values(cur, INSERT_SQL, values, page_size=100)
        conn.commit()
        
        for h in new_hits:
            _stats['alerts'] += 1
            logger.warning("HIT %s | date=%s time=%s | %s | vol=%s 回撤%.2f%% 跌幅%.2f%%",
                           h['symbol'], h['trade_date'], h['bar_time'], h['direction'],
                           h['volume'], h['retrace_pct'], h['chg_pct'])
    except Exception as e:
        logger.error("写入告警失败: %s", e)
        conn.rollback()
        with _alerted_lock:
            for h in new_hits:
                key = (h['symbol'], h['trade_date'], h['bar_time'])
                _alerted.discard(key)

def load_symbols():
    if not os.path.exists(args.file):
        logger.error("白名单文件不存在: %s", args.file)
        sys.exit(1)
    for enc in ('utf-8-sig', 'utf-8', 'gbk'):
        try:
            with open(args.file, 'r', encoding=enc) as f:
                syms = [
                    line.strip().split(',')[0].strip().upper()
                    for line in f
                    if line.strip() and not line.startswith('#')
                ]
            logger.info("白名单: %s  %d 只", args.file, len(syms))
            return syms
        except UnicodeDecodeError:
            continue
    logger.error("无法识别白名单文件编码: %s", args.file)
    sys.exit(1)

def market_open() -> bool:
    return datetime.now().hour >= args.market_open_hour

def _heartbeat():
    while not _stop.is_set():
        _stop.wait(30)
        if not _stop.is_set():
            logger.info("心跳: 触发累计 %s", dict(_stats))

def scan_once(symbols):
    _feed.poll()
    hits = []
    for sym in symbols:
        for bar in _feed.get_closed_bars(sym):
            hit = _compute(bar)
            if hit:
                hits.append(hit)
    _insert(hits)

def main():
    conn = get_db_conn()
    if conn is None: sys.exit(1)
    try:
        ensure_table_exists(conn)
    except Exception as e:
        logger.error("建表失败: %s", e)
        sys.exit(1)
    
    if args.truncate_on_start:
        clear_table(conn)
        
    symbols = load_symbols()

    # 验证 Redis 连接
    try:
        get_redis().ping()
        logger.info("Redis 连接成功: %s:%d/%d  前缀=%s",
                    args.redis_host, args.redis_port, args.redis_db, PFX)
    except Exception as e:
        logger.error("Redis 连接失败: %s", e)
        sys.exit(1)

    # 检查 hub 心跳
    try:
        hb = get_redis().get(f"{PFX}:hub:heartbeat")
        if hb is not None and (time.time() - float(hb)) < 30:
            logger.info("检测到 ppro8_feed_hub 心跳正常")
        else:
            logger.warning("未检测到 ppro8_feed_hub 心跳, 逐笔数据可能为空或已过期")
    except Exception:
        pass

    # 初始化 TOS → K线聚合器, 并做一次启动回补
    global _feed
    _feed = TosBarFeed(get_redis(), symbols, key_prefix=PFX,
                       bar_secs=args.bar_secs, grace_secs=args.grace_secs,
                       backfill_secs=args.backfill_secs)
    _feed.poll()
    logger.info("TOS回补完成: 累计成交%d条, 已关账K线%d根, 覆盖%d只",
                _feed.stats['entries'], _feed.stats['bars_closed'], _feed.covered_symbols())

    threading.Thread(target=_heartbeat, daemon=True, name='HB').start()
    
    logger.info("启动: min_vol=%d retrace_ratio=%.3f  %.1fs 一轮 (数据源 ppro8:tos)",
                args.min_vol, args.retrace_ratio, args.interval)
                
    while not _stop.is_set():
        t0 = time.monotonic()
        if market_open():
            try: scan_once(symbols)
            except Exception as e: logger.error("scan_once 异常: %s", e)
        _stop.wait(max(0.0, args.interval - (time.monotonic() - t0)))
        
    logger.info("已停止。")

if __name__ == '__main__':
    main()
