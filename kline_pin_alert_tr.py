import os, sys, time, signal, logging, argparse, threading
from datetime import datetime, date

try:
    import psycopg2, psycopg2.extras
except ImportError:
    print("错误: pip install psycopg2-binary")
    sys.exit(1)

p = argparse.ArgumentParser(description='一分钟 K 线长影线形态检测')
p.add_argument('--file', type=str, required=True, help='白名单')
p.add_argument('--interval', type=float, default=5.0, help='轮询间隔')
p.add_argument('--lookback', type=int, default=180, help='回看秒数(获取基准波动)')
p.add_argument('--min-baseline', type=int, default=1, help='最少需要几根历史K线')
p.add_argument('--min-range', type=float, default=0, help='当前K线最小绝对振幅限制')
p.add_argument('--range-mult', type=float, default=2.0, help='当前振幅是历史平均振幅的多少倍')
p.add_argument('--shadow-ratio', type=float, default=0.7, help='单侧影线占整个振幅的比例阈值')
p.add_argument('--truncate-on-start', action='store_true', help='启动时清空表')
p.add_argument('--market-open-hour', type=int, default=14, help='开盘小时')
args = p.parse_args()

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
logger = logging.getLogger('kline_pin_alert')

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

CREATE_SQL = """
CREATE SCHEMA IF NOT EXISTS market_data;
CREATE TABLE IF NOT EXISTS market_data.kline_pin_alert_tr (
    symbol TEXT NOT NULL,
    trade_date DATE NOT NULL,
    bar_time TIMESTAMPTZ NOT NULL,
    pin_type TEXT NOT NULL,
    open NUMERIC, high NUMERIC, low NUMERIC, close NUMERIC, volume BIGINT,
    range NUMERIC, body NUMERIC, upper_shadow NUMERIC, lower_shadow NUMERIC,
    body_ratio NUMERIC, upper_ratio NUMERIC, lower_ratio NUMERIC,
    range_mult NUMERIC, avg_prev_range NUMERIC,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (symbol, trade_date, bar_time)
);
"""

def ensure_table_exists(conn):
    with conn.cursor() as c:
        c.execute(CREATE_SQL)
    conn.commit()
    logger.info("目标表就绪: market_data.kline_pin_alert_tr")

def clear_table(conn):
    with conn.cursor() as c:
        c.execute("TRUNCATE TABLE market_data.kline_pin_alert_tr")
    conn.commit()
    logger.info("表已清空 (truncate-on-start)")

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
        
    logger.info("Step 1 骨架搭建完成。")

if __name__ == '__main__':
    main()
