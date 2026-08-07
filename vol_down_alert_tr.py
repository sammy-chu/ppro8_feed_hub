import os, sys, time, signal, logging, argparse, threading
from datetime import datetime, date

try:
    import psycopg2, psycopg2.extras
except ImportError:
    print("错误: pip install psycopg2-binary")
    sys.exit(1)

p = argparse.ArgumentParser(description='一分钟放量下跌大振幅检测')
p.add_argument('--file', type=str, required=True, help='白名单')
p.add_argument('--interval', type=float, default=5.0, help='轮询间隔')
p.add_argument('--min-vol', type=int, default=50000, help='最小成交量')
p.add_argument('--amp-ratio', type=float, default=0.03, help='振幅比例')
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

CREATE_SQL = """
CREATE SCHEMA IF NOT EXISTS market_data;
CREATE TABLE IF NOT EXISTS market_data.vol_down_alert_tr (
    symbol TEXT NOT NULL,
    trade_date DATE NOT NULL,
    bar_time TIMESTAMPTZ NOT NULL,
    open NUMERIC, high NUMERIC, low NUMERIC, close NUMERIC,
    volume BIGINT, range NUMERIC, amp_pct NUMERIC, chg_pct NUMERIC,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (symbol, trade_date, bar_time)
);
"""

def ensure_table_exists(conn):
    with conn.cursor() as c:
        c.execute(CREATE_SQL)
    conn.commit()
    logger.info("目标表就绪: market_data.vol_down_alert_tr")

def clear_table(conn):
    with conn.cursor() as c:
        c.execute("TRUNCATE TABLE market_data.vol_down_alert_tr")
    conn.commit()
    logger.info("表已清空 (truncate-on-start)")

def _detect(rows):
    hits = []
    for sym, td, bt, o, h, l, c, v, syn in rows:
        if syn:                                  
            continue
        try:
            o, h, l, c, v = float(o), float(h), float(l), float(c), int(v or 0)
        except (TypeError, ValueError):
            continue
        if o <= 0:
            continue
            
        if v <= args.min_vol:                    # 条件1 放量
            continue
        if c >= o:                               # 条件2 向下(阴线)
            continue
        amp = (h - l) / o
        if amp < args.amp_ratio:                 # 条件3 大振幅
            continue
            
        hits.append({
            'symbol': sym, 'trade_date': td, 'bar_time': bt,
            'open': o, 'high': h, 'low': l, 'close': c, 'volume': v,
            'range': round(h - l, 6),
            'amp_pct': round(amp * 100, 3),
            'chg_pct': round((c - o) / o * 100, 3)
        })
    return hits

from collections import defaultdict
import psycopg2.extras

FETCH_SQL_TMPL = """
SELECT DISTINCT ON (symbol)
    symbol, trade_date, bar_time, open, high, low, close, volume, synthetic
FROM market_data.minute_bars
WHERE symbol = ANY(%s)
  AND trade_date = %s
ORDER BY symbol, bar_time DESC
"""

INSERT_SQL = """
INSERT INTO market_data.vol_down_alert_tr (
    symbol, trade_date, bar_time, open, high, low, close,
    volume, range, amp_pct, chg_pct
) VALUES %s
ON CONFLICT (symbol, trade_date, bar_time) DO NOTHING
"""

_alerted = set()
_alerted_lock = threading.Lock()
_stats = defaultdict(int)

def _fetch_latest(symbols, today):
    conn = get_db_conn()
    if conn is None: return []
    try:
        with conn.cursor() as cur:
            cur.execute(FETCH_SQL_TMPL, (symbols, today))
            rows = cur.fetchall()
        conn.commit()
        return rows
    except Exception as e:
        logger.error("拉取 K 线失败: %s", e)
        conn.rollback()
        return []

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
        (h['symbol'], h['trade_date'], h['bar_time'],
         h['open'], h['high'], h['low'], h['close'],
         h['volume'], h['range'], h['amp_pct'], h['chg_pct'])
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
            logger.warning("HIT %s | date=%s time=%s | vol=%s 振幅%.2f%% 跌幅%.2f%% | O=%.2f H=%.2f L=%.2f C=%.2f",
                           h['symbol'], h['trade_date'], h['bar_time'],
                           h['volume'], h['amp_pct'], h['chg_pct'],
                           h['open'], h['high'], h['low'], h['close'])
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
    today = date.today()
    hits = []
    for i in range(0, len(symbols), 500):
        chunk = symbols[i:i+500]
        hits.extend(_detect(_fetch_latest(chunk, today)))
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
    threading.Thread(target=_heartbeat, daemon=True, name='HB').start()
    
    logger.info("启动: min_vol=%d amp_ratio=%.3f  %.1fs 一轮",
                args.min_vol, args.amp_ratio, args.interval)
                
    while not _stop.is_set():
        t0 = time.monotonic()
        if market_open():
            try: scan_once(symbols)
            except Exception as e: logger.error("scan_once 异常: %s", e)
        _stop.wait(max(0.0, args.interval - (time.monotonic() - t0)))
        
    logger.info("已停止。")

if __name__ == '__main__':
    main()
