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

def _detect_one(sym, bars):
    if len(bars) < 2: return None
    cur = bars[-1]
    if cur.get('synthetic', False): return None
    
    o, h, l, c = cur['open'], cur['high'], cur['low'], cur['close']
    rng = h - l
    if rng <= 0 or (args.min_range > 0 and rng < args.min_range): return None
    
    prev_ranges = [(b['high'] - b['low']) for b in bars[:-1]
                   if (not b.get('synthetic', False)) and (b['high'] - b['low']) > 0]
    
    if len(prev_ranges) < args.min_baseline: return None
    
    avg_range = sum(prev_ranges) / len(prev_ranges)
    if avg_range <= 0: return None
    
    range_mult = rng / avg_range
    if range_mult < args.range_mult: return None
    
    body  = abs(c - o)
    upper = h - max(o, c)
    lower = min(o, c) - l
    upper_ratio = upper / rng
    lower_ratio = lower / rng
    body_ratio  = body / rng
    
    if lower_ratio >= args.shadow_ratio:
        pin = 'hammer'
    elif upper_ratio >= args.shadow_ratio:
        pin = 'shooting_star'
    else:
        return None
        
    return {
        'symbol': sym, 'trade_date': cur['trade_date'], 'bar_time': cur['bar_time'],
        'pin_type': pin, 'open': o, 'high': h, 'low': l, 'close': c, 'volume': cur.get('volume', 0),
        'range': round(rng, 6), 'body': round(body, 6),
        'upper_shadow': round(upper, 6), 'lower_shadow': round(lower, 6),
        'body_ratio': round(body_ratio, 4), 'upper_ratio': round(upper_ratio, 4),
        'lower_ratio': round(lower_ratio, 4), 'range_mult': round(range_mult, 3),
        'avg_prev_range': round(avg_range, 6)
    }

from collections import defaultdict
import psycopg2.extras

FETCH_SQL_TMPL = """
SELECT symbol, trade_date, bar_time, open, high, low, close, volume, synthetic
FROM market_data.minute_bars
WHERE symbol = ANY(%s)
  AND trade_date = %s
  AND bar_time >= NOW() - interval '%s seconds'
ORDER BY symbol, bar_time ASC
"""

INSERT_SQL = """
INSERT INTO market_data.kline_pin_alert_tr (
    symbol, trade_date, bar_time, pin_type, open, high, low, close, volume,
    range, body, upper_shadow, lower_shadow, body_ratio, upper_ratio, lower_ratio,
    range_mult, avg_prev_range
) VALUES %s
ON CONFLICT (symbol, trade_date, bar_time) DO NOTHING
"""

_alerted = set()
_alerted_lock = threading.Lock()
_stats = defaultdict(int)

def _fetch_bars(symbols, today):
    conn = get_db_conn()
    if conn is None: return {}
    try:
        with conn.cursor() as cur:
            cur.execute(FETCH_SQL_TMPL, (symbols, today, args.lookback + 60))
            rows = cur.fetchall()
        conn.commit()
        
        bars_by_sym = defaultdict(list)
        for sym, td, bt, o, h, l, c, v, syn in rows:
            try:
                bars_by_sym[sym].append({
                    'trade_date': td, 'bar_time': bt,
                    'open': float(o), 'high': float(h), 'low': float(l), 'close': float(c),
                    'volume': int(v or 0), 'synthetic': syn
                })
            except (TypeError, ValueError):
                continue
        return bars_by_sym
    except Exception as e:
        logger.error("拉取 K 线失败: %s", e)
        conn.rollback()
        return {}

def _insert(hits):
    if not hits: return
    
    new_hits = []
    with _alerted_lock:
        for h in hits:
            key = (h['symbol'], h['trade_date'], h['bar_time'])
            if key not in _alerted:
                _alerted.add(key)
                new_hits.append(h)
                
    if not new_hits: return
    
    values = [
        (h['symbol'], h['trade_date'], h['bar_time'], h['pin_type'],
         h['open'], h['high'], h['low'], h['close'], h['volume'],
         h['range'], h['body'], h['upper_shadow'], h['lower_shadow'],
         h['body_ratio'], h['upper_ratio'], h['lower_ratio'],
         h['range_mult'], h['avg_prev_range'])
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
            logger.warning("HIT %s | date=%s time=%s | type=%s vol=%s 振幅倍数%.1fx | 影线比例%.2f",
                           h['symbol'], h['trade_date'], h['bar_time'], h['pin_type'],
                           h['volume'], h['range_mult'],
                           h['lower_ratio'] if h['pin_type'] == 'hammer' else h['upper_ratio'])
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
        bars_dict = _fetch_bars(chunk, today)
        for sym, bars in bars_dict.items():
            hit = _detect_one(sym, bars)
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
    threading.Thread(target=_heartbeat, daemon=True, name='HB').start()
    
    logger.info("启动: lookback=%d range_mult=%.1f shadow_ratio=%.2f  %.1fs 一轮",
                args.lookback, args.range_mult, args.shadow_ratio, args.interval)
                
    while not _stop.is_set():
        t0 = time.monotonic()
        if market_open():
            try: scan_once(symbols)
            except Exception as e: logger.error("scan_once 异常: %s", e)
        _stop.wait(max(0.0, args.interval - (time.monotonic() - t0)))
        
    logger.info("已停止。")

if __name__ == '__main__':
    main()
