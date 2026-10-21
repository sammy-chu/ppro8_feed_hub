"""
kline_pin_alert_tr.py — TR 一分钟 K 线长影线形态检测 (锤子线 / 射击之星 / 长针)
================================================================================
纯读 market_data.minute_bars (TR 的 1m K 线也落在这张共享表, 由
minute_bars_recorder.py --file TR.txt 产生), 按符号取最近 lookback+1 根,
判定"最新一根"相对前 N 根是否构成长影线针形:
    条件1 整根很长 : range(高-低) >= 前 N 根 range 均值 × range_mult
    条件2 单边影线 : 上影/range >= shadow_ratio  或  下影/range >= shadow_ratio
    条件3 实体靠端 : 单边影线 >= 70% 时实体必然贴近另一端 (body/range <= 1-ratio), 显式记录
命中即幂等 UPSERT(ON CONFLICT DO NOTHING) 到独立表 market_data.kline_pin_alert_tr。
不改任何现有采集/告警; 不写 Redis。
依赖: pip install psycopg2-binary
"""
import os, sys, time, signal, logging, argparse, threading
from collections import defaultdict
from datetime import datetime, date
try:
    import psycopg2, psycopg2.extras
except ImportError:
    print("错误: pip install psycopg2-binary"); sys.exit(1)

p = argparse.ArgumentParser(description='TR 一分钟 K 线长影线形态检测(锤子/射击之星)')
p.add_argument('--file',         type=str,   required=True, help='TR 白名单 txt')
p.add_argument('--interval',     type=float, default=15.0,  help='评估间隔秒(1m bar 收盘后再检, 10~30s 合适)')
p.add_argument('--lookback',     type=int,   default=20,    help='参照的历史 K 线根数(算基准振幅)')
p.add_argument('--min-baseline', type=int,   default=5,     help='基准至少需要多少根有效历史 K 线')
p.add_argument('--range-mult',   type=float, default=2.0,   help='条件1: 当前 range >= 前 N 根均值 × 该倍数')
p.add_argument('--shadow-ratio', type=float, default=0.70,  help='条件2: 上影或下影 / range >= 该比例')
p.add_argument('--min-range',    type=float, default=0.0,   help='当前 range 绝对下限(过滤微幅噪声, 0=不启用)')
p.add_argument('--table',        type=str,   default='market_data.kline_pin_alert_tr')
p.add_argument('--src-table',    type=str,   default='market_data.minute_bars')
p.add_argument('--market-open-hour', type=int, default=14, help='TR 本地开盘小时, 早于此不评估')
p.add_argument('--truncate-on-start', action='store_true', help='启动时清空目标表(默认关闭; 幂等插入可安全重启)')
args = p.parse_args()

DB_CONFIG = {'host': os.getenv('DB_HOST','localhost'), 'port': int(os.getenv('DB_PORT','5432')),
             'dbname': os.getenv('DB_NAME','ppro8_market_data'),
             'user': os.getenv('DB_USER','postgres'), 'password': os.getenv('DB_PASSWORD','postgres'),
             'connect_timeout': 10}

logging.basicConfig(level=logging.INFO, stream=sys.stdout,
    format='%(asctime)s [%(threadName)s] [%(levelname)s] %(message)s', datefmt='%Y-%m-%d %H:%M:%S')
logger = logging.getLogger('kline_pin_tr')
_stop = threading.Event()
def _sig(s,_f): logger.info("信号 %s, 退出", signal.Signals(s).name); _stop.set()
signal.signal(signal.SIGINT, _sig); signal.signal(signal.SIGTERM, _sig)

def load_symbols():
    if not os.path.exists(args.file):
        logger.error("白名单不存在: %s", args.file); sys.exit(1)
    for enc in ('utf-8-sig','utf-8','gbk'):
        try:
            with open(args.file, encoding=enc) as f:
                syms=[l.strip().split(',')[0].strip().upper() for l in f
                      if l.strip() and not l.startswith('#')]
            logger.info("白名单: %s  %d 只", args.file, len(syms)); return syms
        except UnicodeDecodeError: continue
    logger.error("编码识别失败"); sys.exit(1)

_conn=None; _db_lock=threading.Lock()
def get_db_conn():
    global _conn
    with _db_lock:
        if _conn is not None:
            try:
                with _conn.cursor() as c: c.execute('SELECT 1')
                return _conn
            except Exception:
                try: _conn.close()
                except Exception: pass
                _conn=None
        try:
            _conn=psycopg2.connect(**DB_CONFIG); _conn.autocommit=False
            logger.info("DB 连接成功"); return _conn
        except Exception as e:
            logger.error("DB 连接失败: %s", e); return None

def ensure_table_exists(conn):
    _tbl_short = args.table.split('.')[-1]
    with conn.cursor() as c:
        c.execute(f"""
            CREATE SCHEMA IF NOT EXISTS market_data;
            CREATE TABLE IF NOT EXISTS {args.table} (
                symbol         TEXT        NOT NULL,
                trade_date     DATE        NOT NULL,
                bar_time       TIMESTAMP   NOT NULL,
                pin_type       TEXT        NOT NULL,   -- 'hammer'(长下影) / 'shooting_star'(长上影)
                open           NUMERIC,
                high           NUMERIC,
                low            NUMERIC,
                close          NUMERIC,
                volume         BIGINT,
                bar_range      NUMERIC,     -- 高-低
                body           NUMERIC,     -- |收-开|
                upper_shadow   NUMERIC,
                lower_shadow   NUMERIC,
                body_ratio     NUMERIC,     -- body/range
                upper_ratio    NUMERIC,     -- 上影/range
                lower_ratio    NUMERIC,     -- 下影/range
                range_mult     NUMERIC,     -- range/前N根均值
                avg_prev_range NUMERIC,
                detected_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (symbol, trade_date, bar_time)
            );
            CREATE INDEX IF NOT EXISTS idx_{_tbl_short}_date
                ON {args.table} (trade_date);
            CREATE INDEX IF NOT EXISTS idx_{_tbl_short}_sym_time
                ON {args.table} (symbol, bar_time DESC);
        """)
    conn.commit()
    logger.info("目标表就绪: %s", args.table)

def clear_table(conn):
    try:
        with conn.cursor() as c: c.execute(f"TRUNCATE TABLE {args.table}")
        conn.commit()
    except Exception as e:
        conn.rollback(); logger.warning("TRUNCATE 失败(%s), 回退 DELETE", e)
        try:
            with conn.cursor() as c: c.execute(f"DELETE FROM {args.table}")
            conn.commit()
        except Exception as e2:
            logger.error("DELETE 全表失败: %s", e2); conn.rollback(); return
    with _alerted_lock: _alerted.clear()
    logger.info("启动已清空目标表: %s", args.table)

def market_open() -> bool:
    return datetime.now().hour >= args.market_open_hour

_alerted = set()            # (symbol, bar_time) 已告警, 避免重复日志(DB 用 ON CONFLICT 兜底)
_alerted_lock = threading.Lock()
_stats = defaultdict(int)

def _heartbeat():
    while not _stop.is_set():
        _stop.wait(30)
        if _stop.is_set(): break
        with _alerted_lock: n = len(_alerted)
        logger.info("心跳: 今日命中=%d  cumulative=%s", n, dict(_stats))

INSERT_SQL = f"""
INSERT INTO {args.table} (
    symbol, trade_date, bar_time, pin_type,
    open, high, low, close, volume,
    bar_range, body, upper_shadow, lower_shadow,
    body_ratio, upper_ratio, lower_ratio, range_mult, avg_prev_range
) VALUES %s
ON CONFLICT (symbol, trade_date, bar_time) DO NOTHING
"""

FETCH_SQL_TMPL = """
SELECT b.symbol, b.trade_date, b.bar_time, b.open, b.high, b.low, b.close, b.volume, b.synthetic
FROM unnest(%s::text[]) AS s(sym)
CROSS JOIN LATERAL (
    SELECT mb.symbol, mb.trade_date, mb.bar_time, mb.open, mb.high, mb.low, mb.close, mb.volume, mb.synthetic
    FROM {src} mb
    WHERE mb.symbol = s.sym AND mb.trade_date = %s
    ORDER BY mb.bar_time DESC
    LIMIT %s
) b
ORDER BY b.symbol, b.bar_time ASC
"""

def _fetch_bars(symbols, today):
    conn = get_db_conn()
    if conn is None: return {}
    sql = FETCH_SQL_TMPL.format(src=args.src_table)
    try:
        with conn.cursor() as cur:
            cur.execute(sql, (symbols, today, args.lookback + 1))
            rows = cur.fetchall()
        conn.commit()
    except Exception as e:
        logger.error("拉 K 线失败: %s", e); conn.rollback(); return {}
    books = defaultdict(list)
    for sym, td, bt, o, h, l, c, v, syn in rows:
        try:
            books[sym].append({'trade_date': td, 'bar_time': bt,
                               'open': float(o), 'high': float(h), 'low': float(l),
                               'close': float(c), 'volume': int(v or 0),
                               'synthetic': bool(syn)})
        except (TypeError, ValueError):
            continue
    return books

def _detect_one(sym, bars):
    if len(bars) < 2:
        return None
    cur = bars[-1]
    if cur['synthetic']:                       # 平盘补齐的空 bar 不判定
        return None
    o, h, l, c = cur['open'], cur['high'], cur['low'], cur['close']
    rng = h - l
    if rng <= 0:
        return None
    if args.min_range > 0 and rng < args.min_range:
        return None
    # 基准: 前 N 根真实 K 线的 range 均值
    prev_ranges = [(b['high'] - b['low']) for b in bars[:-1]
                   if (not b['synthetic']) and (b['high'] - b['low']) > 0]
    if len(prev_ranges) < args.min_baseline:
        return None
    avg_range = sum(prev_ranges) / len(prev_ranges)
    if avg_range <= 0:
        return None
    range_mult = rng / avg_range
    if range_mult < args.range_mult:           # 条件1: 整根很长
        return None
    body  = abs(c - o)
    upper = h - max(o, c)
    lower = min(o, c) - l
    upper_ratio = upper / rng
    lower_ratio = lower / rng
    body_ratio  = body / rng
    if lower_ratio >= args.shadow_ratio:       # 长下影 → 锤子(实体靠近上端)
        pin = 'hammer'
    elif upper_ratio >= args.shadow_ratio:     # 长上影 → 射击之星(实体靠近下端)
        pin = 'shooting_star'
    else:
        return None                            # 条件2 不满足
    # 条件3 实体靠端: 单边影线 >= shadow_ratio 已隐含 body_ratio <= 1-shadow_ratio, 显式记录
    return {'symbol': sym, 'trade_date': cur['trade_date'], 'bar_time': cur['bar_time'],
            'pin_type': pin, 'open': o, 'high': h, 'low': l, 'close': c, 'volume': cur['volume'],
            'range': round(rng, 6), 'body': round(body, 6),
            'upper_shadow': round(upper, 6), 'lower_shadow': round(lower, 6),
            'body_ratio': round(body_ratio, 4), 'upper_ratio': round(upper_ratio, 4),
            'lower_ratio': round(lower_ratio, 4), 'range_mult': round(range_mult, 3),
            'avg_prev_range': round(avg_range, 6)}

def _insert(hits):
    if not hits: return
    rows = [(h['symbol'], h['trade_date'], h['bar_time'], h['pin_type'],
             h['open'], h['high'], h['low'], h['close'], h['volume'],
             h['range'], h['body'], h['upper_shadow'], h['lower_shadow'],
             h['body_ratio'], h['upper_ratio'], h['lower_ratio'],
             h['range_mult'], h['avg_prev_range']) for h in hits]
    conn = get_db_conn()
    if conn is None: return
    try:
        with conn.cursor() as c:
            psycopg2.extras.execute_values(c, INSERT_SQL, rows, page_size=500)
        conn.commit()
        _stats['insert'] += len(rows)
        with _alerted_lock:
            for h in hits:
                k = (h['symbol'], h['bar_time'])
                if k not in _alerted:
                    _alerted.add(k); _stats['new'] += 1
                    logger.warning("PIN %s %s %s rng=%s x%.2f 上影%.0f%% 下影%.0f%% 实体%.0f%%",
                                   h['symbol'], h['pin_type'], h['bar_time'].strftime('%H:%M'),
                                   h['range'], h['range_mult'],
                                   h['upper_ratio']*100, h['lower_ratio']*100, h['body_ratio']*100)
    except Exception as e:
        logger.error("落库失败: %s", e); conn.rollback()

def scan_once(symbols):
    today = date.today()
    hits = []
    for i in range(0, len(symbols), 300):
        chunk = symbols[i:i+300]
        for sym, bars in _fetch_bars(chunk, today).items():
            h = _detect_one(sym, bars)
            if h: hits.append(h)
    _insert(hits)

def main():
    symbols = load_symbols()
    conn = get_db_conn()
    if conn is None: sys.exit(1)
    try:
        ensure_table_exists(conn)
    except Exception as e:
        logger.error("目标表建表失败 %s: %s", args.table, e); sys.exit(1)
    if args.truncate_on_start:
        clear_table(conn)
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
