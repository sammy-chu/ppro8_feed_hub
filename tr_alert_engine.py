"""
tr_alert_engine.py — TR 五合一预警引擎 (MVP)
纯读现有 TR 采集(Redis ppro8:tos / l2_order_book_tr / ohlc_snapshot_tr)，
实时评估5大预警，落库 market_data.tr_alerts + 写 Redis 实时存活态。
不改任何现有采集。依赖: pip install redis psycopg2-binary
"""
import os, sys, time, json, signal, logging, argparse, threading
from collections import deque, defaultdict
from datetime import datetime, timezone, timedelta
try:
    import redis
except ImportError:
    print("错误: pip install redis"); sys.exit(1)
try:
    import psycopg2, psycopg2.extras
except ImportError:
    print("错误: pip install psycopg2-binary"); sys.exit(1)

p = argparse.ArgumentParser(description='TR 五合一预警引擎')
p.add_argument('--file',             type=str,   required=True, help='TR 白名单 txt')
p.add_argument('--interval',         type=float, default=1.0,  help='快评估间隔秒(逐笔类 2/4)')
p.add_argument('--l2-interval',      type=float, default=2.0,  help='慢评估间隔秒(1/3)')
p.add_argument('--crash-pct',        type=float, default=5.0,   help='预警1 暴跌阈值%')
p.add_argument('--volat-window',     type=float, default=60.0,  help='预警2 波动窗秒')
p.add_argument('--volat-pct',        type=float, default=0.7,   help='预警2 涨跌绝对值阈值%')
p.add_argument('--vol-window',       type=float, default=60.0,  help='预警4 成交量窗秒')
p.add_argument('--vol-burst',        type=int,   default=50000, help='预警4 1分钟量阈值(股)')
p.add_argument('--bid-support-min',  type=int,   default=1000,  help='预警3 买一+买二最低量(股)')
p.add_argument('--surge-window',     type=int,   default=300,   help='预警5 周期秒(5分钟)')
p.add_argument('--surge-ratio',      type=float, default=2.5,   help='预警5 倍数阈值')
p.add_argument('--surge-lookback',   type=int,   default=3,     help='预警5 回看交易日数')
p.add_argument('--pin-secs',         type=float, default=300.0, help='2/4 置顶秒数')
p.add_argument('--pin-permanent-hour', type=int, default=24,    help='预警1 永久置顶到本地几点(24=次日0点)')
p.add_argument('--cooldown-secs',    type=float, default=300.0, help='同一(股,预警)落库冷却秒')
p.add_argument('--market-open-hour', type=int,   default=14,    help='TR 开盘本地小时,早于此不评估')
p.add_argument('--table',            type=str, default='market_data.tr_alerts')
p.add_argument('--ohlc-table',       type=str, default='market_data.ohlc_snapshot_tr')
p.add_argument('--l2-book-table',    type=str, default='market_data.l2_order_book_tr')
p.add_argument('--redis-host',       type=str, default=os.getenv('REDIS_HOST','127.0.0.1'))
p.add_argument('--redis-port',       type=int, default=int(os.getenv('REDIS_PORT','6379')))
p.add_argument('--redis-db',         type=int, default=0)
p.add_argument('--redis-password',   type=str, default=os.getenv('REDIS_PASSWORD', None))
p.add_argument('--key-prefix',       type=str, default='ppro8')
args = p.parse_args()

PFX = args.key_prefix
DB_CONFIG = {'host': os.getenv('DB_HOST','localhost'), 'port': int(os.getenv('DB_PORT','5432')),
             'dbname': os.getenv('DB_NAME','ppro8_market_data'),
             'user': os.getenv('DB_USER','postgres'), 'password': os.getenv('DB_PASSWORD','postgres'),
             'connect_timeout': 10}

logging.basicConfig(level=logging.INFO, stream=sys.stdout,
    format='%(asctime)s [%(threadName)s] [%(levelname)s] %(message)s', datefmt='%Y-%m-%d %H:%M:%S')
logger = logging.getLogger('tr_alert')
_stop = threading.Event()
def _sig(s,_f): logger.info("收到信号 %s，退出...", signal.Signals(s).name); _stop.set()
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

_r=None
def get_redis():
    global _r
    if _r is None:
        _r=redis.Redis(host=args.redis_host, port=args.redis_port, db=args.redis_db,
                       password=args.redis_password, decode_responses=True)
    return _r

_conn=None; _db_lock=threading.Lock()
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
                _conn=None
        try:
            _conn=psycopg2.connect(**DB_CONFIG); _conn.autocommit=False
            with _conn.cursor() as c: c.execute("SET statement_timeout='15s'")
            _conn.commit()
            logger.info("DB 连接成功: %s/%s", DB_CONFIG['host'], DB_CONFIG['dbname']); return _conn
        except Exception as e:
            logger.error("DB 连接失败: %s", e); return None

CREATE_SQL = f"""
CREATE SCHEMA IF NOT EXISTS market_data;
CREATE TABLE IF NOT EXISTS {args.table} (
    id BIGSERIAL PRIMARY KEY, symbol TEXT NOT NULL,
    alert_type SMALLINT NOT NULL, alert_name TEXT NOT NULL,
    trade_date DATE NOT NULL, triggered_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_price NUMERIC, prev_close NUMERIC, change_pct NUMERIC,
    win_change_pct NUMERIC, direction TEXT,
    bid12_vol BIGINT, ask10_vol BIGINT, win_volume BIGINT,
    period_vol BIGINT, base_avg_vol NUMERIC, surge_ratio NUMERIC,
    pin_until TIMESTAMPTZ, pin_permanent BOOLEAN NOT NULL DEFAULT FALSE,
    flash BOOLEAN NOT NULL DEFAULT FALSE, flash_color TEXT, bg_color TEXT,
    thresholds JSONB,
    CONSTRAINT chk_alert_type CHECK (alert_type BETWEEN 1 AND 5)
);
CREATE INDEX IF NOT EXISTS idx_tr_alerts_time   ON {args.table} (triggered_at DESC);
CREATE INDEX IF NOT EXISTS idx_tr_alerts_symday ON {args.table} (trade_date, symbol);

CREATE TABLE IF NOT EXISTS market_data.vol_5m_tr (
    symbol TEXT NOT NULL, trade_date DATE NOT NULL,
    slot_time TIME NOT NULL, period_vol BIGINT NOT NULL, trade_count INT,
    PRIMARY KEY (symbol, trade_date, slot_time)
);
CREATE INDEX IF NOT EXISTS idx_vol5m_slot ON market_data.vol_5m_tr (symbol, slot_time, trade_date DESC);
"""
def ensure_table(conn):
    with conn.cursor() as cur: cur.execute(CREATE_SQL)
    conn.commit(); logger.info("表已就绪: %s", args.table)

_last_fire = {}                 # (sym,type) -> 上次落库 now
_fired_crash = set()            # 当日已触发暴跌的 sym
_fire_lock = threading.Lock()
_stats = defaultdict(int)

INSERT_SQL = f"""
INSERT INTO {args.table}
(symbol,alert_type,alert_name,trade_date,last_price,prev_close,change_pct,
 win_change_pct,direction,bid12_vol,ask10_vol,win_volume,period_vol,base_avg_vol,surge_ratio,
 pin_until,pin_permanent,flash,flash_color,bg_color,thresholds)
VALUES (%(symbol)s,%(alert_type)s,%(alert_name)s,%(trade_date)s,%(last_price)s,%(prev_close)s,
 %(change_pct)s,%(win_change_pct)s,%(direction)s,%(bid12_vol)s,%(ask10_vol)s,%(win_volume)s,
 %(period_vol)s,%(base_avg_vol)s,%(surge_ratio)s,%(pin_until)s,%(pin_permanent)s,
 %(flash)s,%(flash_color)s,%(bg_color)s,%(thresholds)s)
"""

def _pin_permanent_ttl() -> int:
    now = datetime.now()
    if args.pin_permanent_hour >= 24:
        target = (now + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
    else:
        target = now.replace(hour=args.pin_permanent_hour, minute=0, second=0, microsecond=0)
        if target <= now: target += timedelta(days=1)
    return max(60, int((target - now).total_seconds()))

def _write_redis_state(rec, ttl):
    try:
        key = f"{PFX}:tralert:{rec['alert_type']}:{rec['symbol']}"
        payload = {k: ('' if v is None else str(v)) for k, v in rec.items()
                   if k not in ('thresholds','trade_date')}
        pipe = get_redis().pipeline(transaction=False)
        pipe.hset(key, mapping=payload); pipe.expire(key, ttl)
        pipe.execute()
    except Exception as e:
        logger.error("写 Redis 存活态失败 %s: %s", rec['symbol'], e)

def emit(rec, ttl, *, dedup=True):
    """Redis 存活态每次都刷；落库受(股,type)冷却去重(条件持续型靠存活态续命)。"""
    now = time.time(); k = (rec['symbol'], rec['alert_type'])
    _write_redis_state(rec, ttl)
    with _fire_lock:
        if dedup and (now - _last_fire.get(k, 0)) < args.cooldown_secs:
            return
        _last_fire[k] = now
    conn = get_db_conn()
    if conn is None: return
    rec = {**rec, 'thresholds': json.dumps(rec.get('thresholds') or {})}
    try:
        with conn.cursor() as cur: cur.execute(INSERT_SQL, rec)
        conn.commit(); _stats[f"fire_{rec['alert_type']}"] += 1
        logger.warning("🔔 [%s] %s", rec['alert_name'], rec['symbol'])
    except Exception as e:
        logger.error("落库失败: %s", e); conn.rollback()

def _base_rec(sym, atype, name):
    return {'symbol':sym,'alert_type':atype,'alert_name':name,'trade_date':datetime.now().date(),
            'last_price':None,'prev_close':None,'change_pct':None,'win_change_pct':None,
            'direction':None,'bid12_vol':None,'ask10_vol':None,'win_volume':None,
            'period_vol':None,'base_avg_vol':None,'surge_ratio':None,'pin_until':None,
            'pin_permanent':False,'flash':False,'flash_color':None,'bg_color':None,'thresholds':None}

def eval_crash():
    if datetime.now().date() != getattr(eval_crash, '_day', None):
        _fired_crash.clear(); eval_crash._day = datetime.now().date()
    conn = get_db_conn()
    if conn is None: return
    try:
        with conn.cursor() as cur:
            cur.execute(f"""SELECT symbol,last_price,prev_close,change_pct
                            FROM {args.ohlc_table}
                            WHERE change_pct <= %s AND symbol = ANY(%s)""",
                        (-abs(args.crash_pct), SYMBOLS))
            rows = cur.fetchall()
        conn.commit()
    except Exception as e:
        logger.error("预警1 查询失败: %s", e); conn.rollback(); return
    ttl = _pin_permanent_ttl()
    pin_until_dt = datetime.now() + timedelta(seconds=ttl)
    for sym, last, prev, chg in rows:
        rec = _base_rec(sym, 1, '暴跌永久预警')
        rec.update({'last_price':last,'prev_close':prev,'change_pct':chg,
                    'pin_permanent':True,
                    'pin_until':pin_until_dt,
                    'thresholds':{'crash_pct':args.crash_pct}})
        emit(rec, ttl, dedup=(sym not in _fired_crash))
        _fired_crash.add(sym)

WINDOW = max(args.volat_window, args.vol_window) + 5.0
_records = defaultdict(deque); _rec_lock = threading.Lock()
_cursor = {}

def init_cursors(r, symbols):
    for i in range(0, len(symbols), 200):
        chunk = symbols[i:i+200]; pipe = r.pipeline(transaction=False)
        for s in chunk: pipe.xrevrange(f"{PFX}:tos:{s}", max='+', min='-', count=1)
        for s, entries in zip(chunk, pipe.execute()):
            _cursor[s] = entries[0][0] if entries else '0'
    logger.info("游标已初始化到流末尾(只收启动后成交)")

def _poll_batch(r, symbols):
    pipe = r.pipeline(transaction=False)
    for s in symbols:
        last = _cursor.get(s, '0'); start = '0' if last == '0' else f"{int(last.split('-')[0])}-{int(last.split('-')[1]) + 1}"
        pipe.xrange(f"{PFX}:tos:{s}", min=start, max='+', count=2000)
    with _rec_lock:
        for s, entries in zip(symbols, pipe.execute()):
            if not entries: continue
            dq = _records[s]
            for eid, f in entries:
                try: price=float(f.get('price',0) or 0)
                except (ValueError,TypeError): continue
                if price<=0: continue
                try: size=int(float(f.get('size',0) or 0))
                except (ValueError,TypeError): size=0
                if size<=0: continue
                try: ts=float(f.get('ts',0) or 0)
                except (ValueError,TypeError): ts=time.time()
                if ts<=0: ts=time.time()
                dq.append((ts,size,price))
            _cursor[s]=entries[-1][0]

def _poll_loop(r, symbols):
    while not _stop.is_set():
        t0=time.monotonic()
        for i in range(0,len(symbols),200):
            if _stop.is_set(): break
            try: _poll_batch(r, symbols[i:i+200])
            except Exception as e: logger.error("轮询失败: %s", e)
        if market_open():
            now = time.time()
            try: eval_burst(now)
            except Exception as e: logger.error("eval_burst 异常: %s", e)
            try: eval_volatility(now)
            except Exception as e: logger.error("eval_volatility 异常: %s", e)
        _stop.wait(max(0.0, args.interval-(time.monotonic()-t0)))

def eval_burst(now):
    cut = now - WINDOW; b_start = now - args.vol_window
    with _rec_lock:
        for sym, dq in list(_records.items()):
            while dq and dq[0][0] < cut: dq.popleft()
            if not dq: continue
            win_vol = sum(sz for ts,sz,_ in dq if ts >= b_start)
            if win_vol < args.vol_burst: continue
            win_pxs = [px for ts,_,px in dq if ts >= b_start]
            chg_pct = None
            if len(win_pxs) >= 2 and win_pxs[0] > 0:
                chg_pct = round((win_pxs[-1] - win_pxs[0]) / win_pxs[0] * 100, 3)
            rec = _base_rec(sym, 4, '爆量脉冲预警')
            rec.update({'last_price':dq[-1][2],'win_volume':win_vol,
                        'change_pct':chg_pct,
                        'pin_until':datetime.now()+timedelta(seconds=args.pin_secs),
                        'flash':True, 'bg_color':'yellow',
                        'thresholds':{'vol_burst':args.vol_burst,'window':args.vol_window}})
            emit(rec, int(args.pin_secs))

def eval_volatility(now):
    b_start = now - args.volat_window
    with _rec_lock:
        for sym, dq in list(_records.items()):
            win = [(ts,px) for ts,_,px in dq if ts >= b_start]
            if len(win) < 2: continue
            first_px, last_px = win[0][1], win[-1][1]
            if first_px <= 0: continue
            chg = (last_px - first_px) / first_px * 100.0
            if abs(chg) < args.volat_pct: continue
            direction = 'up' if chg > 0 else 'down'
            rec = _base_rec(sym, 2, '急速波动预警')
            rec.update({'last_price':last_px,'win_change_pct':round(chg,3),
                        'change_pct':round(chg,3),
                        'direction':direction,
                        'pin_until':datetime.now()+timedelta(seconds=args.pin_secs),
                        'flash':True,'flash_color':('red' if direction=='up' else 'green'),
                        'thresholds':{'volat_pct':args.volat_pct,'window':args.volat_window}})
            emit(rec, int(args.pin_secs))

def eval_bid_support():
    conn = get_db_conn()
    if conn is None: return
    try:
        with conn.cursor() as cur:
            cur.execute(f"""
                WITH latest AS (
                    SELECT symbol, MAX(snapshot_at) AS ts
                    FROM {args.l2_book_table}
                    WHERE symbol = ANY(%s) AND snapshot_at >= NOW() - INTERVAL '30 seconds'
                    GROUP BY symbol)
                SELECT b.symbol, b.side, b.level, b.volume
                FROM {args.l2_book_table} b JOIN latest l
                  ON b.symbol=l.symbol AND b.snapshot_at=l.ts
                WHERE b.side IN ('bid','ask') AND b.level <= 10
            """, (SYMBOLS,))
            rows = cur.fetchall()
        conn.commit()
    except Exception as e:
        logger.error("预警3 查询失败: %s", e); conn.rollback(); return
    book = defaultdict(lambda: {'bid':{}, 'ask':{}})
    for sym, side, level, vol in rows:
        book[sym][side][level] = vol or 0
    ttl = max(3, int(args.l2_interval*2))
    for sym, bk in book.items():
        bid12 = bk['bid'].get(1,0) + bk['bid'].get(2,0)
        ask10 = sum(bk['ask'].get(i,0) for i in range(1,11))
        if bid12 >= args.bid_support_min and bid12 > ask10:
            rec = _base_rec(sym, 3, '大单托盘预警')
            rec.update({'bid12_vol':bid12,'ask10_vol':ask10,
                        'thresholds':{'bid_support_min':args.bid_support_min}})
            emit(rec, ttl)

VOL5M_UPSERT = """
INSERT INTO market_data.vol_5m_tr (symbol,trade_date,slot_time,period_vol,trade_count)
VALUES %s ON CONFLICT (symbol,trade_date,slot_time)
DO UPDATE SET period_vol=EXCLUDED.period_vol, trade_count=EXCLUDED.trade_count
"""
def _slot_start(ts, win): return int(ts // win) * win

def eval_surge_loop():
    win = args.surge_window
    cur_slot = _slot_start(time.time(), win)
    while not _stop.is_set():
        now = time.time(); slot = _slot_start(now, win)
        if slot == cur_slot:
            _stop.wait(min(2.0, cur_slot + win - now + 0.5)); continue
        prev = cur_slot; cur_slot = slot
        agg = defaultdict(lambda: [0,0])
        with _rec_lock:
            for sym, dq in _records.items():
                for ts, sz, _ in dq:
                    if prev <= ts < prev + win:
                        agg[sym][0]+=sz; agg[sym][1]+=1
        if not agg: continue
        prev_dt = datetime.fromtimestamp(prev)
        m = (prev_dt.minute // (win//60)) * (win//60)
        slot_t = prev_dt.time().replace(minute=m, second=0, microsecond=0)
        tdate = prev_dt.date()
        conn = get_db_conn()
        if conn is None: continue
        rows = [(s, tdate, slot_t, v[0], v[1]) for s, v in agg.items() if v[0] > 0]
        try:
            with conn.cursor() as c:
                psycopg2.extras.execute_values(c, VOL5M_UPSERT, rows, page_size=500)
            conn.commit()
        except Exception as e:
            logger.error("vol_5m 落库失败: %s", e); conn.rollback()
        try:
            with conn.cursor() as c:
                c.execute("""SELECT symbol, AVG(period_vol) FROM market_data.vol_5m_tr
                             WHERE symbol = ANY(%s) AND slot_time = %s AND trade_date < %s
                               AND trade_date >= %s
                             GROUP BY symbol""",
                          (list(agg.keys()), slot_t, tdate, tdate - timedelta(days=args.surge_lookback+3)))
                base = {s: float(a) for s, a in c.fetchall() if a}
            conn.commit()
        except Exception as e:
            logger.error("预警5 基准查询失败: %s", e); conn.rollback(); base = {}
        ttl = max(int(win), 60)
        for sym, (vol, _cnt) in agg.items():
            b = base.get(sym)
            if not b or b <= 0: continue          # 历史不足(未满3日)跳过
            ratio = vol / b
            if ratio < args.surge_ratio: continue
            rec = _base_rec(sym, 5, '周期放量预警')
            rec.update({'period_vol':vol,'base_avg_vol':round(b,1),'surge_ratio':round(ratio,2),
                        'bg_color':'yellow',
                        'thresholds':{'surge_ratio':args.surge_ratio,'window':win,'lookback':args.surge_lookback}})
            emit(rec, ttl)

def market_open() -> bool:
    return datetime.now().hour >= args.market_open_hour

def _heartbeat():
    while not _stop.is_set():
        _stop.wait(30)
        if not _stop.is_set(): logger.info("心跳: 触发累计 %s", dict(_stats))

def main():
    global SYMBOLS
    SYMBOLS = load_symbols()
    r=get_redis()
    try: r.ping(); logger.info("Redis 连接成功")
    except Exception as e: logger.error("Redis 连接失败: %s", e); sys.exit(1)
    conn=get_db_conn()
    if conn is None: sys.exit(1)
    ensure_table(conn)
    init_cursors(r, SYMBOLS)
    threading.Thread(target=_poll_loop, args=(r, SYMBOLS), daemon=True, name='Poll').start()
    threading.Thread(target=eval_surge_loop, daemon=True, name='Surge').start()
    threading.Thread(target=_heartbeat, daemon=True, name='Heartbeat').start()
    logger.info("引擎已启动 (5大预警)...")
    while not _stop.is_set():
        t0=time.monotonic()
        if market_open():
            try: eval_crash()
            except Exception as e: logger.error("eval_crash 异常: %s", e)
            try: eval_bid_support()
            except Exception as e: logger.error("eval_bid_support 异常: %s", e)
        _stop.wait(max(0.0, args.l2_interval-(time.monotonic()-t0)))
    logger.info("引擎已停止。触发累计: %s", dict(_stats))

if __name__ == '__main__':
    main()
