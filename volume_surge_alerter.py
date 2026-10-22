"""
volume_surge_alerter.py — TR 实时放量引爆告警器
纯读 Redis ppro8:tos:{symbol}，滚动窗(爆发窗 vs 缩量窗)在引爆瞬间告警，
只写 market_data.volume_surge_alerts[_<market>](只追加)。不改任何现有采集。

按 ohlc_writer_hub.py 同一模式:根据 --file 文件名自动推表后缀,
  --file TR.txt → market_data.volume_surge_alerts_tr
  --file BL.txt (或不指定) → market_data.volume_surge_alerts (默认)
用户显式传 --table 时以用户参数为准。

依赖: pip install redis psycopg2-binary
"""
import os, sys, time, signal, logging, argparse, threading
from collections import deque, defaultdict
from datetime import datetime, timezone
try:
    import redis
except ImportError:
    print("错误: pip install redis"); sys.exit(1)
try:
    import psycopg2, psycopg2.extras
except ImportError:
    print("错误: pip install psycopg2-binary"); sys.exit(1)

parser = argparse.ArgumentParser(description='TR 实时放量引爆告警器')
parser.add_argument('--file',           type=str,   required=True, help='白名单 txt')
parser.add_argument('--interval',       type=float, default=1.0,   help='轮询/评估间隔秒')
parser.add_argument('--burst-secs',     type=float, default=10.0,  help='爆发窗秒')
parser.add_argument('--quiet-secs',     type=float, default=180.0, help='缩量窗秒(爆发窗之前那段)')
parser.add_argument('--min-burst-vol',  type=int,   default=100000,help='爆发窗最小成交量')
parser.add_argument('--min-trades',     type=int,   default=20,    help='爆发窗最少笔数')
parser.add_argument('--quiet-max',      type=int,   default=5000,  help='缩量窗最大允许成交量')
parser.add_argument('--ratio',          type=float, default=10.0,  help='爆发速率/缩量速率 的最小倍数')
parser.add_argument('--cooldown-secs',  type=int,   default=300,   help='同股票告警冷却(秒)')
parser.add_argument('--batch-size',     type=int,   default=5000)
parser.add_argument('--table',          type=str,   default='market_data.volume_surge_alerts')
parser.add_argument('--redis-host',     type=str,   default=os.getenv('REDIS_HOST', '127.0.0.1'))
parser.add_argument('--redis-port',     type=int,   default=int(os.getenv('REDIS_PORT', '6379')))
parser.add_argument('--redis-db',       type=int,   default=0)
parser.add_argument('--redis-password', type=str,   default=os.getenv('REDIS_PASSWORD', None))
parser.add_argument('--key-prefix',     type=str,   default='ppro8')
args = parser.parse_args()

# ── 根据 --file 文件名自动推断表后缀(与 ohlc_writer_hub.py 一致) ──
# --file TR.txt → 后缀 "_tr",表名变为 volume_surge_alerts_tr
# --file BL.txt 或未指定文件时不加后缀(保持默认行为)
# 仅当用户没有显式覆盖 --table 时才生效
if args.file and args.table == 'market_data.volume_surge_alerts':
    _base = os.path.splitext(os.path.basename(args.file))[0].upper()
    if _base and _base != 'BL':
        args.table = f'market_data.volume_surge_alerts_{_base.lower()}'

if args.burst_secs <= 0 or args.quiet_secs <= 0:
    print("错误: burst-secs / quiet-secs 必须为正"); sys.exit(1)

PFX = args.key_prefix
BURST, QUIET = args.burst_secs, args.quiet_secs
WINDOW = BURST + QUIET + 5.0                 # deque 保留时长(留 5s 余量)
DB_CONFIG = {'host': os.getenv('DB_HOST', 'localhost'),
             'port': int(os.getenv('DB_PORT', '5432')), 'dbname': os.getenv('DB_NAME', 'ppro8_market_data'),
             'user': os.getenv('DB_USER', 'postgres'), 'password': os.getenv('DB_PASSWORD', 'postgres'),
             'connect_timeout': 10}

logging.basicConfig(level=logging.INFO, stream=sys.stdout,
    format='%(asctime)s [%(threadName)s] [%(levelname)s] %(message)s', datefmt='%Y-%m-%d %H:%M:%S')
logger = logging.getLogger('vol_alerter')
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
def check_hub_alive():
    try:
        hb=get_redis().get(f"{PFX}:hub:heartbeat")
        return hb is not None and (time.time()-float(hb))<30
    except Exception: return False

_conn=None; _db_lock=threading.Lock()
def get_db_conn():
    global _conn
    with _db_lock:
        if _conn is not None:
            try:
                if not _conn.closed:
                    _conn.cursor().execute('SELECT 1'); return _conn
            except Exception:
                try: _conn.close()
                except Exception: pass
                _conn=None
        try:
            _conn=psycopg2.connect(**DB_CONFIG); _conn.autocommit=False
            logger.info("DB 连接成功: %s/%s", DB_CONFIG['host'], DB_CONFIG['dbname']); return _conn
        except Exception as e:
            logger.error("DB 连接失败: %s", e); return None

def ensure_table(conn):
    _tbl_short = args.table.split('.')[-1]           # 索引名以物理表名派生,避免 BL/TR 冲突
    query = f"""
    CREATE SCHEMA IF NOT EXISTS market_data;
    CREATE TABLE IF NOT EXISTS {args.table} (
        id SERIAL PRIMARY KEY,
        symbol VARCHAR(20) NOT NULL,
        trigger_time TIMESTAMP NOT NULL,
        burst_vol NUMERIC NOT NULL,
        burst_trades INTEGER NOT NULL,
        quiet_vol NUMERIC NOT NULL,
        burst_rate NUMERIC NOT NULL,
        quiet_rate NUMERIC NOT NULL,
        surge_ratio NUMERIC,
        price_first NUMERIC NOT NULL,
        price_last NUMERIC NOT NULL,
        price_high NUMERIC NOT NULL,
        price_low NUMERIC NOT NULL,
        price_chg NUMERIC NOT NULL
    );
    CREATE INDEX IF NOT EXISTS idx_{_tbl_short}_symbol_time
        ON {args.table}(symbol, trigger_time DESC);
    """
    with conn.cursor() as cur:
        cur.execute(query)
    conn.commit()
    logger.info("表已就绪: %s", args.table)

_records=defaultdict(deque)        # sym -> deque[(ts,size,price)]
_rec_lock=threading.Lock()
_cursor={}                         # sym -> 上次读到的 stream id
_stats={'entries':0,'alerts':0}
_last_alert={}                     # sym -> timestamp，用于冷却去重

def init_cursors(r, symbols):
    for i in range(0,len(symbols),200):
        chunk=symbols[i:i+200]; pipe=r.pipeline(transaction=False)
        for s in chunk: pipe.xrevrange(f"{PFX}:tos:{s}", max='+', min='-', count=1)
        for s,entries in zip(chunk, pipe.execute()):
            _cursor[s]= entries[0][0] if entries else '0'
    logger.info("游标已初始化到流末尾(只收启动后成交)")

def _poll_batch(r, symbols):
    pipe=r.pipeline(transaction=False); cur={s:_cursor.get(s,'0') for s in symbols}
    for s in symbols:
        last=cur[s]; start='0' if last=='0' else f"{int(last.split('-')[0])}-{int(last.split('-')[1]) + 1}"
        pipe.xrange(f"{PFX}:tos:{s}", min=start, max='+', count=args.batch_size)
    results=pipe.execute()
    with _rec_lock:
        for s,entries in zip(symbols, results):
            if not entries: continue
            dq=_records[s]
            for eid,f in entries:
                _stats['entries']+=1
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
        _stop.wait(max(0.0, args.interval-(time.monotonic()-t0)))

def _evaluate(now):
    """返回命中五条件的候选列表(尚未过冷却)。"""
    cutoff = now - WINDOW
    q_start = now - BURST - QUIET       # 缩量窗起点
    b_start = now - BURST               # 爆发窗起点(=缩量窗终点)
    fires=[]
    with _rec_lock:
        for sym, dq in _records.items():
            while dq and dq[0][0] < cutoff: dq.popleft()
            if not dq: continue
            burst_vol=burst_trades=quiet_vol=0
            b_first=b_last=b_high=b_low=None
            for ts,size,price in dq:
                if ts >= b_start:
                    burst_vol+=size; burst_trades+=1
                    if b_first is None: b_first=b_high=b_low=price
                    b_last=price
                    if price>b_high: b_high=price
                    if price<b_low:  b_low=price
                elif ts >= q_start:
                    quiet_vol+=size
            # —— 五条件 ——
            if burst_vol < args.min_burst_vol:  continue
            if burst_trades < args.min_trades:  continue
            if quiet_vol > args.quiet_max:      continue
            burst_rate = burst_vol/BURST
            quiet_rate = quiet_vol/QUIET
            if quiet_rate > 0:
                ratio = burst_rate/quiet_rate
                if ratio < args.ratio: continue
            else:
                ratio = None            # 缩量窗全无成交 → 直接判正
            price_chg = ((b_last-b_first)/b_first*100.0) if b_first else 0.0
            
            # —— 冷却去重 ——
            if sym in _last_alert and now - _last_alert[sym] < args.cooldown_secs:
                continue
                
            _last_alert[sym] = now
            fires.append({'sym':sym,'burst_vol':burst_vol,'burst_trades':burst_trades,
                'quiet_vol':quiet_vol,'burst_rate':round(burst_rate,2),
                'quiet_rate':round(quiet_rate,4),'ratio':(round(ratio,2) if ratio is not None else None),
                'first':b_first,'last':b_last,'high':b_high,'low':b_low,'chg':round(price_chg,3)})
    return fires

def _save_alerts(conn, fires):
    if not fires: return
    now = datetime.now()
    records = []
    for f in fires:
        records.append((
            f['sym'], now, f['burst_vol'], f['burst_trades'], f['quiet_vol'],
            f['burst_rate'], f['quiet_rate'], f['ratio'],
            f['first'], f['last'], f['high'], f['low'], f['chg']
        ))
        _stats['alerts'] += 1
        
        # 醒目终端告警
        logger.warning("\n" + "="*60 + "\n" +
                       f"🚀 引爆告警 [{f['sym']}]\n" +
                       f"时间: {now.strftime('%H:%M:%S.%f')[:-3]}\n" +
                       f"爆发量: {f['burst_vol']} ({f['burst_trades']}笔)\n" +
                       f"缩量: {f['quiet_vol']}\n" +
                       f"倍数: {f['ratio']}\n" +
                       f"价格: {f['first']} -> {f['last']} (高{f['high']} 低{f['low']}) 涨跌{f['chg']}%\n" +
                       "="*60 + "\n")
                       
    query = f"""
        INSERT INTO {args.table}
        (symbol, trigger_time, burst_vol, burst_trades, quiet_vol, burst_rate, quiet_rate, surge_ratio, price_first, price_last, price_high, price_low, price_chg)
        VALUES %s
    """
    try:
        with conn.cursor() as cur:
            psycopg2.extras.execute_values(cur, query, records)
        conn.commit()
    except Exception as e:
        logger.error("落库失败: %s", e)
        conn.rollback()

def main():
    global SYMBOLS
    SYMBOLS = load_symbols()
    r=get_redis()
    try: r.ping(); logger.info("Redis 连接成功")
    except Exception as e: logger.error("Redis 连接失败: %s", e); sys.exit(1)
    logger.info("hub 心跳: %s", "正常" if check_hub_alive() else "未检测到(数据可能为空)")
    conn=get_db_conn()
    if conn is None: sys.exit(1)
    ensure_table(conn)
    logger.info("骨架就绪(Step1)。爆发窗=%.0fs 缩量窗=%.0fs 量下限=%d 笔数下限=%d 缩量上限=%d 倍数=%.1f 冷却=%.0fs",
                BURST, QUIET, args.min_burst_vol, args.min_trades, args.quiet_max, args.ratio, args.cooldown_secs)

    init_cursors(r, SYMBOLS)
    threading.Thread(target=_poll_loop,args=(r,SYMBOLS),daemon=True,name='Poll').start()
    
    logger.info("运行中(Step6 完整模式)...")
    last_hb = time.monotonic()
    while not _stop.is_set():
        t0=time.monotonic()
        fires = _evaluate(time.time())
        if fires:
            _save_alerts(conn, fires)
            
        if time.monotonic() - last_hb >= 60.0:
            logger.info("[Heartbeat] 已拉取 %d 条逐笔，产生 %d 次告警", _stats['entries'], _stats['alerts'])
            last_hb = time.monotonic()
            
        _stop.wait(max(0.0, args.interval-(time.monotonic()-t0)))

    logger.info("程序已退出。共处理 %d 条，告警 %d 次。", _stats['entries'], _stats['alerts'])
    if _conn and not _conn.closed: _conn.close()

if __name__ == '__main__':
    main()
