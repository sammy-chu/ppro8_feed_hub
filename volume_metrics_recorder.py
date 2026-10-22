"""
volume_metrics_recorder.py — TR 成交量指标记录器
tail Redis ppro8:tos:{symbol}，60秒桶聚合 + 前15桶滚动基线，落库 volume_metrics_tr。
纯读 Redis、只写指标表。依赖: pip install redis psycopg2-binary
"""
import os, sys, time, signal, logging, argparse, threading
from collections import deque, defaultdict
from datetime import datetime, timezone
from typing import Optional
try:
    import redis
except ImportError:
    print("错误: pip install redis"); sys.exit(1)
try:
    import psycopg2, psycopg2.extras
except ImportError:
    print("错误: pip install psycopg2-binary"); sys.exit(1)

parser = argparse.ArgumentParser(description='TR 成交量指标记录器')
parser.add_argument('--file',            type=str, required=True, help='白名单 txt')
parser.add_argument('--bucket-sec',      type=int, default=60)
parser.add_argument('--baseline-buckets',type=int, default=15)
parser.add_argument('--interval',        type=float, default=1.0, help='tos 轮询间隔秒')
parser.add_argument('--flush-grace',     type=float, default=2.0, help='桶结束后等末尾成交到齐的宽限秒')
parser.add_argument('--batch-size',      type=int, default=200)
parser.add_argument('--table',           type=str, default='market_data.volume_metrics_tr')
parser.add_argument('--redis-host',      type=str, default=os.getenv('REDIS_HOST', '127.0.0.1'))
parser.add_argument('--redis-port',      type=int, default=int(os.getenv('REDIS_PORT', '6379')))
parser.add_argument('--redis-db',        type=int, default=0)
parser.add_argument('--redis-password',  type=str, default=os.getenv('REDIS_PASSWORD', None))
parser.add_argument('--key-prefix',      type=str, default='ppro8')
args = parser.parse_args()

PFX, BUCKET, NBASE = args.key_prefix, args.bucket_sec, args.baseline_buckets
DB_CONFIG = {'host': os.getenv('DB_HOST', 'localhost'),
             'port': int(os.getenv('DB_PORT', '5432')), 'dbname': os.getenv('DB_NAME', 'ppro8_market_data'),
             'user': os.getenv('DB_USER', 'postgres'), 'password': os.getenv('DB_PASSWORD', 'postgres'),
             'connect_timeout': 10}

logging.basicConfig(level=logging.INFO, stream=sys.stdout,
    format='%(asctime)s [%(threadName)s] [%(levelname)s] %(message)s', datefmt='%Y-%m-%d %H:%M:%S')
logger = logging.getLogger('vol_metrics')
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

CREATE_SQL = f"""
CREATE SCHEMA IF NOT EXISTS market_data;
CREATE TABLE IF NOT EXISTS {args.table} (
    symbol TEXT NOT NULL, trade_date DATE NOT NULL, bucket_time TIMESTAMPTZ NOT NULL,
    bucket_sec SMALLINT NOT NULL, bucket_vol BIGINT, trade_count INT, turnover NUMERIC, vwap NUMERIC,
    first_price NUMERIC, last_price NUMERIC, high_price NUMERIC, low_price NUMERIC,
    base_win SMALLINT, base_avg_vol NUMERIC, base_max_vol BIGINT, base_total_vol BIGINT,
    base_active_buckets SMALLINT, surge_ratio NUMERIC, cum_vol BIGINT,
    PRIMARY KEY (symbol, bucket_time)
);
CREATE INDEX IF NOT EXISTS idx_vm_tr_time  ON {args.table} (bucket_time DESC);
CREATE INDEX IF NOT EXISTS idx_vm_tr_surge ON {args.table} (trade_date, surge_ratio DESC);
"""
def ensure_table(conn):
    with conn.cursor() as cur: cur.execute(CREATE_SQL)
    conn.commit(); logger.info("表已就绪: %s", args.table)

_cursor={}                         # sym -> 上次读到的 stream id
_acc=defaultdict(dict)             # sym -> {bucket_start: agg}
_stats={'entries':0,'rows':0}

def init_cursors(r, symbols):
    for i in range(0,len(symbols),200):
        chunk=symbols[i:i+200]; pipe=r.pipeline(transaction=False)
        for s in chunk: pipe.xrevrange(f"{PFX}:tos:{s}", max='+', min='-', count=1)
        for s,entries in zip(chunk, pipe.execute()):
            _cursor[s]= entries[0][0] if entries else '0'
    logger.info("游标已初始化到流末尾(前向记录)")

def _accumulate(sym, price, size, ts):
    b=int(ts//BUCKET)*BUCKET
    a=_acc[sym].get(b)
    if a is None:
        a={'vol':0,'trades':0,'turnover':0.0,'first':price,'last':price,'high':price,'low':price}
        _acc[sym][b]=a
    a['vol']+=size; a['trades']+=1; a['turnover']+=price*size; a['last']=price
    if price>a['high']: a['high']=price
    if price<a['low']:  a['low']=price

def _poll_batch(r, symbols):
    pipe=r.pipeline(transaction=False); cur={s:_cursor.get(s,'0') for s in symbols}
    for s in symbols:
        last=cur[s]; start='0' if last=='0' else f"{int(last.split('-')[0])}-{int(last.split('-')[1]) + 1}"
        pipe.xrange(f"{PFX}:tos:{s}", min=start, max='+', count=args.batch_size)
    for s,entries in zip(symbols, pipe.execute()):
        if not entries: continue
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
            _accumulate(s, price, size, ts)
        _cursor[s]=entries[-1][0]

def _poll_loop(r, symbols):
    while not _stop.is_set():
        t0=time.monotonic()
        for i in range(0,len(symbols),200):
            if _stop.is_set(): break
            _poll_batch(r, symbols[i:i+200])
        _stop.wait(max(0.0, args.interval-(time.monotonic()-t0)))

_baseline=defaultdict(lambda: deque(maxlen=NBASE))   # sym -> 过去各桶 vol(含0)
_cum=defaultdict(int); _cum_date={}

INSERT_SQL=f"""
INSERT INTO {args.table}
(symbol,trade_date,bucket_time,bucket_sec,bucket_vol,trade_count,turnover,vwap,
 first_price,last_price,high_price,low_price,
 base_win,base_avg_vol,base_max_vol,base_total_vol,base_active_buckets,surge_ratio,cum_vol)
VALUES %s
ON CONFLICT (symbol,bucket_time) DO UPDATE SET
 bucket_vol=EXCLUDED.bucket_vol, trade_count=EXCLUDED.trade_count, turnover=EXCLUDED.turnover,
 vwap=EXCLUDED.vwap, first_price=EXCLUDED.first_price, last_price=EXCLUDED.last_price,
 high_price=EXCLUDED.high_price, low_price=EXCLUDED.low_price, base_win=EXCLUDED.base_win,
 base_avg_vol=EXCLUDED.base_avg_vol, base_max_vol=EXCLUDED.base_max_vol,
 base_total_vol=EXCLUDED.base_total_vol, base_active_buckets=EXCLUDED.base_active_buckets,
 surge_ratio=EXCLUDED.surge_ratio, cum_vol=EXCLUDED.cum_vol
"""
def write_rows(rows):
    conn=get_db_conn()
    if conn is None: return
    try:
        with conn.cursor() as cur:
            psycopg2.extras.execute_values(cur, INSERT_SQL, rows, page_size=500)
        conn.commit(); _stats['rows']+=len(rows)
    except Exception as e:
        logger.error("写入失败 %d 条: %s", len(rows), e)
        try: conn.rollback()
        except Exception: pass

def _flush_bucket(B):
    bdt=datetime.fromtimestamp(B, timezone.utc); tdate=bdt.date(); rows=[]
    for sym in SYMBOLS:
        a=_acc.get(sym, {}).pop(B, None)
        vol=a['vol'] if a else 0
        dq=_baseline[sym]; bwin=len(dq); btot=sum(dq)
        bavg=(btot/bwin) if bwin else 0.0
        bmax=max(dq) if dq else 0; bact=sum(1 for v in dq if v>0)
        if vol>0:
            if _cum_date.get(sym)!=tdate: _cum[sym]=0; _cum_date[sym]=tdate
            _cum[sym]+=vol
            surge=vol/max(bavg,1.0); vwap=a['turnover']/vol
            rows.append((sym,tdate,bdt,BUCKET,vol,a['trades'],a['turnover'],vwap,
                         a['first'],a['last'],a['high'],a['low'],
                         bwin,bavg,bmax,btot,bact,surge,_cum[sym]))
        dq.append(vol)                    # 0 也入窗口,供"放量前极小"判断
    if rows: write_rows(rows)
    logger.info("[桶 %s] 落库 %d 只(累计行=%d, 条目=%d)",
                bdt.strftime('%H:%M'), len(rows), _stats['rows'], _stats['entries'])

def _flush_loop():
    while not _stop.is_set():
        now=time.time(); nb=(int(now//BUCKET)+1)*BUCKET
        _stop.wait(max(0.0, nb-now)+args.flush_grace)
        if _stop.is_set(): break
        try: _flush_bucket(nb-BUCKET)
        except Exception as e: logger.error("flush 异常: %s", e)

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
    logger.info("骨架就绪(Step1)。桶=%ds 基线=%d桶", BUCKET, NBASE)

    init_cursors(r, SYMBOLS)
    threading.Thread(target=_poll_loop,args=(r,SYMBOLS),daemon=True,name='Poll').start()
    threading.Thread(target=_flush_loop,daemon=True,name='Flush').start()

    def _heartbeat():
        while not _stop.is_set():
            _stop.wait(30)
            if not _stop.is_set():
                logger.info("心跳: 处理条目=%d, 写入行数=%d", _stats['entries'], _stats['rows'])
    threading.Thread(target=_heartbeat,daemon=True,name='Heartbeat').start()

    while not _stop.is_set():
        time.sleep(1)
        
    logger.info("程序退出，最终统计: 处理条目=%d, 写入行数=%d", _stats['entries'], _stats['rows'])

if __name__ == '__main__':
    main()
