# 开发步骤 - volume_metrics_recorder.py 成交量指标记录器 (TR)

## 目标

常驻程序,tail Redis `ppro8:tos:{symbol}` 逐笔流,内存里按 60 秒桶聚合每只 TR
股票的成交量,并用前 15 桶的滑动窗口算基线,每桶把"基元 + 滚动基线 + 暴增比"
落库到 `market_data.volume_metrics_tr`。之后用 SQL 任意筛"急剧放量、放量前极小"。
纯读 Redis、只写指标表,不碰 PPro8。

## 关键设计
- **前向记录**:启动时把每只股票游标初始化到流末尾,只统计启动后的新成交(MVP,不回填)。
- **桶**:按 `ts`(hub 收到的 unix 时间)对齐的 60 秒 UTC 桶;`bucket_time` 存 UTC。
- **基线含零桶**:每个桶边界对**所有**白名单股票推进滑动窗口(没成交的桶记 0),
  这样 `base_active_buckets`(前 15 桶里有成交的桶数)能反映"放量前极清淡"。
- **只写有成交的桶**:`bucket_vol=0` 的桶不落行,但它的 0 会进滑动窗口,供后续判定。
- **表不分区**:每分钟最多 ~629 行,数据量小,普通表 + 索引足够。

## 表结构 `market_data.volume_metrics_tr`
```sql
CREATE SCHEMA IF NOT EXISTS market_data;
CREATE TABLE IF NOT EXISTS market_data.volume_metrics_tr (
    symbol              TEXT        NOT NULL,
    trade_date          DATE        NOT NULL,
    bucket_time         TIMESTAMPTZ NOT NULL,   -- 桶起始(UTC)
    bucket_sec          SMALLINT    NOT NULL,
    bucket_vol          BIGINT,                 -- 本桶成交股数
    trade_count         INT,                    -- 本桶成交笔数
    turnover            NUMERIC,                -- Σ(size*price)
    vwap                NUMERIC,
    first_price         NUMERIC, last_price NUMERIC, high_price NUMERIC, low_price NUMERIC,
    base_win            SMALLINT,               -- 参与基线的桶数(<=15)
    base_avg_vol        NUMERIC,                -- 基线每桶均量(不含本桶)
    base_max_vol        BIGINT,
    base_total_vol      BIGINT,
    base_active_buckets SMALLINT,               -- 基线里有成交的桶数
    surge_ratio         NUMERIC,                -- bucket_vol / max(base_avg_vol,1)
    cum_vol             BIGINT,                 -- 当日累计到本桶
    PRIMARY KEY (symbol, bucket_time)
);
CREATE INDEX IF NOT EXISTS idx_vm_tr_time  ON market_data.volume_metrics_tr (bucket_time DESC);
CREATE INDEX IF NOT EXISTS idx_vm_tr_surge ON market_data.volume_metrics_tr (trade_date, surge_ratio DESC);
```

---

## Step 0 — Git 准备
**要做什么**
```bash
cd f:\TradingPlatform\ppro8-feed-hub
git status
git checkout -b feat/volume-metrics-recorder
```
**如何验证**：`git branch --show-current` = `feat/volume-metrics-recorder`。
**DoD**：干净状态、已在新分支;失败可删分支重来。

---

## Step 1 — 骨架:参数 + 连接 + 建表

**要做什么**
新建 `volume_metrics_recorder.py`：
```python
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

if __name__ == '__main__':
    main()
```
**如何验证**
```bash
python -m py_compile volume_metrics_recorder.py
python volume_metrics_recorder.py --file TR.txt
```
再查表：`SELECT * FROM market_data.volume_metrics_tr LIMIT 1;`(应为空表但存在)。
**DoD**：编译通过;白名单/Redis/DB 都连上;表已建好。

---

## Step 2 — tail tos 流 + 前向游标 + 内存聚合

**要做什么**
加内存结构、游标初始化(定位到流末尾=只收新成交)、轮询累加:
```python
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
        last=cur[s]; start=f"({last}" if last!='0' else '0'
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
```
`main()` 里 `ensure_table` 后加：`init_cursors(r, SYMBOLS)`,并起线程 `threading.Thread(target=_poll_loop,args=(r,SYMBOLS),daemon=True,name='Poll').start()`。临时在心跳里打印 `_acc` 中某只活跃股票的当前桶累加值验证。

**如何验证**：盘中运行,临时日志能看到某活跃股票当前桶 `vol/trades` 在增长;与 `redis-cli XREVRANGE ppro8:tos:<sym> + - COUNT 3` 对一下量级。
**DoD**：只统计启动后的新成交(前向);累加值随成交增长且合理。验证后删临时打印。

---

## Step 3 — 桶边界 flusher + 滚动基线 + 落库

**要做什么**
加基线窗口、cum、flusher、写库:
```python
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
```
`main()` 里再起线程 `threading.Thread(target=_flush_loop,daemon=True,name='Flush').start()`。

**如何验证**：盘中运行几分钟后查库:
```sql
SELECT bucket_time, symbol, bucket_vol, base_avg_vol, base_active_buckets, surge_ratio
FROM market_data.volume_metrics_tr ORDER BY bucket_time DESC LIMIT 20;
```
应每分钟出现一批有成交股票的行;`surge_ratio`、`base_active_buckets` 合理(刚启动时 base_win 小、随时间增长到 15)。
**DoD**：每桶落库有成交的股票;基线随滑动窗口增长;`surge_ratio` 与 `bucket_vol/base_avg_vol` 吻合;`cum_vol` 单调递增(当日)。

---

## Step 4 — 心跳/汇总 + 优雅退出
**要做什么**：加一个 30s 心跳线程打印 `_stats`;`main()` 末尾 `while not _stop.is_set(): time.sleep(1)`,退出时 join 线程并打印累计。(当前进行中的半个桶不落库,属预期,MVP 不处理。)
**如何验证**：运行 >30s 有心跳;Ctrl+C 干净退出、无异常堆栈。
**DoD**：心跳计数与落库一致;可优雅停止。

---

## Step 5 — 提交
```bash
python -m py_compile volume_metrics_recorder.py
git add volume_metrics_recorder.py
git commit -m "feat: 新增 volume_metrics_recorder,tos逐笔60秒桶+15桶基线,落库 volume_metrics_tr"
```
**DoD**：编译通过、盘中持续落库;已提交、工作区干净;`start_all.py` 未改(按需手动运行)。

**运行**
```bash
python volume_metrics_recorder.py --file TR.txt
```

**之后筛"急剧放量、放量前极小"示例(阈值随便调,不用改程序)**
```sql
SELECT bucket_time, symbol, bucket_vol, base_avg_vol, base_active_buckets, surge_ratio
FROM market_data.volume_metrics_tr
WHERE trade_date = CURRENT_DATE
  AND base_win >= 10             -- 有足够基线历史
  AND base_active_buckets <= 2   -- 放量前几乎没成交
  AND surge_ratio >= 20          -- 暴增倍数
  AND bucket_vol >= 5000         -- 近端绝对量下限
ORDER BY surge_ratio DESC;
```

---

## 失败回滚
新增独立文件、只读 Redis、只写一张新表,对现有系统零影响。任一步失败：
`git checkout -- volume_metrics_recorder.py` 或删分支重来。

## 注意点
- ⚠️ `DB_HOST` 必须指向你之后查询的库(tos writer 默认 192.168.31.177,l2/回放用 localhost,别混)。
- 前向记录:只统计启动后成交;重启后基线从空重建,前 15 分钟 `base_win` 未满属正常,筛选时可加 `base_win>=N`。
- 桶按 `ts`(hub 收到时刻)对齐、`bucket_time` 为 UTC;成交只在 TR 盘中到达,无需额外开盘闸门。
- `base_active_buckets` 是"放量前极小"的关键判据;想更严可要求它 = 0。
- 只落有成交的桶(表精简);全清淡的桶不占行,但其 0 已计入基线。
