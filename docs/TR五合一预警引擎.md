# 开发步骤 — tr_alert_engine.py TR 五合一预警引擎 (MVP · 仅数据端)

## 目标

新建常驻程序 `tr_alert_engine.py`，纯读现有 TR 采集数据（Redis 逐笔流、L2 盘口、`ohlc_snapshot_tr`），
实时评估五大预警，输出两处（均为数据端产物，消费方不在本计划范围）：

- **历史流水** `market_data.tr_alerts`（只追加、永久留存，供复盘调参）
- **实时存活态** Redis `ppro8:tralert:{type}:{symbol}`（带 TTL，编码置顶/闪烁/背景与到期时刻）

不改任何现有采集程序。

## 五大预警与数据源（已确认全部在采集，单位统一=股数）

| type | 预警 | 源 | 判据 | 展示控制(写入 tr_alerts/Redis) |
|---|---|---|---|---|
| 1 | 暴跌永久 | `ohlc_snapshot_tr.change_pct` | `change_pct ≤ -5` | 当日永久置顶 |
| 2 | 急速波动 | Redis `ppro8:tos` | 1分钟 `|涨跌%| ≥ 0.7` | 置顶5min + 闪(涨red/跌green) |
| 3 | 大单托盘 | `l2_order_book_tr` 最新快照 | 买一+买二量 > 卖一~卖十量 且 买一+买二 ≥ 1000 | 非置顶(仅标记) |
| 4 | 爆量脉冲 | Redis `ppro8:tos` | 1分钟量 ≥ 50000 | 置顶5min + 黄背景闪 |
| 5 | 周期放量 | 引擎自聚合 `vol_5m_tr` | 当前5分钟量 > 过去3日同周期均量 × 2.5 | 非置顶 + 黄背景(无闪) |

## 输出表 `market_data.tr_alerts`（只追加）

```sql
CREATE SCHEMA IF NOT EXISTS market_data;
CREATE TABLE IF NOT EXISTS market_data.tr_alerts (
    id             BIGSERIAL   PRIMARY KEY,
    symbol         TEXT        NOT NULL,
    alert_type     SMALLINT    NOT NULL,   -- 1..5
    alert_name     TEXT        NOT NULL,
    trade_date     DATE        NOT NULL,
    triggered_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_price     NUMERIC,
    prev_close     NUMERIC,     change_pct     NUMERIC,     -- 预警1
    win_change_pct NUMERIC,     direction      TEXT,        -- 预警2
    bid12_vol      BIGINT,      ask10_vol      BIGINT,      -- 预警3
    win_volume     BIGINT,                                   -- 预警4
    period_vol     BIGINT,      base_avg_vol   NUMERIC,     surge_ratio NUMERIC,  -- 预警5
    pin_until      TIMESTAMPTZ,
    pin_permanent  BOOLEAN     NOT NULL DEFAULT FALSE,
    flash          BOOLEAN     NOT NULL DEFAULT FALSE,
    flash_color    TEXT,        bg_color       TEXT,
    thresholds     JSONB,
    CONSTRAINT chk_alert_type CHECK (alert_type BETWEEN 1 AND 5)
);
CREATE INDEX IF NOT EXISTS idx_tr_alerts_time   ON market_data.tr_alerts (triggered_at DESC);
CREATE INDEX IF NOT EXISTS idx_tr_alerts_symday ON market_data.tr_alerts (trade_date, symbol);
```

## Redis 实时存活态约定

- Key：`ppro8:tralert:{type}:{symbol}`，类型 Hash，字段 = 展示控制列 + 关键指标。
- TTL 决定"何时失效"，消费方无需自算过期：
  - type 1 暴跌永久 → TTL = 距当日收盘/次日的秒数（`--pin-permanent-hour`）
  - type 2/4 置顶5min → TTL = `--pin-secs`(300)，每次触发刷新
  - type 3/5 条件持续型 → TTL = 短(约 2×评估周期)，条件持续时每轮续命，条件消失后自动过期

---

## Step 0 — Git 准备

**要做什么**
```bash
cd f:\TradingPlatform\ppro8-feed-hub
git status
git checkout -b feat/tr-alert-engine
```
**如何验证**：`git branch --show-current` = `feat/tr-alert-engine`；`git status` 干净。
**DoD**：干净状态、已在新分支；失败可 `git checkout main && git branch -D feat/tr-alert-engine` 重来。

---

## Step 1 — 骨架：参数 + Redis/DB 连接 + 建 tr_alerts 表

**要做什么**
新建 `tr_alert_engine.py`（连接与建表逻辑照搬 `volume_surge_alerter.py`）：

```python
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
"""
def ensure_table(conn):
    with conn.cursor() as cur: cur.execute(CREATE_SQL)
    conn.commit(); logger.info("表已就绪: %s", args.table)

def market_open() -> bool:
    return datetime.now().hour >= args.market_open_hour

def main():
    global SYMBOLS
    SYMBOLS = load_symbols()
    r=get_redis()
    try: r.ping(); logger.info("Redis 连接成功")
    except Exception as e: logger.error("Redis 连接失败: %s", e); sys.exit(1)
    conn=get_db_conn()
    if conn is None: sys.exit(1)
    ensure_table(conn)
    logger.info("骨架就绪(Step1)。开盘=%d点 冷却=%.0fs", args.market_open_hour, args.cooldown_secs)

if __name__ == '__main__':
    main()
```
**如何验证**
```bash
python -m py_compile tr_alert_engine.py
python tr_alert_engine.py --file TR.txt
psql "host=localhost dbname=ppro8_market_data user=postgres" -c "SELECT * FROM market_data.tr_alerts LIMIT 1;"
```
**DoD**：编译通过；白名单/Redis/DB 都连上；表已建；打印骨架行。

---

## Step 2 — 统一发射器 emit()：落库 + 写 Redis 存活态（先只做预警1）

**要做什么**
用最简单、无逐笔依赖的**预警1 暴跌永久**打通"检测→落库→Redis→冷却"完整链路。

```python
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
    for sym, last, prev, chg in rows:
        rec = _base_rec(sym, 1, '暴跌永久预警')
        rec.update({'last_price':last,'prev_close':prev,'change_pct':chg,
                    'pin_permanent':True,'thresholds':{'crash_pct':args.crash_pct}})
        emit(rec, ttl, dedup=(sym not in _fired_crash))
        _fired_crash.add(sym)
```
`main()` 末尾换成评估循环（先只跑预警1）：
```python
    logger.info("运行中(Step2: 仅预警1)...")
    while not _stop.is_set():
        t0=time.monotonic()
        if market_open():
            try: eval_crash()
            except Exception as e: logger.error("eval_crash 异常: %s", e)
        _stop.wait(max(0.0, args.l2_interval-(time.monotonic()-t0)))
```
**如何验证**
```bash
python tr_alert_engine.py --file TR.txt --crash-pct 0.5   # 临时放宽制造命中
```
```sql
SELECT symbol,change_pct,pin_permanent,triggered_at FROM market_data.tr_alerts WHERE alert_type=1 ORDER BY triggered_at DESC LIMIT 10;
```
```bash
redis-cli HGETALL "ppro8:tralert:1:<某命中股>"
redis-cli TTL   "ppro8:tralert:1:<某命中股>"
```
改回 `--crash-pct 5`。
**DoD**：命中股当日只落一行；Redis 存活态存在、TTL≈到收盘；冷却生效；平静期无误报。

---

## Step 3 — 逐笔流接入（为预警 2/4 铺路）

**要做什么**
照搬 `volume_surge_alerter.py` 前向游标 + 轮询，攒 deque `(ts,size,price)`：
```python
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
        last = _cursor.get(s, '0'); start = f"({last}" if last != '0' else '0'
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
        _stop.wait(max(0.0, args.interval-(time.monotonic()-t0)))
```
`main()` 里 `ensure_table` 后加：
```python
    init_cursors(r, SYMBOLS)
    threading.Thread(target=_poll_loop, args=(r, SYMBOLS), daemon=True, name='Poll').start()
```
临时在主循环打印 `{s: len(_records[s]) for s in list(_records)[:3]}` 验证。
**如何验证**：盘中 deque 条目增长；`redis-cli XREVRANGE ppro8:tos:<活跃股> + - COUNT 3` 对量级。
**DoD**：只收启动后成交；deque 随成交增长。验证后删临时打印。

---

## Step 4 — 预警4 爆量脉冲（1分钟量 ≥ 50000，置顶5min + 黄背景闪）

**要做什么**
```python
def eval_burst(now):
    cut = now - WINDOW; b_start = now - args.vol_window
    with _rec_lock:
        for sym, dq in list(_records.items()):
            while dq and dq[0][0] < cut: dq.popleft()
            if not dq: continue
            win_vol = sum(sz for ts,sz,_ in dq if ts >= b_start)
            if win_vol < args.vol_burst: continue
            rec = _base_rec(sym, 4, '爆量脉冲预警')
            rec.update({'last_price':dq[-1][2],'win_volume':win_vol,
                        'pin_until':datetime.now()+timedelta(seconds=args.pin_secs),
                        'flash':True,'flash_color':'yellow','bg_color':'yellow',
                        'thresholds':{'vol_burst':args.vol_burst,'window':args.vol_window}})
            emit(rec, int(args.pin_secs))
```
快频主循环加 `eval_burst(time.time())`。
**如何验证**：`--vol-burst 500` 临时放宽 → 查 `alert_type=4` 有行、`redis-cli TTL ppro8:tralert:4:<股>`≈300 → 改回 50000。
**DoD**：1分钟量达标才落库；置顶 TTL≈300；冷却生效；`bg_color/flash_color=yellow`。

---

## Step 5 — 预警2 急速波动（1分钟涨跌 ±0.7%，置顶5min + 涨红跌绿闪）

**要做什么**
```python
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
            rec.update({'last_price':last_px,'win_change_pct':round(chg,3),'direction':direction,
                        'pin_until':datetime.now()+timedelta(seconds=args.pin_secs),
                        'flash':True,'flash_color':('red' if direction=='up' else 'green'),
                        'thresholds':{'volat_pct':args.volat_pct,'window':args.volat_window}})
            emit(rec, int(args.pin_secs))
```
> 颜色约定：涨=red，跌=green。快频主循环加 `eval_volatility(now)`。
**如何验证**：`--volat-pct 0.05` 临时放宽 → 查 `alert_type=2`，涨的 `flash_color=red`、跌的 `green` → 改回 0.7。
**DoD**：1分钟涨跌绝对值达标才触发；方向与颜色一致；置顶 TTL≈300；冷却生效。

---

## Step 6 — 预警3 大单托盘（读 l2_order_book_tr 最新快照）

**要做什么**
```python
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
```
慢频主循环（与 `eval_crash` 同频）加 `eval_bid_support()`。
**如何验证**：`--bid-support-min 1` → 查 `alert_type=3`；`redis-cli KEYS "ppro8:tralert:3:*"` 中该股在条件消失后几秒消失 → 改回默认。
**DoD**：`bid12 > ask10 且 bid12 ≥ 1000` 才触发；条件持续续命、消失自动过期；非置顶无闪。

---

## Step 7 — 预警5 周期放量（5分钟 vs 过去3日同周期均量 × 2.5）

**要做什么**
建自聚合表：
```sql
CREATE TABLE IF NOT EXISTS market_data.vol_5m_tr (
    symbol TEXT NOT NULL, trade_date DATE NOT NULL,
    slot_time TIME NOT NULL, period_vol BIGINT NOT NULL, trade_count INT,
    PRIMARY KEY (symbol, trade_date, slot_time)
);
CREATE INDEX IF NOT EXISTS idx_vol5m_slot ON market_data.vol_5m_tr (symbol, slot_time, trade_date DESC);
```
独立线程按槽边界结算 + 判倍数：
```python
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
```
`main()` 起线程 `threading.Thread(target=eval_surge_loop, daemon=True, name='Surge').start()`。
> `AVG` 只取 `trade_date < 今天`，天然排除当日；用 `trade_date >=` 粗限回看范围（`vol_5m_tr` 里"存在的历史行"就是交易日）。冷启动**满 3 个交易日前基准为空、预警5 不触发，属预期**。
**如何验证**
```sql
SELECT symbol,slot_time,trade_date,period_vol FROM market_data.vol_5m_tr WHERE symbol='<股>' ORDER BY trade_date DESC, slot_time DESC LIMIT 20;
SELECT symbol,period_vol,base_avg_vol,surge_ratio FROM market_data.tr_alerts WHERE alert_type=5 ORDER BY triggered_at DESC LIMIT 10;
```
可手动插入某股某 `slot_time` 过去3天小量，再让当前槽放大，验证触发。
**DoD**：槽边界稳定落 `vol_5m_tr`；有历史后基准可算；`surge_ratio ≥ 2.5` 才触发；`bg_color=yellow` 无闪。

---

## Step 8 — 心跳 + 优雅退出 + 提交

**要做什么**
```python
def _heartbeat():
    while not _stop.is_set():
        _stop.wait(30)
        if not _stop.is_set(): logger.info("心跳: 触发累计 %s", dict(_stats))
```
`main()` 起心跳线程；退出时打印累计。提交：
```bash
python -m py_compile tr_alert_engine.py
git add tr_alert_engine.py docs/tr_alert_engine_dev.md
git commit -m "feat: 新增 tr_alert_engine 五合一预警引擎(暴跌/波动/托盘/爆量/周期放量), 落库 tr_alerts + Redis 存活态"
```
**如何验证**：运行 >30s 有心跳；Ctrl+C 无异常堆栈；`git status` 干净。
**DoD**：可优雅停止；已提交；`start_all.py` 未改（按需手动运行）。

**运行**
```bash
python tr_alert_engine.py --file TR.txt
```

---

## 失败回滚
全程新增独立文件（`tr_alert_engine.py`）、只读现有采集数据、只写 `tr_alerts` / `vol_5m_tr` 两张新表 + 自有 Redis key 前缀 `ppro8:tralert:*`，对现有系统零影响。任一步失败：
`git checkout -- tr_alert_engine.py` 或 `git checkout main && git branch -D feat/tr-alert-engine` 重来。Redis 残留态可 `redis-cli --scan --pattern "ppro8:tralert:*" | xargs redis-cli del` 清理。

## 注意点
- ⚠️ `DB_HOST` 必须指向 TR 各表实际所在库（`ohlc_snapshot_tr`/`l2_order_book_tr` 的写入库），别和本机查询库混。
- 前向记录：逐笔类(2/4/5)只统计启动后成交；启动后需先攒够窗口(60s)才可靠，前 1 分钟偏保守属正常。
- 预警5 依赖 `vol_5m_tr` 历史，**上线后需累积 ≥3 个交易日**才开始触发，前几日只积累不告警。
- 单位全程股数，阈值即 1000 / 50000（股），无手→股换算。
- 冷却 `cooldown-secs` 防同一(股,预警)刷屏；条件持续型(3/5)的"持续展示"靠 Redis TTL 续命，与落库冷却互不影响。
- 时间基准：逐笔用流里的 `ts`(hub 收到时刻)与 `time.time()` 同钟比较；`market-open-hour=14` 早于开盘不评估。
- L2 精度上限 = `l2_orderbook_writer` 的 `--book-interval` 采样间隔；预警3 是"托盘状态"判断，可容忍秒级采样。band(±3%/$5)内不足10档时，卖方总量按实际档数求和。
