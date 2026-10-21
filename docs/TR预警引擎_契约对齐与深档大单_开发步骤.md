# TR 预警引擎 · 契约对齐 + 深档大单检测 开发步骤

按 **MVP + 小步快跑 + Git 兜底** 组织。分两大块:先做 **Part A**(打磨 5 大预警,1 个分支,3 个 commit),验证通过后再做 **Part B**(新增深档大单检测,1 个分支,5 个 commit)。

---

## 背景

TR 预警数据契约(见 `TR五合一预警引擎.md` / 前端 `server-tr.js`)要求引擎写入:

- Redis 五大预警实时态 `ppro8:tralert:{1..5}:{symbol}`
- Postgres 契约表:`ohlc_snapshot_tr` / `last_price_tr` / `daily_summary_tr` / `l2_order_book_tr` / `bid_thick_alert_tr` / `volume_surge_alerts_tr` / `l2_active_orders_tr`

当前实际状态盘点:

| 契约要求 | 状态 |
|---|---|
| 5 大预警 Redis Hash | ✅ 已由 `tr_alert_engine.py` 覆盖,但有 3 处小偏差 |
| `l2_order_book_tr` / `ohlc_snapshot_tr` / `daily_summary_tr` / `last_price_tr` / `bid_thick_alert_tr` / `volume_surge_alerts_tr` | ✅ 已有落库进程 |
| `l2_active_orders_tr` 表结构 | ✅ 存在(由 `l2_alert_writer_hub.py --market tr` 建) |
| 需求四检测规则(depth≥6 & 挂单≥200 手 & ≥前 5 档均量 20 倍 & 置顶 5min) | ❌ 未落地,现有 `l2_alert_writer_hub` 用的是"整侧中位比",语义不符 |

本次改动目标:

1. **Part A**:让 5 大预警 Redis 字段 100% 与契约对齐(3 个小 commit)。
2. **Part B**:新建独立进程 `l2_deep_alert_tr.py`,实现需求四的深档大单检测,写 `l2_active_orders_tr`。

---

# Part A · `tr_alert_engine.py` 三处对齐

**目标**:5 大预警 100% 契约干净。共 3 个 commit,总改动 <15 行。

## 前置

```powershell
git checkout main
git pull
git status                    # 必须干净
git checkout -b fix/tr-alert-contract-align
```

失败任何一步 → `git reset --hard HEAD` 重来;整块作废 → `git checkout main; git branch -D fix/tr-alert-contract-align`。

---

## Step A1 — 预警 1 补 `pin_until`

### 要做什么

`tr_alert_engine.py` 的 `eval_crash()` 里,`rec.update({...})` 目前没写 `pin_until`。加一行,让前端能拿到置顶截止时间。

**代码修改**(定位 `def eval_crash():` 里 `for sym, last, prev, chg in rows:` 那段)

```python
    ttl = _pin_permanent_ttl()
    pin_until_dt = datetime.now() + timedelta(seconds=ttl)   # 新增
    for sym, last, prev, chg in rows:
        rec = _base_rec(sym, 1, '暴跌永久预警')
        rec.update({'last_price':last,'prev_close':prev,'change_pct':chg,
                    'pin_permanent':True,
                    'pin_until':pin_until_dt,                # 新增
                    'thresholds':{'crash_pct':args.crash_pct}})
        emit(rec, ttl, dedup=(sym not in _fired_crash))
        _fired_crash.add(sym)
```

### 如何验证

```powershell
python -m py_compile tr_alert_engine.py
# 用假数据触发一次(需 ohlc_snapshot_tr 里存在 change_pct <= -5 的行)
python tr_alert_engine.py --file TR.txt --crash-pct 0.01 --market-open-hour 0
# 另开一个窗口
python -c "import redis; r=redis.Redis(decode_responses=True); [print(k, r.hgetall(k)) for k in r.scan_iter('ppro8:tralert:1:*')]"
```

应该看到每个 key 里 `pin_until` 字段非空且格式为 `YYYY-MM-DD HH:MM:SS.ffffff`。

### DoD

- `py_compile` 通过。
- `HGETALL` 显示 `pin_until` 字符串非空且可 `datetime.fromisoformat` 解析。
- Postgres `market_data.tr_alerts` 新增行的 `pin_until` 列非 NULL。

### commit

```powershell
git add tr_alert_engine.py
git commit -m "fix(tr_alert): emit pin_until for crash alert (contract §一·1)"
```

---

## Step A2 — 预警 4 去掉多余 `flash_color`

### 要做什么

契约里预警 4 只需要 `flash + bg_color=yellow`,不定义 `flash_color`。当前 `eval_burst()` 多写了 `'flash_color':'yellow'`,删掉。

**代码修改**(`def eval_burst(now):` 里)

```python
            rec.update({'last_price':dq[-1][2],'win_volume':win_vol,
                        'pin_until':datetime.now()+timedelta(seconds=args.pin_secs),
                        'flash':True, 'bg_color':'yellow',        # 删掉 flash_color
                        'thresholds':{'vol_burst':args.vol_burst,'window':args.vol_window}})
```

### 如何验证

```powershell
python -m py_compile tr_alert_engine.py
python tr_alert_engine.py --file TR.txt --vol-burst 1 --market-open-hour 0    # 强触发
python -c "import redis; r=redis.Redis(decode_responses=True); [print(k, r.hgetall(k)) for k in r.scan_iter('ppro8:tralert:4:*')]"
```

Hash 里应该看到 `flash=True`、`bg_color=yellow`,**`flash_color` 字段为空**(不存在 key 或空串)。

### DoD

- 任何 `ppro8:tralert:4:*` key 都没有非空 `flash_color`。
- 前端 `render_style` 仍应命中 `flash_yellow`(优先级 2)。

### commit

```powershell
git add tr_alert_engine.py
git commit -m "fix(tr_alert): drop stray flash_color in burst alert (contract §一·4)"
```

---

## Step A3 — 预警 2/4 补 `change_pct` 兜底

### 要做什么

让前端在 TR 排名缓存缺该票时也能判方向。已有 `win_change_pct`,但契约里 Web 认的是 `change_pct`。给两个位置各加一行,复用已算好的数值。

**代码修改 1**:`eval_volatility()` 里

```python
            rec.update({'last_price':last_px,'win_change_pct':round(chg,3),
                        'change_pct':round(chg,3),                # 新增,前端兜底
                        'direction':direction,
                        'pin_until':datetime.now()+timedelta(seconds=args.pin_secs),
                        'flash':True,'flash_color':('red' if direction=='up' else 'green'),
                        'thresholds':{'volat_pct':args.volat_pct,'window':args.volat_window}})
```

**代码修改 2**:`eval_burst()` 里(如果窗内首末价可用就算一下)

```python
            if not dq: continue
            win_vol = sum(sz for ts,sz,_ in dq if ts >= b_start)
            if win_vol < args.vol_burst: continue
            # 新增:窗口首末价算 change_pct 兜底
            win_pxs = [px for ts,_,px in dq if ts >= b_start]
            chg_pct = None
            if len(win_pxs) >= 2 and win_pxs[0] > 0:
                chg_pct = round((win_pxs[-1] - win_pxs[0]) / win_pxs[0] * 100, 3)
            rec = _base_rec(sym, 4, '爆量脉冲预警')
            rec.update({'last_price':dq[-1][2],'win_volume':win_vol,
                        'change_pct':chg_pct,                     # 新增
                        'pin_until':datetime.now()+timedelta(seconds=args.pin_secs),
                        'flash':True, 'bg_color':'yellow',
                        'thresholds':{'vol_burst':args.vol_burst,'window':args.vol_window}})
```

### 如何验证

```powershell
python -m py_compile tr_alert_engine.py
python tr_alert_engine.py --file TR.txt --volat-pct 0.01 --vol-burst 1 --market-open-hour 0
python -c "import redis; r=redis.Redis(decode_responses=True); [print(k, r.hgetall(k).get('change_pct')) for k in list(r.scan_iter('ppro8:tralert:2:*'))+list(r.scan_iter('ppro8:tralert:4:*'))]"
```

### DoD

- 预警 2 每条 Hash 都有 `change_pct`(与 `win_change_pct` 相等)。
- 预警 4 至少有一部分条目 `change_pct` 非空(窗口只有 1 笔时会是空,允许)。

### commit + 收尾

```powershell
git add tr_alert_engine.py
git commit -m "feat(tr_alert): write change_pct fallback for volatility/burst (contract §一)"
git checkout main
git merge --ff-only fix/tr-alert-contract-align
git branch -d fix/tr-alert-contract-align
```

### Part A 总 DoD

5 大预警的 Redis Hash 与契约字段 100% 一致;前端 `render_style` 优先级判定不再受多余字段干扰。

---

# Part B · 新增 `l2_deep_alert_tr.py`(需求四)

**目标**:实现契约需求四规则 —— **档位 ≥6、挂单 ≥200 手、≥ 同向前 5 档均量的 20 倍**,写入 `market_data.l2_active_orders_tr`,置顶 5 min(靠 `last_seen` 时间+清理逻辑天然维持)。

**为什么单独一个进程**  
`l2_alert_writer_hub.py` 已在为 BL/HK 提供整侧中位比语义,改它会污染下游。新进程只服务 TR,数据源用 `market_data.l2_order_book_tr`(已在采),不碰 Redis L2 Hash,风险最低。

## 前置

```powershell
git checkout main
git pull
git status                    # 必须干净
git checkout -b feat/l2-deep-alert-tr
```

---

## Step B1 — 骨架:参数/连接/白名单/心跳,不写业务

### 要做什么

新建 `l2_deep_alert_tr.py`,只做:参数解析 → 白名单加载 → Redis/DB 连接自检 → 主循环空转打日志。风格照抄 `bid_thick_monitor.py` / `volume_surge_alerter.py`。

**要点**

- `psycopg2`(不用 psycopg3,和 `tr_alert_engine.py` 同栈)
- `--file TR.txt` 必填
- `--depth-min 6 --min-vol 200 --ratio 20.0`(契约默认,允许调)
- `--interval 1.0` 秒;`--freshness 5` 秒(`l2_order_book_tr` 快照不新鲜就跳过)
- `--miss-rounds 300`(约 5min,后续 B4 用)
- `--table market_data.l2_active_orders_tr`
- 不建表(表由 `l2_alert_writer_hub.py --market tr` 建过,列名一致);但要在启动时 `SELECT 1 FROM {table} LIMIT 1` 探活,不存在就报错退出并给出建表提示

**新建文件骨架**

```python
# f:\TradingPlatform\ppro8-feed-hub\l2_deep_alert_tr.py
"""
l2_deep_alert_tr.py — TR 深档大单检测(契约需求四)
纯读 market_data.l2_order_book_tr,判定 depth>=6 & vol>=200 & vol/avg(1..5)>=20,
UPSERT 到 market_data.l2_active_orders_tr。不改任何现有采集/告警。
依赖: pip install psycopg2-binary redis
"""
import os, sys, time, signal, logging, argparse, threading
from collections import defaultdict
from datetime import datetime
try:
    import psycopg2, psycopg2.extras
except ImportError:
    print("错误: pip install psycopg2-binary"); sys.exit(1)
try:
    import redis
except ImportError:
    redis = None  # 可选,只用来读心跳

p = argparse.ArgumentParser(description='TR 深档大单检测(契约需求四)')
p.add_argument('--file',        type=str,   required=True, help='TR 白名单 txt')
p.add_argument('--interval',    type=float, default=1.0,   help='评估间隔秒')
p.add_argument('--freshness',   type=float, default=5.0,   help='盘口快照新鲜度秒')
p.add_argument('--depth-min',   type=int,   default=6,     help='起始档位(含)')
p.add_argument('--depth-max',   type=int,   default=10,    help='最大档位(含)')
p.add_argument('--min-vol',     type=int,   default=200,   help='单档最小挂单量(手)')
p.add_argument('--ratio',       type=float, default=20.0,  help='深档量/前5档均量 阈值')
p.add_argument('--miss-rounds', type=int,   default=300,   help='连续N轮未见即删除(1轮≈interval)')
p.add_argument('--table',       type=str,   default='market_data.l2_active_orders_tr')
p.add_argument('--src-table',   type=str,   default='market_data.l2_order_book_tr')
p.add_argument('--market-open-hour', type=int, default=14, help='TR 本地开盘小时,早于此不评估')
p.add_argument('--redis-host',  type=str, default=os.getenv('REDIS_HOST','127.0.0.1'))
p.add_argument('--redis-port',  type=int, default=int(os.getenv('REDIS_PORT','6379')))
p.add_argument('--redis-password', type=str, default=os.getenv('REDIS_PASSWORD', None))
p.add_argument('--key-prefix',  type=str, default='ppro8')
args = p.parse_args()

DB_CONFIG = {'host': os.getenv('DB_HOST','localhost'), 'port': int(os.getenv('DB_PORT','5432')),
             'dbname': os.getenv('DB_NAME','ppro8_market_data'),
             'user': os.getenv('DB_USER','postgres'), 'password': os.getenv('DB_PASSWORD','postgres'),
             'connect_timeout': 10}

logging.basicConfig(level=logging.INFO, stream=sys.stdout,
    format='%(asctime)s [%(threadName)s] [%(levelname)s] %(message)s', datefmt='%Y-%m-%d %H:%M:%S')
logger = logging.getLogger('l2_deep_tr')
_stop = threading.Event()
def _sig(s,_f): logger.info("信号 %s,退出", signal.Signals(s).name); _stop.set()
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
    with conn.cursor() as c:
        c.execute(f"SELECT 1 FROM {args.table} LIMIT 1")
    conn.commit()
    logger.info("目标表就绪: %s", args.table)

def market_open() -> bool:
    return datetime.now().hour >= args.market_open_hour

def scan_once(symbols):
    # B2 里填充
    logger.info("scan tick (skeleton)  symbols=%d  open=%s", len(symbols), market_open())

def main():
    symbols = load_symbols()
    conn = get_db_conn()
    if conn is None: sys.exit(1)
    try:
        ensure_table_exists(conn)
    except Exception as e:
        logger.error("表 %s 不存在或不可查: %s", args.table, e)
        logger.error("请先运行: python l2_alert_writer_hub.py --file TR.txt --market tr  (只需跑一次建表)")
        sys.exit(1)
    logger.info("骨架启动,%.1fs 一轮", args.interval)
    while not _stop.is_set():
        t0 = time.monotonic()
        if market_open():
            try: scan_once(symbols)
            except Exception as e: logger.error("scan_once 异常: %s", e)
        _stop.wait(max(0.0, args.interval - (time.monotonic() - t0)))
    logger.info("已停止。")

if __name__ == '__main__':
    main()
```

### 如何验证

```powershell
python -m py_compile l2_deep_alert_tr.py
python l2_deep_alert_tr.py --file TR.txt --market-open-hour 0 --interval 2
```

终端应每 2 秒打印一行 `scan tick (skeleton)  symbols=N  open=True`,`Ctrl+C` 干净退出。

### DoD

- 编译通过、白名单加载正确、DB 连上、目标表可查。
- 表不存在时给出**明确的建表提示**并退出。
- 无实际业务动作。

### commit

```powershell
git add l2_deep_alert_tr.py
git commit -m "feat(l2_deep_tr): scaffold (args, redis/db init, whitelist, main loop)"
```

---

## Step B2 — 从 `l2_order_book_tr` 拉数据 + 计算深档比值(只打印,不落库)

### 要做什么

一次 SQL 拉出每 `symbol` 最近 `freshness` 秒内的最新快照,过滤 `level<=depth_max` 的 bid/ask 档;Python 端按 symbol/side 分组算 `avg(1..5)`,遍历 `depth_min..depth_max`,命中就 `log.warning` 打印。**先不写库**。

**新增/替换 `scan_once` 与辅助函数**

```python
FETCH_SQL_TMPL = """
WITH latest AS (
    SELECT symbol, MAX(snapshot_at) AS ts
    FROM {src}
    WHERE symbol = ANY(%s)
      AND snapshot_at >= NOW() - (%s || ' seconds')::interval
    GROUP BY symbol
)
SELECT b.symbol, b.side, b.level, b.price, b.volume
FROM {src} b JOIN latest l
  ON b.symbol=l.symbol AND b.snapshot_at=l.ts
WHERE b.side IN ('bid','ask') AND b.level <= %s
"""

def _fetch_books(symbols):
    conn = get_db_conn()
    if conn is None: return {}
    sql = FETCH_SQL_TMPL.format(src=args.src_table)
    try:
        with conn.cursor() as cur:
            cur.execute(sql, (symbols, str(int(args.freshness)), args.depth_max))
            rows = cur.fetchall()
        conn.commit()
    except Exception as e:
        logger.error("拉盘口失败: %s", e); conn.rollback(); return {}
    # {sym: {'bid':{lvl:(price,vol)}, 'ask':{lvl:(price,vol)}}}
    book = defaultdict(lambda: {'bid':{}, 'ask':{}})
    for sym, side, lvl, price, vol in rows:
        try:
            book[sym][side][int(lvl)] = (float(price or 0), float(vol or 0))
        except (TypeError, ValueError):
            continue
    return book

def _detect(book):
    """返回 list[dict]: {symbol,side,price,volume,depth,price_ratio,median_vol}"""
    out = []
    for sym, bk in book.items():
        for side in ('bid', 'ask'):
            lv = bk[side]
            top5 = [lv[i][1] for i in range(1, 6) if i in lv and lv[i][1] > 0]
            if len(top5) < 3:                # 前5档不完整,信号不可靠
                continue
            avg5 = sum(top5) / len(top5)
            if avg5 <= 0:
                continue
            for d in range(args.depth_min, args.depth_max + 1):
                if d not in lv:
                    continue
                price, vol = lv[d]
                if vol < args.min_vol or price <= 0:
                    continue
                ratio = vol / avg5
                if ratio < args.ratio:
                    continue
                out.append({'symbol':sym,'side':side,'price':price,'volume':int(vol),
                            'depth':d,'price_ratio':round(ratio,2),'median_vol':round(avg5,1)})
    return out

def scan_once(symbols):
    # 分批以防 ANY(%s) 参数过大
    all_hits = []
    for i in range(0, len(symbols), 300):
        chunk = symbols[i:i+300]
        book = _fetch_books(chunk)
        all_hits.extend(_detect(book))
    if all_hits:
        for h in all_hits[:20]:              # 先只打前 20,避免刷屏
            logger.warning("HIT %s %s d%d px=%s vol=%s ratio=%sx avg5=%s",
                           h['symbol'], h['side'], h['depth'], h['price'],
                           h['volume'], h['price_ratio'], h['median_vol'])
        logger.info("命中 %d 条(仅打印,未落库)", len(all_hits))
```

### 如何验证

```powershell
# 用宽松阈值确保能触发
python l2_deep_alert_tr.py --file TR.txt --market-open-hour 0 --ratio 1.5 --min-vol 1 --depth-min 3
```

终端应看到若干 `HIT SYMBOL side dN px=... vol=... ratio=...x avg5=...` 行。用契约默认阈值(20x/200 手/depth≥6)大概率**看不到**任何命中,这也是正常的 —— 说明规则确实"稀有信号"。

### DoD

- SQL 不报错,分批 300 只一批。
- 前 5 档不完整(<3 档有量)的票自动跳过。
- 宽松阈值下可见 `HIT` 输出;默认阈值下无输出也算通过(只要没异常)。
- 数据库连接无泄漏,`Ctrl+C` 干净退出。

### commit

```powershell
git add l2_deep_alert_tr.py
git commit -m "feat(l2_deep_tr): fetch books from l2_order_book_tr and detect deep alerts (print only)"
```

---

## Step B3 — 落库 UPSERT 到 `l2_active_orders_tr`(仍不做清理)

### 要做什么

在 `scan_once` 末尾把命中列表批量 UPSERT。冲突键与现有表 PK 一致:`(stock_code, alert_type, price)`,`alert_type` 存 `'bid'` / `'ask'`。同时维护**内存 `_active` 表**记录 `first_seen` 和 `alive_rounds`(不能依赖 DB,DB 只是持久化)。

**新增模块状态与函数**

```python
# ── 内存活跃表:key=(sym,side,price) -> {first_seen, alive_rounds, miss_rounds} ──
_active = {}
_active_lock = threading.Lock()

UPSERT_SQL = f"""
INSERT INTO {args.table} (
    stock_code, alert_type, price, volume, depth,
    price_ratio, median_vol, first_seen, last_seen,
    alive_rounds, trade_date
) VALUES %s
ON CONFLICT (stock_code, alert_type, price) DO UPDATE SET
    volume       = EXCLUDED.volume,
    depth        = EXCLUDED.depth,
    price_ratio  = EXCLUDED.price_ratio,
    median_vol   = EXCLUDED.median_vol,
    last_seen    = EXCLUDED.last_seen,
    alive_rounds = EXCLUDED.alive_rounds
"""

def _upsert(hits):
    if not hits: return
    now = datetime.now()
    rows = []
    with _active_lock:
        for h in hits:
            k = (h['symbol'], h['side'], h['price'])
            st = _active.get(k)
            if st is None:
                st = {'first_seen': now, 'alive_rounds': 1, 'miss_rounds': 0}
                _active[k] = st
            else:
                st['alive_rounds'] += 1
                st['miss_rounds']  = 0
            rows.append((h['symbol'], h['side'], h['price'], h['volume'], h['depth'],
                         h['price_ratio'], h['median_vol'],
                         st['first_seen'], now, st['alive_rounds']))
    conn = get_db_conn()
    if conn is None: return
    try:
        with conn.cursor() as c:
            psycopg2.extras.execute_values(c, UPSERT_SQL, rows,
                template="(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,CURRENT_DATE)",
                page_size=500)
        conn.commit()
        logger.info("UPSERT %d 条", len(rows))
    except Exception as e:
        logger.error("UPSERT 失败: %s", e); conn.rollback()
```

在 `scan_once` 末尾把 `_upsert(all_hits)` 接上,并把 B2 里的 log.warning 循环保留,方便观察。

### 如何验证

```powershell
python l2_deep_alert_tr.py --file TR.txt --market-open-hour 0 --ratio 1.5 --min-vol 1 --depth-min 3
```

另开一个终端:

```powershell
psql "host=localhost dbname=ppro8_market_data user=postgres" -c "SELECT stock_code,alert_type,depth,volume,price_ratio,alive_rounds,first_seen,last_seen FROM market_data.l2_active_orders_tr WHERE trade_date=CURRENT_DATE ORDER BY price_ratio DESC LIMIT 20;"
```

应看到:

- `price_ratio` 降序排列。
- 同一 `(stock_code,alert_type,price)` 反复命中时 `alive_rounds` 递增、`first_seen` 不变、`last_seen` 递增。

### DoD

- 表里出现 TR 白名单的深档大单行(宽松阈值下)。
- 冲突 UPSERT 正常,`alive_rounds` 每次 +1。
- `first_seen` 一旦写入不会被覆盖。

### commit

```powershell
git add l2_deep_alert_tr.py
git commit -m "feat(l2_deep_tr): upsert hits into l2_active_orders_tr with alive_rounds"
```

---

## Step B4 — 消失清理:连续 `miss-rounds` 轮未见 → DELETE

### 要做什么

每轮扫完,凡是本轮**没进 `hits`** 的 `_active` key,`miss_rounds += 1`;超过 `args.miss_rounds` 就从 `_active` 移除,并从 DB DELETE。契约"置顶 5min"由 `interval=1.0s + miss-rounds=300` 天然达成(命中一次后不再出现 → 300s 后清除)。

**修改 `scan_once`(在 `_upsert(all_hits)` 之后追加)**

```python
def _prune(hit_keys):
    """扫完后,对不在 hit_keys 的 key +1 miss;超过阈值就删除并出库。"""
    now = datetime.now()
    to_delete = []
    with _active_lock:
        for k, st in list(_active.items()):
            if k in hit_keys:
                continue
            st['miss_rounds'] += 1
            if st['miss_rounds'] >= args.miss_rounds:
                to_delete.append(k)
                _active.pop(k, None)
    if not to_delete: return
    conn = get_db_conn()
    if conn is None: return
    syms   = [k[0] for k in to_delete]
    sides  = [k[1] for k in to_delete]
    prices = [k[2] for k in to_delete]
    try:
        with conn.cursor() as c:
            c.execute(f"""
                DELETE FROM {args.table}
                WHERE trade_date = CURRENT_DATE
                  AND (stock_code, alert_type, price) IN (
                      SELECT s, d, p
                      FROM unnest(%s::text[], %s::text[], %s::numeric[]) AS t(s,d,p)
                  )
            """, (syms, sides, prices))
        conn.commit()
        logger.info("清理 %d 条(miss>=%d)", len(to_delete), args.miss_rounds)
    except Exception as e:
        logger.error("清理失败: %s", e); conn.rollback()
```

在 `scan_once` 里:

```python
    _upsert(all_hits)
    hit_keys = {(h['symbol'], h['side'], h['price']) for h in all_hits}
    _prune(hit_keys)
```

### 如何验证

```powershell
# miss-rounds 调小到 5,间隔 1s → 5 秒后未再命中自动清理
python l2_deep_alert_tr.py --file TR.txt --market-open-hour 0 --ratio 1.5 --min-vol 1 --depth-min 3 --miss-rounds 5 --interval 1
```

连续观察 psql:

```powershell
psql "host=localhost dbname=ppro8_market_data user=postgres" -c "SELECT COUNT(*) FROM market_data.l2_active_orders_tr WHERE trade_date=CURRENT_DATE"
```

让程序跑 30 秒,再手动屏蔽一批 TR 白名单(临时把 TR.txt 减小重启),表内该批股票应在 ~5 秒后从 DB 消失。

### DoD

- 停止发出的深档大单,在 `miss-rounds × interval` 秒后从 DB 表消失。
- 仍在命中的行 `miss_rounds` 被重置为 0(通过反复观察 `alive_rounds` 持续递增可确认)。
- 无异常、无泄漏。

### commit

```powershell
git add l2_deep_alert_tr.py
git commit -m "feat(l2_deep_tr): prune stale hits after miss-rounds threshold"
```

---

## Step B5 — 生产参数联调 & 自检

### 要做什么

1. 恢复契约默认参数(`--ratio 20 --min-vol 200 --depth-min 6 --miss-rounds 300`)跑一小段观察生产环境命中率。
2. 加入 30s 心跳日志,方便运维判断是否活着。
3. 更新 `PROJECT_PROGRAMS说明.md` 增加一节(可选,如果团队维护该文档)。

**代码补丁 — 心跳线程**

```python
_stats = defaultdict(int)

def _heartbeat():
    while not _stop.is_set():
        _stop.wait(30)
        if _stop.is_set(): break
        with _active_lock:
            active_n = len(_active)
        logger.info("心跳: active=%d  cumulative=%s", active_n, dict(_stats))

# main() 里表验证之后:
threading.Thread(target=_heartbeat, daemon=True, name='HB').start()
```

同时在 `_upsert` 内 `_stats['upsert'] += len(rows)`;`_prune` 内 `_stats['prune'] += len(to_delete)`。

### 如何验证

```powershell
# 契约默认阈值,连跑 5 分钟
python l2_deep_alert_tr.py --file TR.txt
```

观察日志:

- 每 30s 一行心跳。
- 是否有 `HIT` / `UPSERT`(取决于当日盘面,可能是 0,不算失败)。
- 用 `Ctrl+C` 应 <1s 干净退出。

再验证与已有系统隔离:

```powershell
# BL 端不应有任何变化
psql "host=localhost dbname=ppro8_market_data user=postgres" -c "SELECT COUNT(*) FROM market_data.l2_active_orders_bl"
```

数字应与启动本进程前一致(本进程绝不写 `_bl` 表)。

### DoD

- 默认阈值下不崩、心跳正常。
- `l2_active_orders_bl` 表未被本进程影响。
- 手动降低阈值后能稳定观察到"进入 → alive_rounds 累加 → 消失 → 5min 后删除"完整生命周期。

### commit + 收尾

```powershell
git add l2_deep_alert_tr.py
git commit -m "feat(l2_deep_tr): add heartbeat and stats counters"
git checkout main
git merge --ff-only feat/l2-deep-alert-tr
git branch -d feat/l2-deep-alert-tr
```

---

# 交付后运维

## 日常启动清单

在原 TR 采集链路基础上追加最后一行:

```powershell
python ppro8_feed_hub.py --file BL.txt --file TR.txt
python ppro8_last_price_writer.py --file TR.txt
python ohlc_writer_hub.py --file TR.txt
python l2_orderbook_writer.py --file TR.txt --table-raw market_data.l2_raw_quotes_tr --table-book market_data.l2_order_book_tr
python bid_thick_monitor.py --file TR.txt
python volume_surge_alerter.py --file TR.txt
python tr_alert_engine.py --file TR.txt
python l2_deep_alert_tr.py --file TR.txt        # ← 本次新增
```

## 回滚策略

本次改动完全隔离:

- Part A 只碰 `tr_alert_engine.py`,`git revert <commit>` 即可回滚。
- Part B 是新文件,不启动它就等于不存在;完全废弃则 `git rm l2_deep_alert_tr.py`。

## 总时间预算

- **Part A**:30 分钟(含验证)
- **Part B**:2~3 小时(骨架 → 拉数据 → 落库 → 清理 → 联调)
