# 一分钟 K 线回撤指标落库 开发计划

## 背景与目标

将 `vol_down_alert_tr.py` 从「放量下跌大振幅告警器」改造为「一分钟 bar 回撤指标落库器」：

- 脚本**只落库满足筛选条件的 bar**：`成交量 > 100` 且 `回撤 > 1/3`。
- 方向双向：向上（阳线）用上影回撤，向下（阴线）用下影回撤。
- **取代**现有「放量下跌大振幅」检测逻辑。
- 前端在此结果上再做细筛（N、方向、回撤阈值等），本次不涉及前端改动。

### 判定规则（相对振幅 h-l，双向）

| 方向 | 前提 | 回撤量 | 回撤比 retrace | 落库条件 |
|------|------|--------|----------------|----------|
| `up`   | `c > o` | 上影 `high - close` | `(high - close) / (high - low)` | `volume > 100` 且 `retrace > 1/3` |
| `down` | `c < o` | 下影 `close - low`  | `(close - low) / (high - low)`  | `volume > 100` 且 `retrace > 1/3` |
| 跳过   | `c == o` | 平盘无方向 | — | — |

### 改动范围（文件清单）

| 文件 | 改动 |
|------|------|
| `vol_down_alert_tr.py` | 唯一改动文件。表结构、计算函数、落库、扫描循环 |
| `tos_bar_feed.py` | **不改动**（OHLC 已足够） |
| 前端 | **本次不改动**（后续独立步骤） |

### 落库范围

对每只白名单股票遍历**所有已关账 bar**，只落满足 `volume > 100 且 retrace > 1/3` 的那部分；主键 `(symbol, trade_date, bar_time)` + 内存 `_alerted` 保证幂等。

---

## 开发前准备

确保工作区干净：

```bash
git status
git checkout -b feat/retrace-indicator
```

> 每个 Step 失败时果断回退：`git checkout -- vol_down_alert_tr.py`，重写再试；彻底失败则 `git reset --hard HEAD`。

---

## Step 1: 表结构迁移（新增 direction / retrace_pct 两列）

### 要做什么

在 `CREATE_SQL` 中新增 `direction`、`retrace_pct` 两列；新增幂等 `ALTER_SQL`（`ADD COLUMN IF NOT EXISTS`）；让 `ensure_table_exists` 执行 `ALTER_SQL`。`amp_pct` 列保留（历史兼容），新逻辑不再写入。

### 代码片段（修改 `vol_down_alert_tr.py`）

`CREATE_SQL` 改为：

```python
CREATE_SQL = """
CREATE SCHEMA IF NOT EXISTS market_data;
CREATE TABLE IF NOT EXISTS market_data.vol_down_alert_tr (
    symbol TEXT NOT NULL,
    trade_date DATE NOT NULL,
    bar_time TIMESTAMPTZ NOT NULL,
    direction TEXT,
    open NUMERIC, high NUMERIC, low NUMERIC, close NUMERIC,
    volume BIGINT, bar_range NUMERIC, amp_pct NUMERIC, retrace_pct NUMERIC, chg_pct NUMERIC,
    detected_at TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (symbol, trade_date, bar_time)
);
"""
```

在 `MIGRATE_SQL` 之后新增 `ALTER_SQL`：

```python
# 新增列(幂等): 方向与回撤比
ALTER_SQL = """
ALTER TABLE market_data.vol_down_alert_tr ADD COLUMN IF NOT EXISTS direction TEXT;
ALTER TABLE market_data.vol_down_alert_tr ADD COLUMN IF NOT EXISTS retrace_pct NUMERIC;
"""
```

`ensure_table_exists` 改为：

```python
def ensure_table_exists(conn):
    with conn.cursor() as c:
        c.execute(CREATE_SQL)
        c.execute(MIGRATE_SQL)
        c.execute(ALTER_SQL)
    conn.commit()
    logger.info("目标表就绪: market_data.vol_down_alert_tr")
```

### 如何验证

```bash
python vol_down_alert_tr.py --file TR.txt --market-open-hour 0 --interval 5.0
```

另开终端确认两列已存在：

```bash
python -c "
import psycopg2
c = psycopg2.connect(host='localhost', dbname='ppro8_market_data', user='postgres', password='postgres')
with c.cursor() as cur:
    cur.execute(\"SELECT column_name FROM information_schema.columns WHERE table_schema='market_data' AND table_name='vol_down_alert_tr' AND column_name IN ('direction','retrace_pct') ORDER BY column_name\")
    print([r[0] for r in cur.fetchall()])
c.close()
"
```

预期输出：`['direction', 'retrace_pct']`。

### DoD（完成定义）

1. 脚本启动不报错，输出「目标表就绪」。
2. `information_schema.columns` 中 `direction`、`retrace_pct` 两列存在。
3. 重复执行脚本，`ALTER` 幂等无报错。

### Git 提交

```bash
git add vol_down_alert_tr.py
git commit -m "feat: Step 1 - 新增 direction/retrace_pct 两列并幂等迁移"
```

---

## Step 2: 核心计算函数改造（_detect_latest → _compute）

### 要做什么

把 `_detect_latest` 改造为 `_compute`：新增「成交量 > 100」与「回撤 > 1/3」两个筛选条件，双向计算 `direction` + `retrace_pct`。

### 代码片段（替换 `_detect_latest` 函数整体）

```python
def _compute(bar):
    """对一根已关账bar判定: 成交量>阈值 且 回撤>阈值, 命中返回方向与回撤指标。"""
    if bar is None or bar.get('synthetic'):
        return None
    o, h, l, c, v = bar['open'], bar['high'], bar['low'], bar['close'], bar['volume']
    if o is None or o <= 0 or h is None or l is None or c is None:
        return None
    if v <= args.min_vol:                    # 条件1 成交量 > 阈值(默认100)
        return None
    rng = h - l
    if rng <= 0:
        return None
    if c > o:
        direction = 'up'
        retrace = (h - c) / rng              # 上影回撤
    elif c < o:
        direction = 'down'
        retrace = (c - l) / rng              # 下影回撤
    else:
        return None                          # 平盘无方向
    if retrace <= args.retrace_ratio:        # 条件2 回撤 > 1/3(默认0.333)
        return None
    return {
        'symbol': bar['symbol'], 'trade_date': bar['trade_date'], 'bar_time': bar['bar_time'],
        'direction': direction,
        'open': o, 'high': h, 'low': l, 'close': c, 'volume': v,
        'range': round(rng, 6),
        'retrace_pct': round(retrace * 100, 3),
        'chg_pct': round((c - o) / o * 100, 3)
    }
```

### 如何验证（纯函数单测）

```bash
python -c "
from vol_down_alert_tr import _compute, args
from datetime import datetime, date
args.min_vol = 100
args.retrace_ratio = 0.333

def bar(o,h,l,c,v):
    return {'symbol':'TEST','trade_date':date.today(),'bar_time':datetime.now(),
            'open':o,'high':h,'low':l,'close':c,'volume':v,'synthetic':False}

up   = _compute(bar(100, 108, 95, 103, 500))   # 阳线: 上影=5, 振幅=13 → 38.46% > 33.3% 命中
down = _compute(bar(100, 108, 95, 97, 500))    # 阴线: 下影=2, 振幅=13 → 15.38% < 33.3% 跳过
lowv = _compute(bar(100, 108, 95, 103, 50))    # 成交量<=100 → 跳过
flat = _compute(bar(100, 105, 95, 100, 500))   # 平盘 → 跳过

assert up is not None and up['direction'] == 'up' and abs(up['retrace_pct'] - 38.462) < 0.01
assert down is None and lowv is None and flat is None
print('OK: up=%s/%s  down=%s lowv=%s flat=%s' % (up['direction'], up['retrace_pct'], down, lowv, flat))
"
```

### DoD（完成定义）

1. `volume > 100` 且 `retrace > 1/3` 的阳线返回 `up` + `retrace_pct=(h-c)/(h-l)*100`。
2. `volume > 100` 且 `retrace > 1/3` 的阴线返回 `down` + `retrace_pct=(c-l)/(h-l)*100`。
3. 成交量 ≤ 阈值、回撤 ≤ 1/3、平盘均返回 `None`。

### Git 提交

```bash
git add vol_down_alert_tr.py
git commit -m "feat: Step 2 - _compute 按成交量>阈值且回撤>1/3双向判定"
```

---

## Step 3: 落库语句与 _insert 改造（新列 + 幂等 upsert + 告警日志）

### 要做什么

- `INSERT_SQL` 增加 `direction`、`retrace_pct` 两列，去掉不再写入的 `amp_pct`。
- `_insert` 的 `values` 元组带上新字段。
- 命中即告警，保留 `HIT` 日志（现在是有意义的命中，不再全量）。

### 代码片段（修改 `INSERT_SQL` 与 `_insert`）

`INSERT_SQL` 改为：

```python
INSERT_SQL = """
INSERT INTO market_data.vol_down_alert_tr (
    symbol, trade_date, bar_time, direction, open, high, low, close,
    volume, bar_range, retrace_pct, chg_pct
) VALUES %s
ON CONFLICT (symbol, trade_date, bar_time) DO NOTHING
"""
```

`_insert` 改为：

```python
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
        (h['symbol'], h['trade_date'], h['bar_time'], h['direction'],
         h['open'], h['high'], h['low'], h['close'], h['volume'],
         h['range'], h['retrace_pct'], h['chg_pct'])
        for h in new_hits
    ]

    conn = get_db_conn()
    if conn is None:
        return
    try:
        with conn.cursor() as cur:
            psycopg2.extras.execute_values(cur, INSERT_SQL, values, page_size=100)
        conn.commit()

        for h in new_hits:
            _stats['alerts'] += 1
            logger.warning("HIT %s | date=%s time=%s | %s | vol=%s 回撤%.2f%% 跌幅%.2f%%",
                           h['symbol'], h['trade_date'], h['bar_time'], h['direction'],
                           h['volume'], h['retrace_pct'], h['chg_pct'])
    except Exception as e:
        logger.error("写入指标失败: %s", e)
        conn.rollback()
        with _alerted_lock:
            for h in new_hits:
                key = (h['symbol'], h['trade_date'], h['bar_time'])
                _alerted.discard(key)
```

### 如何验证

```bash
python -c "
from vol_down_alert_tr import _insert
from datetime import datetime, date
hit = {'symbol':'TEST_RT','trade_date':date.today(),'bar_time':datetime.now(),
       'direction':'up','open':100,'high':108,'low':95,'close':103,'volume':500,
       'range':13.0,'retrace_pct':38.462,'chg_pct':3.0}
_insert([hit])
_insert([hit])   # 重复调用验证幂等
print('done')
"
```

查库确认字段已写入：

```bash
python -c "
import psycopg2
c = psycopg2.connect(host='localhost', dbname='ppro8_market_data', user='postgres', password='postgres')
with c.cursor() as cur:
    cur.execute(\"SELECT symbol, direction, retrace_pct, volume FROM market_data.vol_down_alert_tr WHERE symbol='TEST_RT'\")
    print(cur.fetchall())
c.close()
"
```

### DoD（完成定义）

1. 新记录带 `direction`、`retrace_pct` 值。
2. 重复调用 `_insert([hit])` 不产生重复行（`ON CONFLICT` 兜底）。
3. 命中时打印 `HIT ... 回撤xx%` 告警日志。

### Git 提交

```bash
git add vol_down_alert_tr.py
git commit -m "feat: Step 3 - 落库新增 direction/retrace_pct, 幂等 upsert 并告警"
```

---

## Step 4: 扫描循环筛选化 + 参数调整

### 要做什么

- `scan_once` 从 `latest_bar`（最新一根）改为 `get_closed_bars`（遍历全量已关账 bar 筛选）。
- `--min-vol` 默认值改为 `100`；新增 `--retrace-ratio` 默认 `0.333`；删除 `--amp-ratio`。
- 更新 `argparse` 描述文案与 `main` 启动日志。

### 代码片段

`scan_once` 改为：

```python
def scan_once(symbols):
    _feed.poll()
    hits = []
    for sym in symbols:
        for bar in _feed.get_closed_bars(sym):
            hit = _compute(bar)
            if hit:
                hits.append(hit)
    _insert(hits)
```

参数定义（顶部 argparse）改为：

```python
p.add_argument('--min-vol', type=int, default=100, help='最小成交量(命中需大于该值)')
p.add_argument('--retrace-ratio', type=float, default=0.333, help='回撤比阈值(相对振幅, 默认1/3)')
```

（删除原 `--min-vol`、`--amp-ratio` 两行。）

更新描述文案：

```python
p = argparse.ArgumentParser(description='一分钟K线回撤指标落库(成交量>阈值 且 回撤>1/3)')
```

更新 `main` 启动日志：

```python
logger.info("启动: min_vol=%d retrace_ratio=%.3f  %.1fs 一轮 (数据源 ppro8:tos)",
            args.min_vol, args.retrace_ratio, args.interval)
```

### 如何验证

```bash
# 用 market-open-hour 0 强制运行, 观察命中与落库
python vol_down_alert_tr.py --file TR.txt --market-open-hour 0 --interval 5.0
```

观察日志：命中时打印 `HIT ... 回撤xx%`；查库确认只有满足条件的行：

```bash
python -c "
import psycopg2
c = psycopg2.connect(host='localhost', dbname='ppro8_market_data', user='postgres', password='postgres')
with c.cursor() as cur:
    cur.execute('SELECT count(*) FROM market_data.vol_down_alert_tr WHERE volume <= 100 OR retrace_pct <= 33.333')
    print('不符合条件的行数(应为0):', cur.fetchone()[0])
    cur.execute(\"SELECT symbol, bar_time, direction, retrace_pct, volume FROM market_data.vol_down_alert_tr ORDER BY bar_time DESC LIMIT 5\")
    for r in cur.fetchall(): print(r)
c.close()
"
```

### DoD（完成定义）

1. 脚本启动不再报 `args.amp_ratio` 相关错误。
2. `scan_once` 遍历全部已关账 bar 并筛选，只有 `volume > 100 且 retrace > 1/3` 的行落库。
3. 表中 `direction` 只出现 `up` / `down`，`retrace_pct` 在 `(33.333, 100]` 区间。
4. 前端可用 SQL 按 `volume > N`、`direction`、`retrace_pct > 阈值` 再做细筛。

### Git 提交

```bash
git add vol_down_alert_tr.py
git commit -m "feat: Step 4 - 扫描循环筛选落库并调整参数"
```

---

## 后续（本次不实现）

- 前端读取 `market_data.vol_down_alert_tr`，按用户设置的 `N`、方向、回撤阈值做细筛展示。
- 如需控制数据量，可对旧数据做保留天数清理。
