# 一分钟 K 线长影线形态检测 (kline_pin_alert_tr.py) 开发计划

本文档基于 `docs/一分钟K线长影线形态检测.md` 中的设计方案，按照 MVP (最小可行产品) 原则和小步快跑策略，拆解为 4 个独立的开发步骤。每个步骤都包含明确的目标、代码片段、验证方法和完成标准。

**开发前准备：**
确保工作区处于干净状态。
```bash
git checkout -b feat/kline-pin-alert
```

---

## Step 1: 骨架搭建与数据库表初始化

### 要做什么
创建 `kline_pin_alert_tr.py` 文件，实现程序的 CLI 参数解析、日志配置、PostgreSQL 数据库连接，以及目标表 `market_data.kline_pin_alert_tr` 的创建（包括处理 `--truncate-on-start` 逻辑）。

### 代码片段 (`kline_pin_alert_tr.py` 初始化)
```python
import os, sys, time, signal, logging, argparse, threading
from datetime import datetime, date
try:
    import psycopg2, psycopg2.extras
except ImportError:
    print("错误: pip install psycopg2-binary"); sys.exit(1)

# [此处插入文档中的 argparse 解析代码 (p.add_argument...)]
# [此处插入 DB_CONFIG 和 logging 配置代码]

_conn=None; _db_lock=threading.Lock()
def get_db_conn():
    # [此处插入 get_db_conn 逻辑]

def ensure_table_exists(conn):
    # [此处插入 CREATE SCHEMA 和 CREATE TABLE 逻辑]

def clear_table(conn):
    # [此处插入 TRUNCATE / DELETE 逻辑]

def main():
    conn = get_db_conn()
    if conn is None: sys.exit(1)
    try:
        ensure_table_exists(conn)
    except Exception as e:
        logger.error("建表失败: %s", e); sys.exit(1)
    
    if args.truncate_on_start:
        clear_table(conn)
        
    logger.info("Step 1 骨架搭建完成。")

if __name__ == '__main__':
    main()
```

### 如何验证
运行脚本，检查是否能成功连接数据库并建表。
```bash
# 假设 TR.txt 已存在 (可以临时创建一个空的)
echo "PASEU.TR" > TR.txt
python kline_pin_alert_tr.py --file TR.txt --truncate-on-start
```

### DoD (完成定义)
1. 脚本无语法错误运行并正常退出。
2. 控制台输出 "DB 连接成功" 和 "目标表就绪" 等日志。
3. 通过 psql 或 pgAdmin 检查 `market_data.kline_pin_alert_tr` 表和相关索引已被成功创建。

### Git 提交
```bash
git add kline_pin_alert_tr.py
git commit -m "feat: Step 1 - 添加 kline_pin_alert_tr 骨架与数据库建表逻辑"
```

---

## Step 2: 核心检测逻辑 (`_detect_one`) 的纯函数实现

### 要做什么
在不涉及数据库读取的情况下，实现核心的形态判断算法 `_detect_one(sym, bars)`。这是一个纯函数，便于输入 mock 数据进行单元测试，验证“长影线”和“倍数”的数学逻辑是否正确。

### 代码片段 (追加到 `kline_pin_alert_tr.py`)
```python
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
```

### 如何验证
编写一个单行 Python 验证命令，传入 mock 数据：
```bash
python -c "
from kline_pin_alert_tr import _detect_one, args
from datetime import datetime
args.min_range = 0; args.min_baseline = 1; args.range_mult = 2.0; args.shadow_ratio = 0.7
# Mock 前一根 (range=10), 当前根 (range=20, 下影线=16, 实体=4)
bars = [
    {'synthetic': False, 'high': 110, 'low': 100}, 
    {'trade_date': '2026-08-04', 'bar_time': datetime.now(), 'synthetic': False, 'open': 120, 'close': 116, 'high': 120, 'low': 100}
]
res = _detect_one('TEST', bars)
print('检测结果:', res['pin_type'] if res else '未命中')
assert res and res['pin_type'] == 'hammer', '逻辑验证失败'
"
```

### DoD (完成定义)
1. 单元验证命令成功打印 `检测结果: hammer` 并且没有抛出 AssertionError。
2. 修改不同 mock 参数（例如缩小 range，或把实体拉长），验证函数能正确返回 `None`。

### Git 提交
```bash
git add kline_pin_alert_tr.py
git commit -m "feat: Step 2 - 实现并验证长影线形态检测纯函数 _detect_one"
```

---

## Step 3: 数据读取与写入集成 (`_fetch_bars` & `_insert`)

### 要做什么
完成与 PostgreSQL 的交互。实现 `_fetch_bars` 从源表 (`market_data.minute_bars`) 拉取 K 线数据；实现 `_insert` 将命中的形态落库到目标表，并利用 `ON CONFLICT DO NOTHING` 实现幂等性。

### 代码片段 (追加/修改 `kline_pin_alert_tr.py`)
```python
from collections import defaultdict
import psycopg2.extras

# [此处插入 FETCH_SQL_TMPL 和 INSERT_SQL 模板字符串]
_alerted = set()
_alerted_lock = threading.Lock()
_stats = defaultdict(int)

def _fetch_bars(symbols, today):
    # [此处插入 _fetch_bars 的数据库查询与组装字典逻辑]

def _insert(hits):
    # [此处插入 _insert 落库逻辑，并打印醒目告警 logger.warning]
```

### 如何验证
使用 `python -c` 构造一组 mock 的 hit 数据并调用 `_insert`，观察数据库是否有数据插入。
```bash
python -c "
from kline_pin_alert_tr import _insert, args
from datetime import datetime, date
args.table = 'market_data.kline_pin_alert_tr'
hit = {'symbol': 'TEST', 'trade_date': date.today(), 'bar_time': datetime.now(),
       'pin_type': 'hammer', 'open': 120, 'high': 120, 'low': 100, 'close': 116, 'volume': 1000,
       'range': 20, 'body': 4, 'upper_shadow': 0, 'lower_shadow': 16,
       'body_ratio': 0.2, 'upper_ratio': 0, 'lower_ratio': 0.8, 'range_mult': 2.5, 'avg_prev_range': 8}
_insert([hit])
# 再次调用验证幂等性，不应该报错
_insert([hit])
"
```

### DoD (完成定义)
1. `_insert` 成功执行不报错。
2. 控制台输出了格式化的 `logger.warning` 告警信息。
3. 数据库 `market_data.kline_pin_alert_tr` 表中成功出现 1 条测试数据，且第二次执行未产生重复数据。

### Git 提交
```bash
git add kline_pin_alert_tr.py
git commit -m "feat: Step 3 - 实现 K 线拉取与告警幂等写入逻辑"
```

---

## Step 4: 主循环调度与心跳机制 (串联全流程)

### 要做什么
实现 `scan_once` 批处理逻辑、白名单加载 `load_symbols`，以及 `main()` 中的轮询主循环。确保程序能作为常驻进程运行，支持信号捕获退出，并定时输出心跳日志。

### 代码片段 (追加/修改 `kline_pin_alert_tr.py`)
```python
def load_symbols():
    # [此处插入解析 txt 白名单的逻辑，支持多种编码]

def market_open() -> bool:
    return datetime.now().hour >= args.market_open_hour

def _heartbeat():
    # [此处插入后台心跳线程逻辑]

def scan_once(symbols):
    # [此处插入按批次 fetch -> detect -> insert 的主逻辑]

# 更新 main() 函数，加入轮询循环
def main():
    # ... 前面的建表逻辑 ...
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
```

### 如何验证
完整运行脚本。
```bash
# 为了在非交易时间测试，可以覆盖 market_open_hour
python kline_pin_alert_tr.py --file TR.txt --market-open-hour 0 --interval 5.0
```
观察运行 15 秒后，按 `Ctrl+C` 退出。

### DoD (完成定义)
1. 程序成功启动，加载白名单并输出股票数量。
2. 间隔指定时间（5秒）循环执行，且不崩溃。
3. 能看到后台的心跳日志输出。
4. 按 `Ctrl+C` 后，捕获信号并打印 "已停止" 后优雅退出进程。

### Git 提交
```bash
git add kline_pin_alert_tr.py
git commit -m "feat: Step 4 - 实现主循环、批处理与心跳，完成常驻进程集成"
```