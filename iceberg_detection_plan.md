# MVP 实施计划：冰山订单（同股数高频交易）检测机制

## 项目背景
当前 `active_trading_detector.py` 仅能检测时间窗口内的总交易次数。本计划旨在升级检测算法，实现“**在指定时间窗口内（如2秒），出现同一股数（如100股）交易超过N次**”的冰山/拆单检测功能。

严格遵循 MVP（最小可行产品）与 Stage-Gate 分阶段验证原则。

---

## Stage 1: 内存数据结构的二维化升级

### 要做什么
将内存状态缓存从单维度的 `deque([ts1, ts2])` 升级为双维度的 `deque([(ts1, size1), (ts2, size2)])`，使其具备股数感知能力。

### 修改文件
`active_trading_detector.py`

### 核心代码变更
1. **修改类型注释 (可选但推荐)**:
   ```python
   # Line 160 附近
   _trade_times: dict = {}        # symbol -> deque[(float, int)] (成交时刻, 股数)
   ```

2. **修改 Redis 解析逻辑 (`_poll_tos_batch`)**:
   ```python
   # Line 188-195 附近
   for entry_id, fields in entries:
       try:
           ts = float(fields.get('ts', 0) or 0)
           # 新增解析 size
           size = int(fields.get('size', 0) or 0) 
       except (ValueError, TypeError):
           continue
       if ts <= 0 or size <= 0:
           continue
       # 存入元组
       _trade_times[sym].append((ts, size))
   ```

3. **同步修改清理逻辑 (`_prune_and_count`)**:
   ```python
   # Line 208-210 附近，适配元组结构
   while times and times[0][0] < cutoff: # 注意这里是 [0][0] 获取 ts
       times.popleft()
   ```

### 如何验证
1. 提交前，添加临时打印日志：`print(f"[{sym}] window data: {list(times)}")`。
2. 运行命令：`python active_trading_detector.py --file BL.txt --window-secs 10`
3. 观察终端输出。

### DoD (完成定义)
- 程序运行不报错。
- 能够从 Redis 正常消费数据。
- 临时日志中打印出的 `deque` 元素明确显示为 `(时间戳, 股数)` 的元组格式。

---

## Stage 2: 引入按股数分组统计算法

### 要做什么
重构 `_prune_and_count` 的返回值和统计算法。不再返回简单的总次数，而是返回该股票在窗口内**同一股数出现的最大频次**。

### 修改文件
`active_trading_detector.py`

### 核心代码变更
1. **引入 Counter**:
   ```python
   # 顶部引入
   from collections import Counter
   ```

2. **重写统计算法 (`_prune_and_count`)**:
   ```python
   # Line 202 附近
   def _prune_and_count(now: float) -> dict:
       """清掉旧数据，返回 {symbol: 窗口内同一股数的最大出现次数}。"""
       cutoff = now - args.window_secs
       counts = {}
       with _trade_times_lock:
           for sym, times in _trade_times.items():
               while times and times[0][0] < cutoff:
                   times.popleft()
               
               if times:
                   # 提取所有 size 并统计频次
                   sizes = [size for ts, size in times]
                   size_counts = Counter(sizes)
                   
                   # 获取出现次数最多的那个股数的频次
                   # most_common(1) 返回类似 [(100, 4)] 的结构
                   max_freq = size_counts.most_common(1)[0][1] 
                   counts[sym] = max_freq
       return counts
   ```

### 如何验证
1. 在 `run_once` 中添加日志打印 `counts` 的结果。
2. 运行命令：`python active_trading_detector.py --file BL.txt --window-secs 2 --min-count 3`

### DoD (完成定义)
- 程序能正常筛选出 `max_freq > 3` 的股票。
- 数据库 `market_data.active_trading_symbols` 能够正常被 UPSERT 和 DELETE，且落库的股票确实是发生同股数高频交易的股票。

---

## Stage 3: 参数与数据库语义的重构 (可选优化)

### 要做什么
为了让程序语意更清晰，调整 CLI 启动参数，并在落库时携带被触发的“核心股数”（例如记录是100股触发的还是200股触发的）。

### 修改文件
`active_trading_detector.py`

### 核心代码变更
1. **新增数据库字段 (需先在 PostgreSQL 执行 ALTER TABLE)**:
   ```sql
   ALTER TABLE market_data.active_trading_symbols ADD COLUMN trigger_size INTEGER;
   ```

2. **修改 `_prune_and_count` 返回结构**:
   让其返回 `(max_freq, trigger_size)` 元组。

3. **修改 `UPSERT_SQL`**:
   将 `trigger_size` 一并写入数据库，以便后续策略层（Scanner Engine）可以读取这个冰山单的具体规模。

### 如何验证
1. 运行检测程序。
2. 数据库查询：`SELECT * FROM market_data.active_trading_symbols LIMIT 10;`

### DoD (完成定义)
- 数据库中 `trigger_size` 字段被正确填充（如 `100`）。
- Git 提交整个功能：`git commit -m "feat: implement same-size high-frequency trade detection"`。