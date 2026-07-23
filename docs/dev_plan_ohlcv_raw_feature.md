# ppro8-feed-hub OHLCV 与 Raw Feature 开发计划

## 💡 全局开发与 Git 策略
- **起始状态**：确保当前处于干净的工作区（`git status` 为 clean）。
- **分支管理**：新建开发分支 `git checkout -b feature/ohlcv-raw-feature-mvp`。
- **失败重置**：如果某一步骤的实现逻辑混乱或测试失败，果断使用 `git reset --hard HEAD` 放弃当前步骤的更改，重新开始。
- **小步提交**：每个步骤达到 DoD 后，立即 `git add <files>` 和 `git commit -m "feat: step X ..."`。

---

## 步骤 1：准备 PostgreSQL 数据库表结构

### 要做什么
在 PostgreSQL 的 `market_data` schema 中创建 `ohlcv_1m` 和 `raw_features_1m` 两张表及对应索引。此步骤不涉及 Python 代码。

**相关代码片段 (SQL)**：
```sql
-- 执行建表 SQL（复用文档中的 DDL）
CREATE TABLE IF NOT EXISTS market_data.ohlcv_1m (
    symbol VARCHAR(30) NOT NULL,
    bucket TIMESTAMPTZ NOT NULL,
    open_price DECIMAL(20, 8) NOT NULL,
    high_price DECIMAL(20, 8) NOT NULL,
    low_price DECIMAL(20, 8) NOT NULL,
    close_price DECIMAL(20, 8) NOT NULL,
    volume BIGINT NOT NULL DEFAULT 0,
    trade_count INT NOT NULL DEFAULT 0,
    vwap DECIMAL(20, 8),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (symbol, bucket)
);
CREATE INDEX IF NOT EXISTS idx_ohlcv_1m_bucket ON market_data.ohlcv_1m (bucket DESC);

CREATE TABLE IF NOT EXISTS market_data.raw_features_1m (
    symbol VARCHAR(30) NOT NULL,
    bucket TIMESTAMPTZ NOT NULL,
    close_price DECIMAL(20, 8),
    tr DECIMAL(20, 8), atr10 DECIMAL(20, 8), atr30 DECIMAL(20, 8), ma_atr15 DECIMAL(20, 8),
    vol10 BIGINT, vol60 BIGINT, slope_c_10 DECIMAL(20, 8),
    hv10 DECIMAL(20, 8), ma_hv15 DECIMAL(20, 8),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (symbol, bucket)
);
CREATE INDEX IF NOT EXISTS idx_raw_features_1m_bucket ON market_data.raw_features_1m (bucket DESC);
```

### 如何验证
使用 `psql` 或任意数据库客户端连接到目标数据库执行：
```sql
SELECT table_name FROM information_schema.tables WHERE table_schema = 'market_data' AND table_name IN ('ohlcv_1m', 'raw_features_1m');
```

### DoD (完成定义)
- 查询结果显示两张表均已成功创建。
- 表结构包含 `PRIMARY KEY (symbol, bucket)` 以支持后续的 Upsert 操作。
- 提交 Git：`git commit -m "feat: step 1 create ohlcv and raw_features tables"`

---

## 步骤 2：实现 1 分钟 OHLCV 内存聚合模块

### 要做什么
新建纯内存计算模块，接收单条 Trade 数据，按 symbol 和分钟（向下取整）聚合生成 `Bar1m` 对象。当时间跨入下一分钟时，吐出上一分钟的完整 K 线。

**需要新建文件**：`ppro8-feed-hub/ohlcv_aggregator.py`

**相关代码片段 (Python)**：
```python
from dataclasses import dataclass
from datetime import datetime, timezone

@dataclass
class Bar1m:
    symbol: str
    bucket: datetime
    open_price: float = 0.0
    high_price: float = 0.0
    low_price: float = float('inf')
    close_price: float = 0.0
    volume: int = 0
    trade_count: int = 0
    total_pv: float = 0.0

class OHLCVAggregator:
    def __init__(self):
        self._current_bars: dict[str, Bar1m] = {}

    def on_trade(self, symbol: str, price: float, size: int, ts: float) -> Bar1m | None:
        dt = datetime.fromtimestamp(ts, tz=timezone.utc)
        bucket = dt.replace(second=0, microsecond=0)
        bar = self._current_bars.get(symbol)

        if bar is None or bar.bucket != bucket:
            completed = bar if bar is not None and bar.bucket != bucket else None
            bar = Bar1m(symbol=symbol, bucket=bucket, open_price=price, high_price=price, low_price=price, close_price=price)
            self._current_bars[symbol] = bar
            if completed: return completed

        bar.high_price = max(bar.high_price, price)
        bar.low_price = min(bar.low_price, price)
        bar.close_price = price
        bar.volume += size
        bar.trade_count += 1
        bar.total_pv += price * size
        return None
```

### 如何验证
编写一个极简验证脚本 `test_agg.py` 或直接在 Python 交互式环境中执行：
```python
from ohlcv_aggregator import OHLCVAggregator
agg = OHLCVAggregator()
agg.on_trade('AAPL.BL', 100.0, 10, 1720252200.0) # 09:30:00
agg.on_trade('AAPL.BL', 105.0, 20, 1720252230.0) # 09:30:30
res = agg.on_trade('AAPL.BL', 102.0, 10, 1720252260.0) # 09:31:00 (触发 09:30 的 bar 生成)
print(res)
```

### DoD (完成定义)
- 输出的 Bar 的 High 为 105.0，Low 为 100.0，Close 为 105.0，Volume 为 30。
- 提交 Git：`git commit -m "feat: step 2 implement memory ohlcv aggregator"`

---

## 步骤 3：实现 Raw Feature 计算模块

### 要做什么
新建特征计算模块，维护每个 symbol 过去 60 根 K 线的历史队列（deque），并计算 TR, ATR10, ATR30, VOL10, SLOPE_C_10, HV10 等纯数学指标。

**需要新建文件**：`ppro8-feed-hub/raw_feature_calculator.py`

**相关代码片段 (Python)**：
```python
import math
from collections import deque

class RawFeatureCalculator:
    def __init__(self, max_history: int = 60):
        self._history: dict[str, deque] = {}
        self._max = max_history

    def add_bar(self, bar) -> dict | None:
        sym = bar.symbol
        if sym not in self._history:
            self._history[sym] = deque(maxlen=self._max)
        self._history[sym].append(bar)
        return self._compute(sym)

    def _compute(self, sym: str) -> dict | None:
        h = list(self._history[sym])
        n = len(h)
        if n < 2: return None
        
        closes = [b.close_price for b in h]
        volumes = [b.volume for b in h]
        # ... 实现文档中的 TR, ATR, VOL, SLOPE, HV 逻辑
        # 必须确保：HV10 使用样本标准差 (N-1)，ATR 使用简单移动平均 (SMA)
        
        return {
            'symbol': sym,
            'bucket': h[-1].bucket,
            'close_price': closes[-1],
            # 'tr': tr, 'atr10': atr10 ...
        }
```

### 如何验证
编写验证脚本 `test_features.py`，连续推入 15 根构造好的 1m K线。
```bash
python test_features.py
```

### DoD (完成定义)
- 数据不足时安全返回 `None` 或字典内值为 `None`（不允许补零）。
- 达到 10 根时，`ATR10`、`VOL10`、`SLOPE_C_10` 有值，`ATR30` 为 `None`。
- 不包含任何交易信号、买卖判断语义。
- 提交 Git：`git commit -m "feat: step 3 implement raw feature calculator"`

---

## 步骤 4：实现 PostgreSQL Upsert 写入模块

### 要做什么
创建主入口及数据库写入模块，实现 `market_data.ohlcv_1m` 和 `market_data.raw_features_1m` 的 `ON CONFLICT DO UPDATE` 批量写入逻辑。

**需要新建文件**：`ppro8-feed-hub/ohlcv_raw_feature_writer.py`

**相关代码片段 (Python)**：
```python
import psycopg2
import logging

logger = logging.getLogger("OHLCVRawFeatureWriter")

UPSERT_OHLCV_SQL = """
INSERT INTO market_data.ohlcv_1m (symbol, bucket, open_price, high_price, low_price, close_price, volume, trade_count, vwap, updated_at)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
ON CONFLICT (symbol, bucket) DO UPDATE SET
    high_price = GREATEST(market_data.ohlcv_1m.high_price, EXCLUDED.high_price),
    low_price = LEAST(market_data.ohlcv_1m.low_price, EXCLUDED.low_price),
    close_price = EXCLUDED.close_price, volume = EXCLUDED.volume, updated_at = NOW()
"""

def write_ohlcv_batch(conn, bars: list):
    with conn.cursor() as cur:
        for bar in bars:
            cur.execute(UPSERT_OHLCV_SQL, (bar.symbol, bar.bucket, bar.open_price, bar.high_price, bar.low_price, bar.close_price, bar.volume, bar.trade_count, bar.vwap))
    conn.commit()
    
# 同理实现 write_features_batch()
```

### 如何验证
在 `ohlcv_raw_feature_writer.py` 底部写一个 `if __name__ == '__main__':` 造两条假数据并调用 `write_ohlcv_batch`。
使用 `psql` 验证：
```sql
SELECT * FROM market_data.ohlcv_1m LIMIT 5;
```

### DoD (完成定义)
- 数据成功入库。
- 重复执行插入同样 bucket 和 symbol 的数据时，数据库不抛出主键冲突，且 `high_price` / `low_price` 能够正确合并更新。
- 提交 Git：`git commit -m "feat: step 4 implement postgresql upsert writers"`

---

## 步骤 5：整合 Redis 读取与主循环（异常隔离）

### 要做什么
在 `ohlcv_raw_feature_writer.py` 完善主循环，读取 Redis Stream `ppro8:tos:{symbol}`，串联前几个模块，并加入严密的 `try...except` 保障进程不会因数据库断开或数据脏格式而崩溃。

**需要修改文件**：`ppro8-feed-hub/ohlcv_raw_feature_writer.py`

**相关代码片段 (Python)**：
```python
def main_loop():
    # 初始化 Redis 和 PG 连接
    aggregator = OHLCVAggregator()
    calculator = RawFeatureCalculator()
    
    while True:
        try:
            # 1. 从 Redis 读取 trades
            # rows = poll_redis(...)
            
            # 2. 聚合 OHLCV
            completed_bars = []
            # for row in rows:
            #     bar = aggregator.on_trade(...)
            #     if bar: completed_bars.append(bar)
            
            if completed_bars:
                # 3. 写入 OHLCV
                try:
                    write_ohlcv_batch(pg_conn, completed_bars)
                except Exception as e:
                    logger.error('[OHLCVWriter] DB write failed: %s', e)
                    pg_conn = reconnect_db()
                
                # 4. 计算特征并写入
                features = [calculator.add_bar(b) for b in completed_bars]
                features = [f for f in features if f is not None]
                if features:
                    try:
                        write_features_batch(pg_conn, features)
                    except Exception as e:
                        logger.error('[RawFeatureWriter] DB write failed: %s', e)
                        pg_conn = reconnect_db()
                        
        except Exception as e:
            logger.error('[MainLoop] unexpected error: %s', e)
            time.sleep(5)
```

### 如何验证
本地拉起真实的 PPro8-feed-hub 并向 Redis 注入 TOS 数据。
运行命令：
```bash
python ohlcv_raw_feature_writer.py
```
然后手动关闭 PostgreSQL 服务（模拟断连），观察终端日志是否输出 ERROR 且进程未崩溃；重启 PG 后进程自动恢复写入。

### DoD (完成定义)
- 从 Redis 读取 → 聚合 → 计算 → 入库，全链路打通。
- 模拟数据库故障或断网时，脚本存活并持续记录 `logger.error`。
- 数据库无 `signal`/`alert`/`scanner` 相关的字段或判断。
- 提交 Git：`git commit -m "feat: step 5 integrate redis polling and error isolation"`