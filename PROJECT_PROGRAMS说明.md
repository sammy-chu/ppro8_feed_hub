# 数据收集程序说明文档

本文档根据当前目录下的 Python 程序整理，说明每个程序的作用、数据来源、输出位置和推荐运行方式。项目整体是一个 PPro8 行情/成交数据采集系统，核心思路是：只有一个中心进程直接连接 PPro8，其他程序全部从 Redis 读取数据，再写入 PostgreSQL 或用于终端监控。

## 1. 总体架构

### 核心数据流

```text
PPro8
  -> ppro8_feed_hub.py
  -> Redis
       ppro8:l1:{symbol}
       ppro8:l2:{symbol}:bids / ppro8:l2:{symbol}:asks
       ppro8:lv1:{symbol}
       ppro8:tos:{symbol}
       ppro8:hub:heartbeat
       ppro8:hub:symbols
  -> 下游消费程序
       -> PostgreSQL
       -> Redis 快照
       -> 终端打印/诊断
```

### 为什么使用 Hub

项目中多处注释都说明：PPro8 的订阅/取消订阅命令主要按 `symbol + feedtype` 定位，没有明确的客户端隔离字段。如果多个进程同时向 PPro8 注册、设置输出端口或注销，同一只股票同一类行情可能互相抢占或被误注销。

因此本项目采用统一架构：

- `ppro8_feed_hub.py` 是唯一直接接触 PPro8 的进程。
- 其他程序只读 Redis，不直接向 PPro8 发送 `Register`、`SetOutput`、`Deregister`。
- Redis 作为实时行情总线，PostgreSQL 作为历史/状态数据存储。

## 2. 主要依赖

常见依赖：

```bash
pip install redis requests psycopg2-binary psycopg[binary]
```

不同程序使用的 PostgreSQL 驱动不完全一致：

- 多数旧脚本使用 `psycopg2` 或 `psycopg2-binary`。
- `minute_bars_recorder.py` 和 `l2_alert_writer_hub.py` 使用新版 `psycopg`。

常见环境变量：

```text
DB_HOST
DB_PORT
DB_NAME
DB_USER
DB_PASSWORD
DB_SSLMODE

REDIS_HOST
REDIS_PORT
REDIS_PASSWORD
```

默认数据库名多为 `ppro8_market_data`，默认 Redis 为 `127.0.0.1:6379`。

## 3. 文件和程序分类

### 3.1 白名单文件

#### `BL.txt`

股票白名单文件。多个程序通过 `--file BL.txt` 读取需要订阅、采集或监控的股票列表。

通常先给 `ppro8_feed_hub.py` 使用，后续写库和检测程序也使用同一份文件，保证数据范围一致。

## 4. 采集中心程序

### `ppro8_feed_hub.py`

作用：项目的核心采集中心，也是唯一直接连接 PPro8 的程序。

主要功能：

- 读取白名单股票。
- 向 PPro8 订阅 TOS、L1、L2 等数据。
- 监听 UDP 推送。
- 轮询 GetLv1 快照。
- 将所有行情写入 Redis。
- 写入心跳和当前订阅股票集合，方便下游判断 Hub 是否正常。

Redis 输出：

```text
ppro8:l1:{symbol}          Hash，bid/ask/last/ts
ppro8:l2:{symbol}:bids     Hash，price|mmid -> volume,seq,localtime,markettime
ppro8:l2:{symbol}:asks     Hash，price|mmid -> volume,seq,localtime,markettime
ppro8:lv1:{symbol}         Hash，open/high/low/last/volume/ts 等 Lv1 快照
ppro8:tos:{symbol}         Stream，逐笔成交 price/size/ts/market_time/condition/tick/mmid/side
ppro8:hub:heartbeat        String，Hub 心跳时间戳
ppro8:hub:symbols          Set，当前实际订阅股票集合
```

典型启动：

```bash
python ppro8_feed_hub.py --file BL.txt
```

常用参数：

- `--host` / `--port`：PPro8 HTTP 地址。
- `--udp-port`：UDP 基础端口。
- `--group-size`：每个 UDP 端口订阅的股票数量。
- `--lv1-interval`：GetLv1 快照轮询间隔。
- `--max-levels`：L2 每侧保留档数。
- `--tos-stream-max`：每只股票 TOS Stream 最大保留条数。
- `--key-prefix`：Redis key 前缀，默认 `ppro8`。

## 5. 历史/状态入库程序

### `tos_trades_writer.py`

作用：从 Redis 的 TOS Stream 读取逐笔成交，写入 PostgreSQL 成交历史表。

输入：

```text
ppro8:tos:{symbol}
```

输出：

```text
market_data.tos_trades_bl
```

特点：

- 增量读取每只股票的 Stream。
- 按日自动创建分区。
- 写入逐笔成交明细，包括价格、数量、market_time、condition、tick、mmid、side 等。
- 当前游标在内存中，程序重启后可能重新消费 Redis Stream 中仍保留的部分记录。

典型启动：

```bash
python tos_trades_writer.py --file BL.txt --interval 1
```

### `l1_quote_writer.py`

作用：定时读取 L1 报价快照，写入历史快照表。

输入：

```text
ppro8:l1:{symbol}
```

输出：

```text
market_data.l1_quote_bl
```

特点：

- 每隔 `--interval` 秒读取全部白名单股票。
- 只有 bid 和 ask 都存在时才写入。
- 每轮写入历史快照，不覆盖旧数据。

典型启动：

```bash
python l1_quote_writer.py --file BL.txt --interval 10
```

### `l2_orderbook_writer.py`

作用：从 Redis 同步 L2 订单簿，分别写入原始订单簿快照和聚合订单簿快照。

输入：

```text
ppro8:l2:{symbol}:bids
ppro8:l2:{symbol}:asks
ppro8:l1:{symbol}
```

输出：

```text
market_data.l2_raw_quotes_bl
market_data.l2_order_book_bl
```

特点：

- 后台线程按 `--sync-interval` 从 Redis 同步当前订单簿。
- `--raw-interval` 定期保存原始 L2 Hash 内容，每个 `symbol/side/price/mmid` 一行。
- `--book-interval` 定期保存聚合后的买卖盘快照。
- 按 `snapshot_at` 自动按日分区。
- 注意：Redis 中的 L2 是“当前状态”，不是逐笔变更日志。因此两次采样间发生又恢复的变化不会被记录。

典型启动：

```bash
python l2_orderbook_writer.py --file BL.txt --raw-interval 5 --book-interval 1 --max-levels 10
```

### `ohlc_writer_hub.py`

作用：读取 Hub 轮询得到的 Lv1/OHLC 快照，维护每只股票最新 OHLC 状态，并可写入分时成交量。

输入：

```text
ppro8:lv1:{symbol}
```

输出：

```text
market_data.ohlc_snapshot
market_data.daily_intraday_vol
market_data.daily_summary
```

特点：

- 每轮 UPSERT 到 `ohlc_snapshot`，每只股票保留最新一行。
- 默认启动时会清空快照表，可用 `--no-truncate-on-start` 禁用。
- 可通过 `--no-intraday-vol` 不写分时成交量。
- 会更新 `daily_summary` 中的部分日内字段。

典型启动：

```bash
python ohlc_writer_hub.py --file BL.txt --interval 30
```

### `minute_bars_recorder.py`

作用：从逐笔成交合成分钟 K 线，写入 PostgreSQL。

输入：

```text
ppro8:tos:{symbol}
```

输出：

```text
market_data.minute_bars
```

生成字段包括：

- open
- high
- low
- close
- volume
- trade_count
- vwap
- synthetic

特点：

- 默认 60 秒一根 K 线，可通过 `--bar-secs` 调整。
- 有真实成交的分钟聚合成真实 K 线。
- 无成交的分钟使用上一根真实收盘价生成 synthetic K 线，保持时间序列连续。
- 主键冲突时不重复写入。
- 启动后根据数据库已有最大 `bar_time` 恢复状态。
- 自动创建当日和次日分区。

典型启动：

```bash
python minute_bars_recorder.py --file BL.txt --bar-secs 60 --flush-interval 5
```

### `ppro8_last_price_writer.py`

作用：维护每只股票的最新成交价，提供高频读取入口。

输入：

```text
ppro8:tos:{symbol}
```

输出：

```text
Redis Hash: ppro8:last_price
Redis Hash: ppro8:last_price_meta
PostgreSQL: market_data.last_price
```

特点：

- 从 TOS 成交流读取最新成交价，而不是 L1 或 GetLv1。
- Redis Hash 用于下游快速读取最新价。
- PostgreSQL 表每只股票一行，持续 UPSERT。
- 默认等待 Hub 启动并读取 `ppro8:hub:symbols`。

典型启动：

```bash
python ppro8_last_price_writer.py
```

## 6. 检测和告警程序

### `active_trading_detector.py`

作用：检测近期成交活跃的股票。

输入：

```text
ppro8:tos:{symbol}
```

输出：

```text
market_data.active_trading_symbols
```

判断逻辑：

- 维护每只股票最近 `--window-secs` 秒内的成交时间戳。
- 如果窗口内成交次数大于 `--min-count`，认为该股票活跃。
- 活跃股票 INSERT/UPDATE。
- 不再活跃的股票从表中 DELETE。

典型启动：

```bash
python active_trading_detector.py --file BL.txt --window-secs 60 --min-count 3 --interval 1
```

### `volume_surge_detector.py`

作用：检测成交量突然放大的股票。

输入：

```text
ppro8:tos:{symbol}
```

输出：

```text
market_data.volume_surge_symbols
```

判断逻辑：

- 比较近期窗口成交量速率和基准窗口成交量速率。
- 默认近期窗口 `60` 秒，基准窗口 `1800` 秒。
- 默认近期成交量至少 `500` 股。
- 默认近期/基准速率达到 `5` 倍才算放量。
- 当前放量股票保留在表中，不再放量则删除。

典型启动：

```bash
python volume_surge_detector.py --file BL.txt --recent-secs 60 --baseline-secs 1800 --ratio 5
```

### `l2_alert_writer_hub.py`

作用：实时扫描 L2 订单簿，识别大单、变化、移动和消失事件，并写入告警/状态表。

输入：

```text
ppro8:l2:{symbol}:bids
ppro8:l2:{symbol}:asks
ppro8:l1:{symbol}
```

输出：

```text
market_data.l2_alert_history_<market>
market_data.l2_active_orders_<market>
market_data.l2_order_events_<market>
```

核心逻辑：

- 从 Redis 同步订单簿到内存 `OrderBook`。
- 按买卖盘档位计算挂单量中位数，大倍数和大量挂单做防溢出保护。
- 如果某档挂单量达到中位数的 `--ratio` 倍，且大于 `--min-vol`，视为大单候选。
- 状态机识别 `NEW`、`CHG`、`MOVED`、`GONE`。
- 自动按市场建齐三张表，实现每市场数据独立落库。

典型启动：

```bash
python l2_alert_writer_hub.py --file BL.txt --market BL --ratio 10 --min-vol 1000
```

### `tr_alert_engine.py`

作用：TR 五合一预警引擎，实时评估暴跌、急速波动、大单托盘、爆量脉冲、周期放量 5 大预警。

输入：
```text
ppro8:tos:{symbol}
market_data.l2_order_book_tr
market_data.ohlc_snapshot_tr
```

输出：
```text
market_data.tr_alerts
market_data.vol_5m_tr
Redis Hash: ppro8:tralert:{1..5}:{symbol}
```

典型启动：
```bash
python tr_alert_engine.py --file TR.txt
```

### `l2_deep_alert_tr.py`

作用：TR 深档大单检测（契约需求四），独立进程只服务 TR 市场。

输入：
```text
market_data.l2_order_book_tr
```

输出：
```text
market_data.l2_active_orders_tr
```

典型启动：
```bash
python l2_deep_alert_tr.py --file TR.txt
```

### `pricescanner/`

作用：Tick Momentum Scanner，基于逐笔成交流检测短周期价格动量。

入口：

```bash
python -m pricescanner.main
```

主要文件：

- `main.py`：CLI 入口，加载配置并启动扫描器。
- `config.py`：配置项和阈值。
- `redis_reader.py`：读取 Hub 的股票集合、心跳和 TOS Stream。
- `tick.py`：解析 TOS Stream 字段，标准化 BUY/SELL。
- `state.py`：维护每只股票多个滑动窗口的成交状态。
- `engine.py`：计算动量指标并打印信号。

默认窗口：

```text
3s, 5s, 10s, 30s, 60s
```

信号类型：

```text
FAST_UP
STRONG_FAST_UP
FAST_DOWN
STRONG_FAST_DOWN
```

判断指标：

- 价格涨跌幅
- 价格速度
- 成交笔数
- 成交量
- 买卖方向比例
- VWAP

注意：`pricescanner/main.py` 中无包名时的 fallback 导入写的是 `scanner.config`，而当前目录名是 `pricescanner`。建议使用 `python -m pricescanner.main` 运行，避免直接运行 `python pricescanner/main.py` 时导入路径不匹配。

## 7. 终端打印和辅助监控程序

### `l2_book_printer.py`

作用：从 Redis 读取 L2 买卖盘并在终端打印。

输入：

```text
ppro8:l2:{symbol}:bids
ppro8:l2:{symbol}:asks
ppro8:l1:{symbol}
```

特点：

- 可指定显示档数 `--levels`。
- 可用 `--watch` 周期刷新。
- 可用 `--show-mm` 展开每档做市商明细。
- 适合人工查看当前订单簿是否正常。

典型启动：

```bash
python l2_book_printer.py --file BL.txt --watch 1 --levels 10
```

### `slip_trade_printer.py`

作用：检测并打印滑档成交，即成交价落在 `[bid, ask]` 区间之外的成交。

输入：

```text
ppro8:l1:{symbol}
ppro8:tos:{symbol}
```

输出：

```text
market_data.slip_trades
```

判断逻辑：

- `price < bid` 或 `price > ask` 视为滑档成交。
- 启动时会把游标跳到 Stream 末尾，只处理启动后的新成交。
- 默认可自动发现 Hub 当前订阅股票，也可用 `--file` 或 `--symbol` 指定范围。

典型启动：

```bash
python slip_trade_printer.py --file BL.txt --watch 1
```

### `intra_spread_trade_printer.py`

作用：检测并打印价差内成交，即成交价落在 `[bid, ask]` 区间内的成交。

输入：

```text
ppro8:l1:{symbol}
ppro8:tos:{symbol}
```

输出：

```text
market_data.intra_spread_trades
```

判断逻辑：

- `bid <= price <= ask` 视为价差内成交。
- 启动时跳到 Stream 末尾，只处理启动后的新成交。

典型启动：

```bash
python intra_spread_trade_printer.py --file BL.txt --watch 1
```

### `redis_diagnose.py`

作用：诊断 Redis 中 Hub 写入的数据是否正常。

检查内容包括：

- Redis 是否可连接。
- `ppro8:hub:heartbeat` 是否存在且新鲜。
- `ppro8:hub:symbols` 是否存在。
- `ppro8:*` key 数量和分类。
- 可额外抽查指定股票的 L1、L2、Lv1、TOS 数据。

典型启动：

```bash
python redis_diagnose.py
python redis_diagnose.py --symbol AAPL.NQ TSLA.NQ
```

## 8. 推荐启动顺序

### 基础采集链路

1. 启动 Redis。
2. 启动 PostgreSQL。
3. 启动 PPro8。
4. 启动 Hub：

```bash
python ppro8_feed_hub.py --file BL.txt
```

5. 确认 Redis 数据正常：

```bash
python redis_diagnose.py
```

### 常用入库程序

```bash
python ppro8_last_price_writer.py
python tos_trades_writer.py --file BL.txt
python l1_quote_writer.py --file BL.txt
python ohlc_writer_hub.py --file BL.txt
python minute_bars_recorder.py --file BL.txt
python l2_orderbook_writer.py --file BL.txt
```

### 可选检测程序

```bash
python active_trading_detector.py --file BL.txt
python volume_surge_detector.py --file BL.txt
python l2_alert_writer_hub.py --file BL.txt --market BL
python -m pricescanner.main
```

### 可选人工查看程序

```bash
python l2_book_printer.py --file BL.txt --watch 1
python slip_trade_printer.py --file BL.txt --watch 1
python intra_spread_trade_printer.py --file BL.txt --watch 1
```

## 9. 数据表汇总

| 程序 | 主要表 |
| --- | --- |
| `tos_trades_writer.py` | `market_data.tos_trades_bl` |
| `l1_quote_writer.py` | `market_data.l1_quote_bl` |
| `l2_orderbook_writer.py` | `market_data.l2_raw_quotes_bl`, `market_data.l2_order_book_bl` |
| `ohlc_writer_hub.py` | `market_data.ohlc_snapshot`, `market_data.daily_intraday_vol`, `market_data.daily_summary` |
| `minute_bars_recorder.py` | `market_data.minute_bars` |
| `ppro8_last_price_writer.py` | `market_data.last_price` |
| `active_trading_detector.py` | `market_data.active_trading_symbols` |
| `volume_surge_detector.py` | `market_data.volume_surge_symbols` |
| `l2_alert_writer_hub.py` | `market_data.l2_alert_history_<market>`, `market_data.l2_active_orders_<market>`, `market_data.l2_order_events_<market>` |
| `slip_trade_printer.py` | `market_data.slip_trades` |
| `intra_spread_trade_printer.py` | `market_data.intra_spread_trades` |
| `tr_alert_engine.py` | `market_data.tr_alerts`, `market_data.vol_5m_tr` |
| `l2_deep_alert_tr.py` | `market_data.l2_active_orders_tr` |

## 10. Redis Key 汇总

| Key | 类型 | 说明 |
| --- | --- | --- |
| `ppro8:l1:{symbol}` | Hash | L1 bid/ask/last 快照 |
| `ppro8:l2:{symbol}:bids` | Hash | L2 买盘当前状态 |
| `ppro8:l2:{symbol}:asks` | Hash | L2 卖盘当前状态 |
| `ppro8:lv1:{symbol}` | Hash | GetLv1/OHLC 快照 |
| `ppro8:tos:{symbol}` | Stream | TOS 逐笔成交流 |
| `ppro8:hub:heartbeat` | String | Hub 心跳 |
| `ppro8:hub:symbols` | Set | Hub 当前订阅股票 |
| `ppro8:last_price` | Hash | 每只股票最新成交价 |
| `ppro8:last_price_meta` | Hash | 最新成交价元数据 JSON |
| `ppro8:tralert:{1..5}:{symbol}` | Hash | TR五大预警实时存活态 |

## 11. 注意事项和风险点

1. 必须先运行 `ppro8_feed_hub.py`，否则大多数下游程序没有 Redis 数据可读。
2. 下游程序的 `--key-prefix` 必须与 Hub 一致，默认都是 `ppro8`。
3. `tos_trades_writer.py`、`active_trading_detector.py`、`volume_surge_detector.py` 等程序使用内存游标，重启后可能重新消费 Redis Stream 中仍保留的数据。
4. `l2_orderbook_writer.py` 保存的是 Redis 中 L2 当前状态的周期采样，不是逐条 L2 变更日志。
5. `ohlc_writer_hub.py` 默认可能在启动时清空 `ohlc_snapshot`，如果不希望清空，需要加 `--no-truncate-on-start`。
6. 如果 Redis 心跳过期，先检查 Hub 是否仍在运行，再检查 PPro8、UDP 端口和网络。
7. 如果数据库表结构曾手工修改，部分程序虽然有 `CREATE TABLE IF NOT EXISTS`，但不会自动修复已存在但结构不匹配的表。
8. 当前部分源文件注释存在编码显示异常，但实际程序名、参数、Redis key 和 SQL 表名仍可识别。

## 12. 建议的日常检查命令

```bash
python redis_diagnose.py
```

查看最新价：

```sql
SELECT symbol, price, ts, updated_at
FROM market_data.last_price
ORDER BY updated_at DESC
LIMIT 20;
```

查看最新成交：

```sql
SELECT *
FROM market_data.tos_trades_bl
ORDER BY received_at DESC
LIMIT 20;
```

查看活跃股票：

```sql
SELECT *
FROM market_data.active_trading_symbols
ORDER BY updated_at DESC;
```

查看放量股票：

```sql
SELECT *
FROM market_data.volume_surge_symbols
ORDER BY updated_at DESC;
```

