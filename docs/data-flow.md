# ppro8-feed-hub — 数据流

## 全局数据流概览

```
PPro8 Server
    │
    │  HTTP API (Register/SetOutput/GetLv1)
    │  UDP push (TOS/L1/L2 raw text)
    ▼
┌─────────────────────────────────────┐
│          ppro8_feed_hub.py          │
│                                     │
│  UDP recv → parse → buffer → flush  │
│  HTTP poll GetLv1 → parse → write   │
└──────────────────┬──────────────────┘
                   │ Redis pipeline write
                   ▼
┌─────────────────────────────────────┐
│              Redis                  │
│  Stream: ppro8:tos:{sym}  [事件流]  │
│  Hash:   ppro8:l1:{sym}  [状态缓存] │
│  Hash:   ppro8:l2:{sym}:bids/asks  │
│  Hash:   ppro8:lv1:{sym} [补充快照] │
└───┬──────────┬──────────┬──────────┘
    │          │          │
    ▼          ▼          ▼
TOS Writer  L1 Writer  L2 Writer
    │          │          │
    ▼          ▼          ▼
┌─────────────────────────────────────┐
│     PostgreSQL (partitioned)        │
│  tos_trades / l1_quotes / l2_raw   │
└─────────────────────────────────────┘
```

### Redis 数据语义（关键区分）

| 数据 | Redis 类型 | 语义 | 是否可回放 | 下游消费方式 |
|------|-----------|------|-----------|-------------|
| TOS | Stream | **事件流** — 每条是独立成交事件 | ✓ Redis 内有序回放 | XREAD 增量消费 |
| L1 | Hash | **状态缓存** — 只有最新一帧 | ✗ 无历史 | HGETALL 周期快照 |
| L2 | Hash | **状态缓存** — 只有当前盘口 | ✗ 无历史 | HGETALL 周期同步 |
| LV1 | Hash | **补充快照** — 低频 HTTP 数据 | ✗ 无历史 | 仅校验/补充用 |

> **核心约束**：
> - 只有 TOS Stream 支持增量消费和有限回放（MAXLEN 内）。
> - L1/L2 Hash 不保存历史变化过程。如需回放，必须从 PostgreSQL 分区表读取。
> - 不要将 L1/L2 Redis Hash 当作时间序列使用。

## TOS（逐笔成交）数据流

### 1. 订阅注册

```
Feed Hub → HTTP → PPro8: Register?symbol=AAPL.BL&feedtype=TOS
Feed Hub → HTTP → PPro8: SetOutput?symbol=AAPL.BL&feedtype=TOS&output=7000&status=on
```

### 2. 数据接收与解析

```
PPro8 ──UDP:7000──▶ _on_tos(raw_text)
                        │
                        ▼
                   解析字段:
                   symbol, price, size, market_time,
                   condition, tick, mmid, side
                        │
                        ▼
                   追加到 tos_buf[]
```

### 3. 缓冲刷盘

触发条件（先到先触发）：
- `tos_buf` 长度达到阈值
- flush timer 到期（兜底，防低频场景积压）

```
_flush_tos_buf(buf)
    │
    ▼
Redis Pipeline:
  XADD ppro8:tos:{symbol} MAXLEN ~5000
       price={price} size={size} ts={ts}
       market_time={mt} condition={cond}
       tick={tick} mmid={mmid} side={side}
```

### 4. 持久化（tos_trades_writer.py）

```
轮询周期: ~1s
    │
    ▼
XREAD ppro8:tos:{symbol} (批量拉取新条目)
    │
    ▼
组装 row: (symbol, price, size, ts, market_time, condition, tick, mmid, side)
    │
    ▼
COPY 写入 PostgreSQL tos_trades_{YYYY_MM_DD}
```

## L1（最优报价）数据流

> **双路径优先级规则**：
> - `ppro8:l1:{symbol}`（UDP 推送）= **主数据源**，实时消费者优先读此 key
> - `ppro8:lv1:{symbol}`（HTTP 轮询）= 补充数据，提供 open/high/low 日内聚合，UDP L1 不含这些字段
> - `l1_quote_writer.py` 仅持久化 UDP L1 数据（`ppro8:l1:{symbol}`），不持久化 lv1 快照

### 推送路径（UDP） — 主路径

```
PPro8 ──UDP:7100──▶ _on_l2_l1(raw_text)
                        │
                        ▼ (检测 message type = L1)
                   解析: bid, ask, bid_size, ask_size, last, volume, tick
                        │
                        ▼
                   追加到 l2l1_buf[]
                        │
                        ▼ _flush_l2l1_buf
Redis Pipeline:
  HSET ppro8:l1:{symbol}
       bid={bid} ask={ask} last={last}
       bid_size={bs} ask_size={as} volume={vol} ts={ts}
```

### 轮询路径（HTTP GetLv1）

```
_lv1_loop (周期 ~5s):
  GET http://127.0.0.1:8080/GetLv1?symbol={sym}
      │
      ▼
  解析: open, high, low, last, volume
      │
      ▼
  HSET ppro8:lv1:{symbol} open={o} high={h} low={l} last={p} volume={v} ts={ts}
```

### 持久化（l1_quote_writer.py）

```
轮询周期: ~2s
    │
    ▼
HGETALL ppro8:l1:{symbol} (批量读取所有标的)
    │
    ▼
INSERT INTO l1_quotes (symbol, bid, ask, last, volume, ts, ...)
```

## L2（深度行情）数据流

> **重要约束**：
> - Redis L2 Hash 不是历史事件流，只代表**当前盘口最新状态**。
> - 每次 HSET 覆盖前值，中间变化过程丢失。
> - L2 历史由 Writer 周期快照写入 PostgreSQL（`l2_raw` / `l2_book_snapshot`）。
> - 如果未来需要做订单簿逐 tick 重放，需新增 L2 event stream（`ppro8:l2_events:{symbol}`），不可复用现有 Hash。

### 接收与解析

```
PPro8 ──UDP:7100──▶ _on_l2_l1(raw_text)
                        │
                        ▼ (检测 message type = L2)
                   解析: symbol, mmid, side, price, volume, depth, seq
                        │
                        ▼
                   追加到 l2l1_buf[]
                        │
                        ▼ _flush_l2l1_buf
Redis Pipeline:
  HSET ppro8:l2:{symbol}:bids  {price}|{mmid} → {volume},{seq}
  HSET ppro8:l2:{symbol}:asks  {price}|{mmid} → {volume},{seq}
  SET  ppro8:l2:{symbol}:_ts   {flush_timestamp}   ← L2 stale 检测依赖此 key
```

> **L2 时间戳说明**：L2 Hash value 中 `seq` 是序列号而非时间戳。
> 为支持 L2 stale 检测，Hub flush 时应同步写入 `ppro8:l2:{symbol}:_ts`。
> 当前此 key **尚未实现**，属于数据质量模块的前置依赖。

### 持久化（l2_orderbook_writer.py）

```
_sync_from_redis_loop (周期 ~1s):
    │
    ▼
HGETALL ppro8:l2:{symbol}:bids / :asks
    │
    ▼
更新内存 OrderBook（SortedPriceLevels）
    │
    ├──▶ _raw_snapshot_loop (周期写原始快照)
    │       COPY → l2_raw_{YYYY_MM_DD}
    │
    └──▶ _book_snapshot_loop (周期写聚合快照)
            COPY → l2_book_snapshot_{YYYY_MM_DD}
```

## 心跳与健康检查

```
Feed Hub:
  _heartbeat_loop (每 3s):
    SET ppro8:hub:heartbeat {timestamp}
    SADD ppro8:hub:symbols {当前订阅列表}

Writers (启动时 + 周期性):
  GET ppro8:hub:heartbeat
  若 age > 10s → 判定 Hub 离线，暂停消费等待恢复
```

## 数据保鲜与过期策略

| 数据类型 | 保鲜机制 | 过期/清理 |
|----------|----------|-----------|
| TOS Stream | MAXLEN ~5000 自动裁剪 | 超出条目数自动丢弃旧条目 |
| L1 Hash | 覆写更新 | Hub 重启时 cleanup_redis_data() 清空 |
| L2 Hash | 覆写更新 | 同上 |
| PostgreSQL 分区 | 提前 1 天建分区 | drop_old_partitions() 按 retain_days 清理 |

## 吞吐量特征

| 数据类型 | 峰值频率（单标的） | 全量(~3000 标的) |
|----------|-------------------|-----------------|
| TOS | ~100 msg/s | ~50,000 msg/s |
| L1 | ~10 update/s | ~30,000 update/s |
| L2 | ~50 update/s | ~150,000 update/s |

> 以上为盘中高峰估算，实际取决于市场活跃度和订阅标的数量。

## 数据质量监控指标（规划）

以下指标用于验证数据管道健康。当前部分通过 `ppro8_status.py` 手动检查，未来应接入 Prometheus。

### 延迟指标

| 指标 | 计算方式 | 告警阈值 |
|------|----------|----------|
| TOS 端到端延迟 | `received_at - market_time` | > 500ms |
| L1 数据年龄 | `now() - ppro8:l1:{symbol}.ts` | > 5s（盘中） |
| L2 数据年龄 | `now() - ppro8:l2:{symbol}:_ts`（需 Hub 写入时附带更新时间戳 key） | > 5s（盘中） |
| Writer 写入延迟 | `now() - PostgreSQL 最新行 ts` | > 10s |
| Redis Stream 积压 | `XLEN ppro8:tos:{symbol}` | > 4000（接近 MAXLEN） |

### 完整性指标

| 指标 | 检查方式 | 说明 |
|------|----------|------|
| TOS 漏 tick | 同 symbol 长时间无成交 vs 市场实际交易 | 需对比外部数据源 |
| L1 stale 检测 | bid/ask 超过 N 秒未更新 | 盘中正常标的应持续更新 |
| L2 stale 检测 | 盘口超过 N 秒未更新 | 同上 |
| 每日写入量突降 | `COUNT(*) from tos_trades_{today}` vs 前 5 日均值 | 下降 > 50% 告警 |
| 分区存在性 | 检查明日分区是否已创建 | 每日检查 |

### 异常值指标

| 指标 | 检测规则 |
|------|----------|
| bid > ask | 交叉盘口，数据异常 |
| spread 过大 | `(ask - bid) / mid > 10%`，可能 stale 数据 |
| price/size 为 0 | 字段缺失或解析错误 |
| volume 突变 | 单 tick size 超过日均量 50%，需核实 |

> **职责边界**：本项目只负责**检测和报告**上述指标。
> 基于指标的交易判断（如异动检测、大单追踪）属于下游分析项目。
