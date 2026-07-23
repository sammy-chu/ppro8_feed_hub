# ppro8-feed-hub — 架构设计

## 系统边界

```
                  ┌─────────────────────────┐
                  │  PPro8 Terminal/Server   │  ← 外部系统（不可控）
                  │  (提供 HTTP API + UDP)   │
                  └───────────┬─────────────┘
                              │ HTTP 注册/查询
                              │ UDP 数据推送
                              ▼
┌─────────────────────────────────────────────────────────────────┐
│                      ppro8-feed-hub 边界                         │
│                                                                 │
│  ┌──────────────┐     ┌──────────────┐     ┌───────────────┐   │
│  │ppro8_client  │────▶│  Feed Hub    │────▶│    Redis      │   │
│  │.py (封装层)  │     │  (核心进程)   │     │  (实时层)     │   │
│  └──────────────┘     └──────────────┘     └───────┬───────┘   │
│                                                     │           │
│                              ┌───────────────────────┤           │
│                              ▼           ▼           ▼           │
│                     ┌────────────┐ ┌──────────┐ ┌──────────┐   │
│                     │TOS Writer  │ │L1 Writer │ │L2 Writer │   │
│                     └─────┬──────┘ └────┬─────┘ └────┬─────┘   │
│                           │             │             │          │
│                           ▼             ▼             ▼          │
│                     ┌─────────────────────────────────────┐     │
│                     │          PostgreSQL (持久层)          │     │
│                     └─────────────────────────────────────┘     │
└─────────────────────────────────────────────────────────────────┘

外部消费者（不属于本项目）:
  - scanner/          → 读 Redis 做实时扫描
  - dashboard.py      → 读 PostgreSQL 做展示
  - active_trading_detector.py → 读 Redis 做活跃检测
```

## 分层架构

### Layer 1: 接入层（PPro8 Client）

| 文件 | 职责 |
|------|------|
| `ppro8_client.py` | 封装 PPro8 HTTP API + UDP listener 线程管理 |
| `ppro8_models.py` | 请求/响应数据模型（dataclass + enum） |

关键能力：
- HTTP API 调用：Register / Deregister / SetOutput / GetSnapshot / GetLv1
- UDP 多端口监听：每端口独立线程 + Queue 缓冲
- 连接生命周期管理：超时重试、优雅关闭

### Layer 2: 核心调度层（Feed Hub）

| 文件 | 职责 |
|------|------|
| `ppro8_feed_hub.py` | 唯一订阅进程，调度所有数据采集逻辑 |

#### 内部逻辑模块（当前在同一文件，后续可拆分）

| 逻辑模块 | 职责 | 核心函数 |
|----------|------|----------|
| Subscription Manager | Register / SetOutput / Deregister 生命周期 | `subscribe_tos()`, `subscribe_l2()`, `unsubscribe_*()` |
| UDP Receiver | 绑定端口、接收原始 UDP 报文 | PPro8Client 内部线程 |
| TOS Parser | 解析 TOS 文本 → 结构化字段 | `_on_tos()` |
| L2/L1 Parser | 解析 L2/L1 文本 → 结构化字段 | `_on_l2_l1()` |
| Buffer & Flusher | 攒批 + 定时触发写入 | `_flush_tos_buf()`, `_flush_l2l1_buf()` |
| Redis Publisher | Pipeline 批量写 Redis | 内嵌于 flush 函数 |
| LV1 Poller | 周期 HTTP 拉取快照补充 | `_lv1_loop()`, `_fetch_lv1_one()` |
| Heartbeat Service | 写心跳 + 更新订阅列表 | `_heartbeat_loop()` |

> **修改指引**：修改某一逻辑模块时，只改动对应函数，不影响其他模块。
> 后续重构可按此边界拆为独立类或文件。

关键能力：
- 标的分组：每 `GROUP_SIZE`(100) 个标的分配一组 TOS + L2 UDP 端口
- 解析引擎：XML/text → 结构化字段
- 缓冲批写：`_flush_tos_buf` / `_flush_l2l1_buf` 攒批后一次性 pipeline 写 Redis
- 定时刷盘：flush timer 保证低频场景下数据不积压
- GetLv1 轮询：周期性 HTTP 拉取 L1 快照补充 UDP 推送
- 心跳广播：写 `ppro8:hub:heartbeat`，下游据此判断 Hub 存活

### Layer 3: 持久化层（Writers）

| 文件 | 目标表 | 数据源 |
|------|--------|--------|
| `tos_trades_writer.py` | `tos_trades` (按日分区) | `ppro8:tos:{symbol}` Stream |
| `l1_quote_writer.py` | `l1_quotes` | `ppro8:l1:{symbol}` Hash |
| `l2_orderbook_writer.py` | `l2_raw` + `l2_book_snapshot` (按日分区) | `ppro8:l2:{symbol}:bids/asks` Hash |

共性设计：
- 启动前检查 Hub 心跳，Hub 离线则等待
- PostgreSQL 分区自动创建（提前建明日分区）
- COPY 协议批量写入，高吞吐
- 独立心跳循环，可被 process_manager 监控

### Layer 4: 运维工具层

| 文件 | 用途 |
|------|------|
| `ppro8_status.py` | 端口占用检测、队列积压检查、快照验证 |
| `redis_diagnose.py` | Redis 数据完整性检查 |

## 进程模型

```
ppro8_feed_hub.py        [1 个进程，常驻]
  ├── main thread        → 启动、信号处理
  ├── UDP listener × N   → 每端口一个接收线程
  ├── queue consumer × N → 每端口一个消费线程（调用回调）
  ├── tos flush timer    → 定时刷 TOS 缓冲
  ├── l2l1 flush timer   → 定时刷 L2/L1 缓冲
  ├── lv1 poll loop      → 周期拉 GetLv1 快照
  └── heartbeat loop     → 心跳写入

tos_trades_writer.py     [1 个进程，常驻]
l1_quote_writer.py       [1 个进程，常驻]
l2_orderbook_writer.py   [1 个进程，常驻]
```

## Redis Key 设计

| Key Pattern | Type | 说明 | TTL |
|-------------|------|------|-----|
| `ppro8:tos:{symbol}` | Stream | 逐笔成交流 | MAXLEN ~5000 |
| `ppro8:l1:{symbol}` | Hash | 最新 L1 报价 | 无（覆写） |
| `ppro8:l2:{symbol}:bids` | Hash | L2 买盘 `{price}\|{mmid}` → `vol,seq` | 无（覆写） |
| `ppro8:l2:{symbol}:asks` | Hash | L2 卖盘 | 无（覆写） |
| `ppro8:lv1:{symbol}` | Hash | GetLv1 快照 | 无（覆写） |
| `ppro8:hub:heartbeat` | String | Hub 心跳时间戳 | 无 |
| `ppro8:hub:symbols` | Set | 当前订阅标的全集 | 无 |

### Redis 数据语义分类

| 数据 | Redis 角色 | 语义 | 下游消费方式 |
|------|-----------|------|-------------|
| TOS | **事件流** | 每条记录是独立事件，不可覆盖 | XREAD 增量消费 |
| L1 | **最新状态缓存** | 只保留最新一帧，无历史 | HGETALL 周期读取 |
| L2 | **最新订单簿状态缓存** | 只保留当前盘口，非事件流 | HGETALL 周期同步 |
| LV1 | **HTTP 补充快照** | 低频补充数据，不替代 UDP L1 | 仅作校验/补充 |
| Heartbeat | **健康信号** | 判断 Hub 是否在线 | GET + 比对时间 |

> **关键约束**：
> - L1/L2 Hash 不是可回放的事件流。如需历史回放，必须从 PostgreSQL 读取。
> - 不要将 L1/L2 Hash 当作时间序列消费。
> - TOS Stream 是唯一的 Redis 事件流类型。

### L1 数据双路径优先级

| 路径 | Redis Key | 频率 | 用途 |
|------|-----------|------|------|
| UDP L1 推送 | `ppro8:l1:{symbol}` | 高频（实时） | **主数据源**，实时消费优先读此 key |
| HTTP GetLv1 轮询 | `ppro8:lv1:{symbol}` | 低频（~5s） | 补充/校验，提供 open/high/low 日内聚合 |

- 实时扫描/消费者 → 优先读 `ppro8:l1:{symbol}`
- `ppro8:lv1:{symbol}` 提供 OHLC 聚合字段，UDP L1 不含此信息
- `l1_quote_writer.py` 仅持久化 `ppro8:l1:{symbol}`（UDP 路径），不写 lv1 快照

## 端口分配策略

```
TOS 端口: UDP_BASE + group_index        (默认 7000, 7001, 7002 ...)
L2  端口: UDP_BASE + L2_OFFSET + group_index  (默认 7100, 7101, 7102 ...)

每端口承载 GROUP_SIZE(100) 个标的
总标的数 N → ceil(N/100) 组端口对
```

## Symbol 命名规范

| 规则 | 说明 |
|------|------|
| 使用 PPro8 原始 symbol | 不做截断、不拆后缀 |
| 后缀标识市场 | `.BL` = US Blue，`.HK` = 港股，`.CM` = 期货 |
| Redis key 中保留完整 symbol | `ppro8:l1:AAPL.BL`，不缩写为 `AAPL` |
| PostgreSQL 中同样保留原始 symbol | 市场分类用解析函数或额外字段，不通过裁剪 symbol 实现 |

> 后续扩展多市场时，只需在 BL.txt 中增加不同后缀标的，无需改 Redis key 结构。

## 配置管理（规划中）

当前各进程通过 argparse 接收参数，未来计划统一为配置文件。

### 配置范围

| 类别 | 参数 |
|------|------|
| PPro8 连接 | host, port |
| UDP 端口 | UDP_BASE, L2_OFFSET, GROUP_SIZE |
| Redis | host, port, password, key_prefix |
| PostgreSQL | DSN (host/port/db/user/password) |
| 性能调优 | flush_interval, buffer_size, writer_batch_size |
| 数据管理 | retention_days, partition_ahead_days |
| 标的来源 | symbol_file_path |
| Feed 开关 | enabled_feeds: [TOS, L1, L2, NEWS, IMBALANCE] |

> 当前状态：argparse 分散在各文件中。统一配置管理是高优先级 TODO。

## 多实例扩展预留

当前为单机单 Hub 进程。后续标的数增长或需要高可用时，需支持多实例。

### 预留设计方向

```
单实例（当前）:
  ppro8:hub:heartbeat
  ppro8:hub:symbols

多实例（未来）:
  ppro8:hub:{instance_id}:heartbeat
  ppro8:hub:{instance_id}:symbols
  ppro8:hub:registry  → Hash {instance_id → shard_range}
```

### 需要回答的问题（实施时决策）

- 标的按什么维度分片？（按 symbol hash / 按市场 / 按端口组）
- Writer 是每 shard 独立，还是统一消费所有 shard？
- process_manager 如何判断哪个实例挂了？
- 分片元数据存 Redis 还是配置文件？

> 当前无需实现，但修改 Redis key 时应注意不要硬编码单实例假设。

## 容错与恢复

| 场景 | 处理方式 |
|------|----------|
| PPro8 断连 | HTTP 请求超时重试，UDP 无数据时 flush timer 兜底 |
| Redis 不可达 | 缓冲积压 + 重连循环 |
| Writer 崩溃 | process_manager 检测心跳超时后重启 |
| Hub 崩溃 | 重启后重新 Register + SetOutput；启动时 `cleanup_redis_data()` 清理旧状态，TOS Stream 由 MAXLEN 裁剪 |
| 端口残留 | ppro8_status.py 检测 + cleanup_redis_data() 清理 |
