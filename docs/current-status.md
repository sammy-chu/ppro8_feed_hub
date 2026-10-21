# ppro8-feed-hub — 当前状态

> 最后更新: 2026-07-06

## 当前阶段

**阶段：核心数据管道已投产，持久化层稳定运行**

Feed Hub + 三个 Writer 进程已在生产环境长期运行，覆盖 US 全市场 ~3000+ 标的。

## 已完成 ✓

| 模块 | 状态 | 说明 |
|------|------|------|
| PPro8 Client 封装 | ✓ 完成 | HTTP API + UDP 多端口监听，含 Queue 缓冲 |
| 数据模型定义 | ✓ 完成 | L1/L2/TOS/Order 等全量 dataclass |
| Feed Hub 核心 | ✓ 完成 | 单进程独占订阅、分组端口、缓冲批写 Redis |
| TOS 持久化 | ✓ 完成 | Redis Stream → PostgreSQL 按日分区 |
| L1 持久化 | ✓ 完成 | Redis Hash → PostgreSQL 周期写入 |
| L2 持久化 | ✓ 完成 | Redis Hash → 内存 OrderBook → PostgreSQL 快照 |
| 运维诊断 | ✓ 完成 | ppro8_status.py 端口/队列/快照检查 |
| 心跳健康检查 | ✓ 完成 | Hub 心跳 + Writer 启动前校验 |
| 分区自动管理 | ✓ 完成 | 提前建分区 + 过期分区自动清理 |

## 进行中 🔧

| 事项 | 进度 | 备注 |
|------|------|------|
| NEWS 数据解析与存储 | 未开始 | models 已有 NewsItem 定义，Hub 尚未实现订阅/解析/存储 |
| IMBALANCE 数据接入 | 未开始 | models 已有 ImbalanceData，尚无订阅/解析/writer |
| 监控告警体系 | 部分 | 有心跳检测，缺少 Prometheus/Grafana 集成 |
| 自动重连/恢复 | 部分 | Hub 重启可恢复，但无 supervisor 自动拉起 |
| 统一配置管理 | 未开始 | 当前各进程 argparse 分散 |
| Schema 集中管理 | 未开始 | DDL 散落在 Writer 代码中 |

> **注意**：NEWS 和 IMBALANCE 在项目规划范围内（models 已定义），但当前版本**未实现**任何解析/存储逻辑。AI Agent 不应假设这些 feed 已有完整链路。

## 未完成 / TODO

### 高优先级（架构级模块）

#### 1. 统一配置管理模块

当前各进程 argparse 分散，缺乏统一管理。

```
目标文件: config.yaml 或 config.toml
管理范围: PPro8连接 / UDP端口 / Redis DSN / PostgreSQL DSN /
         flush参数 / retention / symbol文件 / enabled_feeds
设计原则: 单一配置源，环境变量可覆盖
```

#### 2. 数据质量校验模块

当前无系统化数据完整性检查。应独立于 Feed Hub 和 Writer。

```
目标文件: ppro8_quality_check.py (独立进程或定时脚本)
检查范围: TOS延迟 / L1 stale / L2 stale / bid>ask异常 /
         spread过大 / 每日写入量突降 / Stream积压 / 分区存在性
输出: 日志 + 未来 Prometheus metrics
职责边界: 只检测和报告，不做交易判断
```

#### 3. NEWS feed 接入

PPro8 支持 NEWS feedtype，models 已有 `NewsItem` 定义。

```
需要实现:
  - Feed Hub 内新增 NEWS 订阅 + 解析回调
  - Redis 存储设计 (ppro8:news:{symbol} Stream 或 ppro8:news:all Stream)
  - news_writer.py 持久化到 PostgreSQL
不需要实现:
  - 新闻情绪分析 / AI 处理 / 告警推送（属于下游项目）
```

#### 4. Schema / Migration 管理

当前 DDL 散落在各 Writer 的 `ensure_*` 函数中，缺乏集中管理。

```
目标结构:
  schema/
    schema.sql          # 全量建表 DDL
    migrations/         # 增量变更
    ensure_tables.py    # 统一建表入口
    partition_manager.py # 分区生命周期管理

设计原则:
  - Writer 可调用 ensure_partition()
  - 基础表结构、索引、权限集中管理
  - 新增表时先加入 schema.sql，再实现 writer
```

### 中优先级

- [ ] **IMBALANCE 数据采集** — 开收盘竞价阶段不平衡数据（models 已定义）
- [ ] **Prometheus metrics exporter** — 导出 hub/writer 运行指标
- [ ] **多实例水平扩展** — 当前单机单进程，标的数增长后需考虑分片
- [ ] **Redis Sentinel / Cluster** — 单节点 Redis 是瓶颈，需评估高可用方案
- [ ] **历史回放模块** — 见下方回放模块设计

#### 回放模块预留设计

```
目标结构:
  replay/
    replay_tos.py           # TOS 逐笔回放
    replay_l1.py            # L1 快照序列回放
    replay_l2_snapshot.py   # L2 盘口快照回放

设计约束:
  - 回放源: PostgreSQL 分区表
  - 回放目标: Redis（独立 prefix，如 replay:tos:{symbol}）或本地 callback
  - 回放速度: 真实时间 / N倍速 / 尽快
  - 不连接 PPro8
  - 不写生产 Redis（除非使用独立 prefix）
  - 不属于本项目核心链路，但数据来源依赖本项目
```

### 低优先级

- [ ] **单元测试覆盖** — 解析逻辑无测试，重构风险高
- [ ] **日志结构化** — 当前 print/logging 混用，需统一 JSON 日志格式
- [ ] **Docker 化部署** — 无容器化配置，依赖手动 pip install
- [ ] **进程监控可视化面板** — process_manager 可检测存活，缺少 UI

### Prometheus Metrics 清单（实施参考）

| 指标名 | 类型 | 来源 |
|--------|------|------|
| `hub_udp_packets_total` | Counter | Feed Hub |
| `hub_parse_errors_total` | Counter | Feed Hub |
| `hub_redis_write_errors_total` | Counter | Feed Hub |
| `hub_flush_batch_size` | Histogram | Feed Hub |
| `hub_flush_latency_ms` | Histogram | Feed Hub |
| `writer_rows_written_total` | Counter | Writers |
| `writer_lag_seconds` | Gauge | Writers |
| `writer_db_errors_total` | Counter | Writers |
| `redis_stream_length` | Gauge | Exporter |
| `redis_memory_used_bytes` | Gauge | Exporter |
| `postgres_partition_exists` | Gauge | Exporter |
| `symbol_last_update_age_seconds` | Gauge | Exporter |

## 已知问题

| 问题 | 影响 | 规避方式 |
|------|------|----------|
| PPro8 注册状态为全局唯一（非引用计数） | 多进程订阅会相互覆盖 | Feed Hub 独占订阅（已解决） |
| UDP 丢包无重传 | 高频场景可能漏 tick | flush timer + GetLv1 轮询补偿 |
| Redis 重启后数据清空 | Writer 短暂无数据 | Hub 重连后重新写入，Stream 自动恢复 |
| 分区表 DDL 需 superuser | 首次部署需手动建表 | ensure_parent_table() 自动建 |

## 阶段目标

### 短期（1-2 周）

1. 接入 NEWS feed，完成解析 + Redis 存储
2. 统一配置文件（YAML/TOML），减少启动参数
3. 添加关键路径日志（延迟、吞吐量指标）

### 中期（1-2 月）

1. Prometheus exporter 导出 metrics
2. 数据完整性巡检脚本
3. 核心解析函数单元测试

### 长期（季度）

1. 容器化 + docker-compose 一键部署
2. Redis Sentinel 高可用
3. 标的分片方案设计

## 给 AI Agent 的提示

> 本项目代码可直接修改，以下是使用注意事项：

### 基本规则

1. **不要新建进程对 PPro8 发订阅命令** — 所有订阅必须经过 `ppro8_feed_hub.py`
2. **Redis key 前缀固定为 `ppro8:`** — 读写 Redis 时遵守现有 key 命名规范
3. **PostgreSQL 表按日分区** — 新增 writer 需实现 `ensure_partition()` 逻辑
4. **BL.txt 是标的来源** — 增减标的只需修改此文件，Hub 重启后生效
5. **进程间通信仅通过 Redis** — 不使用 IPC/共享内存/文件
6. **修改 models 时保持向后兼容** — 下游 writer 依赖这些 dataclass
7. **Symbol 使用 PPro8 原始格式（含后缀）** — 如 `AAPL.BL`，不截断

### 允许的修改

- 新增 parser 单元测试
- 新增 Writer（如 NEWS writer、IMBALANCE writer）
- 新增 Redis consumer（读取 `ppro8:*` key 的下游程序）
- 新增运维诊断脚本
- 新增 Prometheus metrics exporter
- 修改配置读取逻辑（统一为配置文件）
- 优化 buffer/flush 性能参数
- 增加日志输出

### 禁止的修改

- ❌ 新增直接调用 PPro8 Register/SetOutput/Deregister 的进程
- ❌ 修改 Redis key 前缀（`ppro8:`）或 key 命名结构
- ❌ 修改 PostgreSQL 已有表字段含义（可新增字段）
- ❌ 在 Feed Hub 内加入策略判断 / 信号生成 / 扫描逻辑
- ❌ 在 Writer 内加入市场分析逻辑
- ❌ 直接删除 PostgreSQL 历史分区（使用 `drop_old_partitions()` 或手动确认）
- ❌ 将 L1/L2 Redis Hash 当作时间序列消费（它们只是最新状态）
- ❌ 在 Hub 内写入非 `ppro8:` 前缀的 Redis key

### 核心模块 I/O 规格

#### Feed Hub（ppro8_feed_hub.py）

```
输入：PPro8 HTTP/UDP 原始数据（XML/text）
输出：Redis ppro8:* keys（Stream / Hash / Set / String）
副作用：Register/SetOutput 修改 PPro8 订阅状态
不变量：只有本进程允许调用 PPro8 订阅 API
失败处理：HTTP 超时重试，Redis 断连缓冲等待重连，维持 heartbeat
```

#### TOS Writer（tos_trades_writer.py）

```
输入：Redis ppro8:tos:{symbol} Stream
输出：PostgreSQL tos_trades_{YYYY_MM_DD}
副作用：创建/维护分区表
不变量：不连接 PPro8，不写 Redis，只读 Redis + 写 PostgreSQL
失败处理：DB 写入失败时重试，不丢弃已读未确认数据
```

#### L1 Writer（l1_quote_writer.py）

```
输入：Redis ppro8:l1:{symbol} Hash
输出：PostgreSQL l1_quotes
副作用：创建表结构
不变量：不连接 PPro8，不修改 Redis 数据
失败处理：DB 连接失败时跳过本轮，下轮重新快照
```

#### L2 Writer（l2_orderbook_writer.py）

```
输入：Redis ppro8:l2:{symbol}:bids/asks Hash
输出：PostgreSQL l2_raw_{YYYY_MM_DD} + l2_book_snapshot_{YYYY_MM_DD}
副作用：维护内存 OrderBook，创建/维护分区表
不变量：不连接 PPro8，不修改 Redis 数据
失败处理：Redis 数据缺失时跳过，DB 失败时重试
```
