# ppro8-feed-hub — 项目概览

## 定位

**数据获取与处理项目**。负责连接 PPro8 交易终端，接收实时市场数据，完成清洗、去重、标准化后写入存储层。

## 核心职责

| 职责 | 说明 |
|------|------|
| 连接管理 | 通过 HTTP API 向 PPro8 注册订阅，管理连接生命周期 |
| UDP 数据接收 | 绑定多组 UDP 端口，接收 PPro8 推送的原始报文 |
| 协议解析 | 解析 TOS（逐笔成交）、L1（最优报价）、L2（深度行情） |
| 数据清洗 | **协议级清洗**：去重、字段标准化、时间戳对齐、无效报文丢弃 |
| 写入存储 | 标准化数据写入 Redis（实时层）→ PostgreSQL（持久层） |

> **清洗边界**：本项目只做协议级清洗（字段类型转换、空值处理、重复报文过滤）。
> 不做交易信号级清洗、策略特征计算、盘口行为判断。

### Feed 支持状态

| Feed Type | 当前状态 |
|-----------|----------|
| TOS | ✓ 已实现 |
| L1 | ✓ 已实现 |
| L2 | ✓ 已实现 |
| NEWS | ⚠ 规划中（models 已定义，Hub 解析/存储未实现） |
| IMBALANCE | ⚠ 规划中（models 已定义，未接入） |

## 不负责（职责边界红线）

**业务逻辑类：**
- 市场分析 / 信号生成
- 实时扫描条件判断（由 `scanner/` 负责）
- 策略指标计算（MA、VWAP、RSI 等）
- 盘口行为判断（大单检测、撤单分析）
- 异动检测 / volume surge（由 `volume_surge_detector` 负责）
- 新闻情绪分析 / AI 新闻处理
- 告警推送策略
- 回测逻辑

**系统边界类：**
- 前端展示 / Dashboard
- 下单 / 风控 / 仓位管理
- 跨平台数据同步（由 `local_to_cloud_sync` 负责）

> **原则**：本项目是纯数据管道。任何"读取数据后产生交易判断"的逻辑都不属于本项目。

## 项目边界声明

```
本项目边界包含：Feed Hub + Redis key 规范 + PostgreSQL Writer + 运维诊断。
本项目边界不包含：任何读取这些数据后产生交易判断的系统。
```

## 项目组件

```
ppro8_feed_hub.py        # 核心进程：订阅 + UDP 监听 + 写 Redis
ppro8_client.py          # PPro8 HTTP/UDP 客户端封装
ppro8_models.py          # 数据模型定义（L1/L2/TOS/Order 等）
ppro8_status.py          # 运维诊断工具（端口/队列/快照检查）
tos_trades_writer.py     # Redis → PostgreSQL 逐笔成交持久化
l1_quote_writer.py       # Redis → PostgreSQL L1 报价持久化
l2_orderbook_writer.py   # Redis → PostgreSQL L2 订单簿持久化
BL.txt                   # 订阅标的列表（.BL 后缀 = US 市场）
```

## 技术栈

- **语言**: Python 3.10+
- **消息中间件**: Redis（Stream / Hash / Set）
- **持久存储**: PostgreSQL（按日分区表）
- **数据源**: PPro8 API（HTTP + UDP multicast）
- **依赖**: `redis`, `requests`, `psycopg2`

## 设计原则

1. **单进程独占订阅** — 仅 Feed Hub 一个进程对 PPro8 发送订阅命令，避免多进程竞争注册状态
2. **Redis 解耦** — 所有下游消费者只读 Redis，不触碰 PPro8 订阅
3. **分批分端口** — 每 100 个标的分配一组 UDP 端口，水平可扩展
4. **心跳健康检查** — Hub 持续写入心跳，下游可据此判断数据时效性
