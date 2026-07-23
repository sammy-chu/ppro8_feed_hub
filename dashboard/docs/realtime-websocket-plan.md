# Lightweight Charts 实时连接 MVP 开发计划 (Phase 3)

**开发原则说明：**
- **MVP 原则**：先打通 WebSocket 前后端数据流，实现单品种的 K 线和成交量跳动。
- **小步快跑**：分为 WebSocket 封装、组件接入、以及数据结构规范化三个小阶段。
- **Git 规范**：每个 Step 从干净状态开始，完成 DoD 后立即 commit。

---

## Step 1: 建立 WebSocket 客户端基类 (ChartSocket)
**目标**：封装带有自动重连机制的 WebSocket Client，专门负责与 FastAPI 的 `/ws/chart/{symbol}` 建立连接。

- **要做什么**：
  1. 创建目录及文件：`src/websocket/chartSocket.ts`。
  2. 提取 WebSocket 基础 URL 到 `src/config/api.ts`，例如：
     `export const WS_BASE_URL = import.meta.env.VITE_WS_BASE_URL || "ws://localhost:8000";`
  3. 在 `chartSocket.ts` 中实现 `ChartSocket` 类：
     - 提供 `connect(symbol, onMessage)` 方法。
     - 实现 `onclose` 事件中的 3000ms 自动重连机制。
     - 提供 `close()` 方法供组件卸载时调用。
- **如何验证**：
  - 代码通过 TypeScript 编译检查 (`npx tsc --noEmit`)。
  - 在 `App.tsx` 中临时实例化 `new ChartSocket().connect('MES\\U26.CM', console.log)`，观察浏览器 Network -> WS 面板是否有连接请求发出（即使后端尚未准备好，也应看到重连机制在工作）。
- **DoD (完成定义)**：
  - `ChartSocket` 类结构完整，支持回调和断线重连。
  - **Git**：执行 `git add .` 和 `git commit -m "feat: add websocket client with auto-reconnect"`。

---

## Step 2: CandleChart 组件接入实时更新 (K线 + Volume)
**目标**：利用 `ChartSocket` 接收实时数据，并驱动 Lightweight Charts 的 `candleSeries` 和 `volumeSeries` 执行 `.update()`。

- **要做什么**：
  1. 在 `src/components/Chart/CandleChart.tsx` 中引入 `ChartSocket` 和 `WS_BASE_URL`。
  2. 在现有的 `useEffect` 钩子中（或新建一个专门负责 WS 的 `useEffect`）：
     - 实例化 `const socket = new ChartSocket();`。
     - 调用 `socket.connect(symbol, (msg) => { ... })`。
  3. 在 `onMessage` 回调中解析标准数据格式（假设收到 `{ type: "bar", symbol: "...", data: { time, open, high, low, close, volume } }`）：
     - 调用 `candleSeries.update(msg.data)` 更新 K 线。
     - 计算颜色并调用 `volumeSeries.update({ time: msg.data.time, value: msg.data.volume, color: ... })` 更新成交量。
  4. **关键清理**：在 `useEffect` 的 `return` 中增加 `socket.close()`，防止重复订阅。
- **如何验证**：
  - 启动前端页面。
  - 如果后端 FastAPI 的 WS 路由和 Redis 消费者已就绪，观察页面是否会随着实盘数据自动更新最新一根蜡烛图和成交量柱子。
  - （或使用 Postman / wscat 向前端模拟发送符合格式的 JSON 字符串验证前端更新行为）。
- **DoD (完成定义)**：
  - 实时推送的数据能够利用 `.update()` 的特性（相同时间覆盖、新时间追加）正确渲染。
  - 切换 Symbol 或组件卸载时，旧的 WebSocket 连接能被正确关闭。
  - **Git**：执行 `git commit -am "feat: integrate real-time websocket updates to candle and volume series"`。

---

## Step 3: 后端 Connection Manager 与数据模型规范化建议 (架构对齐)
**目标**：这是对 FastAPI 后端的架构规整，确保前后端遵循相同的标准，避免未来接入多图表库时产生兼容问题。

- **要做什么（后端指导）**：
  1. **标准化消息结构**：确保后端推送的 JSON 统一为：
     ```json
     {
       "type": "bar",
       "symbol": "MES\\U26.CM",
       "data": { "time": 1781614380, "open": 6524, "high": 6526, "low": 6520, "close": 6526, "volume": 3000 }
     }
     ```
  2. **Connection Manager 优化**：
     将后端内存中的连接管理从单纯的 List 优化为按 Symbol 归类的字典：
     `subscriptions = { "MES\\U26.CM": { ws1, ws2 } }`
     并增加 `subscribe_count` 监控，以便未来决定是否唤醒或休眠对应 Symbol 的 Redis 消费者进程。
- **如何验证**：
  - 检查 FastAPI 后端 `ws_server.py` (或对应的连接管理器) 的实现。
  - 检查前后端打印出的 Payload 结构是否严格一致。
- **DoD (完成定义)**：
  - 架构设计文档更新，前后端协议对齐完成。
  - **Git**：此步骤若只涉及文档或纯后端，无需在前端仓提交。如果更新了前端类型定义，执行 `git commit -am "refactor: standardize websocket payload interface"`。