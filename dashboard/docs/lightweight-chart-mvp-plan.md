# Lightweight Charts Frontend MVP Plan

**开发原则说明：**
- **小步快跑**：每次只实现一个核心 Phase，避免过度设计。
- **Git 规范**：每个 Phase 从干净状态开始，完成 DoD 后立即 commit。遇到阻碍可 `git reset --hard`。
- **MVP 原则**：优先打通 `PPro8 -> DB -> FastAPI -> 前端图表` 的全链路展示。

---

## Phase 1: 创建 Chart API Client
**目标**：前端能够调用 `GET /api/chart/bars`，并定义符合 lightweight-charts 规范的数据结构。

- **要做什么**：
  1. 创建 `src/config/api.ts` 配置 API Base URL：
     `export const API_BASE_URL = import.meta.env.VITE_API_BASE_URL || "http://localhost:8000";`
  2. 创建 `src/api/chart.ts`。
  3. 定义 `ChartBar` 接口（包含 `time`, `open`, `high`, `low`, `close`, `volume`）。
  4. 定义 `ChartResponse` 接口，包裹返回数据（包含 `symbol`, `timeframe`, `bars`, `has_more`）。
  5. 编写 `fetchBars` 异步函数，支持 `symbol`，默认 `limit=1000`，以及可选的 `before` 参数。使用 `${API_BASE_URL}/api/chart/bars` 进行请求。
- **如何验证**：
  - 在 `App.tsx` 中临时加入：`fetchBars("MES\\U26.CM").then(console.log)`。
  - 浏览器 Console 能打印出正确的包含 `has_more` 标志的响应对象。
- **DoD (完成定义)**：
  - API 正常返回，网络状态码 200。
  - TypeScript 类型检查通过。
  - **Git**：执行 `git commit -am "feat: create chart api client with base url config"`。

---

## Phase 2: 创建 Lightweight Chart 容器
**目标**：渲染初始的主图 K 线（Candlestick），实现整个交易平台的第一个前端数据闭环。

- **要做什么**：
  1. 安装依赖：`npm install lightweight-charts`。
  2. 建立目录和文件：`src/components/Chart/CandleChart.tsx`。
  3. 在 `useEffect` 中通过 `createChart(container)` 初始化图表。
  4. 增加窗口自适应处理：使用 `ResizeObserver` 监听容器变化，调用 `chart.applyOptions({ width, height })`。
  5. 添加 K 线系列：`const candleSeries = chart.addCandlestickSeries()`。
  6. 获取数据并加载：`const { bars } = await fetchBars(symbol); candleSeries.setData(bars)`。
  7. **重要**：在 `useEffect` 的 cleanup 函数中调用 `resizeObserver.disconnect()` 和 `chart.remove()`，防止 HMR 导致 zombie series 问题。
- **如何验证**：
  - 浏览器访问页面，修改代码触发 Vite HMR。
  - 成功显示 `MES.U26.CM` 的历史 K 线，且多次 HMR 后图表不会报错 `Cannot read property xxx of null`。
  - 调整浏览器窗口大小，K线图表能自动适应容器变化。
- **DoD (完成定义)**：
  - 图表无报错，正确挂载到 DOM，能自适应宽度。
  - 浏览器窗口缩放时 K线区域自动调整。
  - 组件卸载后 chart 实例正确销毁。
  - **Git**：执行 `git commit -am "feat: add lightweight candle chart with resize observer and cleanup"`。

---

## Phase 3: 增加 Volume 副图
**目标**：在 K 线下方增加成交量柱状图，并根据涨跌区分颜色。

- **要做什么**：
  1. 创建 `src/components/Chart/chartTheme.ts`，定义常量 `export const UP_COLOR = '#26a69a'; export const DOWN_COLOR = '#ef5350';`。
  2. 在 `CandleChart.tsx` 中新增系列：`const volumeSeries = chart.addHistogramSeries({ priceFormat: { type: 'volume' } })`。
  3. 将 API 返回的 `bars` 映射为成交量格式，并引入主题颜色计算：
     `bars.map(x => ({ time: x.time, value: x.volume, color: x.close >= x.open ? UP_COLOR : DOWN_COLOR }))`。
  4. 注入数据：`volumeSeries.setData(...)`。
- **如何验证**：
  - 刷新页面，查看 K 线图下方是否出现同步的成交量柱状图。
  - 验证上涨的 K 线对应绿柱（UP_COLOR），下跌对应红柱（DOWN_COLOR）。
- **DoD (完成定义)**：
  - Volume 柱状图正常渲染，红绿颜色计算正确。
  - 与主图时间轴完美对齐，支持同步缩放。
  - **Git**：执行 `git commit -am "feat: add colored volume panel with theme constants"`。

---

## Phase 4: 历史分页加载 (向左拖动)
**目标**：支持图表无限向前追溯历史行情，并加入请求锁防止重复触发。

- **要做什么**：
  1. 维护本地缓存 `let barsCache = []`，初次加载后 `barsCache = initialBars`。
  2. 引入请求锁：`let loadingMore = false;`。
  3. 监听图表可见范围变化：使用 `chart.timeScale().subscribeVisibleLogicalRangeChange(...)`。
  4. 判断逻辑：若 `loadingMore` 为 `true` 或 `!has_more`，直接 return；若拖动到了最左侧边缘，进入加载。
  5. 提取当前最老一根 K 线的时间戳 `oldest_time`，设置 `loadingMore = true`。
  6. 发起请求：`fetchBars(symbol, 1000, oldest_time)`。
  7. 将新数据前置追加：`barsCache = [...newBars, ...barsCache]`，然后 `candleSeries.setData(barsCache)`，最后释放锁 `loadingMore = false`。
  8. *注：MVP 阶段使用 setData 全量刷新缓存，后续优化为增量数据管理。*
- **如何验证**：
  - 向左拖动图表至数据尽头。
  - 观察 Network 面板是否只触发**一次** `before=oldest_time` 请求。
  - 页面无缝加载出更早的数据。
- **DoD (完成定义)**：
  - 结合 `has_more` 标志成功加载历史数据，不存在重复历史请求（锁机制生效）。
  - 图表视口在加载后不会发生剧烈跳动或闪烁。
  - **Git**：执行 `git commit -am "feat: support historical pagination with request lock and cache"`。

---

## Phase 5: 增加 Symbol Selector
**目标**：使 K 线组件具备通用性，支持动态切换不同合约。

- **要做什么**：
  1. 新增组件：`src/components/SymbolSelector.tsx`。
  2. 实现一个下拉框或输入框，支持选择 `MES\U26.CM`, `MNQ\U26.CM` 等。
  3. 在父组件中维护 `currentSymbol` 状态，传递给 `SymbolSelector` 和 `CandleChart`。
  4. `CandleChart` 内部监听 `symbol` 变化，触发图表数据重新加载。
- **如何验证**：
  - 在页面顶部通过选择器切换合约。
  - 验证图表数据能够正确清空并加载新合约的 K 线。
- **DoD (完成定义)**：
  - 切换品种流畅，旧数据不会残留。
  - **Git**：执行 `git commit -am "feat: add symbol selector"`。

---

## Phase 6: Chart Layout (图表布局规范化)
**目标**：为后续添加更多指标（如 EMA, MACD 等）预留结构化的布局空间。

- **要做什么**：
  1. 梳理页面结构，分为：顶部控制栏 (Symbol / Timeframe)、主图区 (K 线)、副图区 (Volume / Indicator Panels)。
  2. 调整 CSS/Flex 布局，使图表区域能响应式填满剩余空间。
  3. 规范化图表实例化逻辑，支持多 Pane 管理（如果使用轻量级图表原生的 pane 功能或自定义布局）。
- **如何验证**：
  - 缩放浏览器窗口，图表能正确调整尺寸。
  - 整体视觉符合专业交易软件的层级结构。
- **DoD (完成定义)**：
  - 页面布局规整，各区域职责清晰。
  - **Git**：执行 `git commit -am "style: normalize chart layout for indicators"`。

---

## Phase 7: 实时数据接入 (Redis Stream → WebSocket)
**目标**：打通实盘数据流，实现毫秒级 K 线跳动，不绕道数据库。

- **逻辑预留**：
  - **后端链路**：建立 WebSocket Gateway，直接订阅 Redis Stream (`ppro8:market:minute_bars_stream`)，向客户端推送。
  - **前端链路**：建立 WebSocket 连接：`/ws/chart/{symbol}`
  - 接收到 `{ "type": "bar_update", "data": { ... } }` 后，调用 `candleSeries.update(bar)` 动态刷新最新一根 K 线。
  - **当前阶段无需编写此部分代码，仅作为架构蓝图。**

