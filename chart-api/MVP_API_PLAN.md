# 历史 K 线查询 API 开发计划 (MVP 阶段)

## 概述
目标是基于现有的 `market_data.cm_minute_bars` PostgreSQL 数据表，构建一个提供历史 K 线数据的 API。该 API 负责查询数据库并将其转换为 Lightweight Charts 可直接使用的数据格式。

遵循 MVP（最小可行产品）原则，第一阶段仅支持通过 HTTP 获取历史数据（暂不引入 WebSocket、Redis 等实时特性）。开发将采用“小步快跑”模式，每个功能点验证通过后即进行 Git 提交。

架构目标：
```text
PPro8 -> ppro8-feed-hub -> cm_market_recorder -> PostgreSQL -> FastAPI Chart API -> Lightweight Charts
```

推荐目录结构：
```text
chart-api/
├── main.py
├── config.py
├── requirements.txt
├── api/
│   ├── __init__.py
│   └── chart.py
├── services/
│   ├── __init__.py
│   └── chart_service.py
├── db/
│   ├── __init__.py
│   └── postgres.py
└── tests/
    └── test_chart_service.py
```

---

## 阶段 1：项目结构与数据库连接池生命周期

### 要做什么
建立 FastAPI 项目的基本目录结构，并实现 PostgreSQL 的异步数据库连接池模块（配置生命周期管理）。同时，确保数据库已建立相关查询索引。

**操作细节**：
1. 创建上述目录结构。
2. 在 `db/postgres.py` 中实现 `create_pool()`, `close_pool()`, `get_pool()`，使用全局连接池。
3. 在 `main.py` 中配置 FastAPI 的 `startup` 和 `shutdown` 事件，挂载连接池的初始化和销毁。
4. 编写 `/health` 端点，测试从池中获取连接并执行简单查询（返回带有 `pool_size` 或 `database` 状态的信息）。
5. **数据库准备**：在 PostgreSQL 中为 `market_data.cm_minute_bars` 添加复合索引：
   ```sql
   CREATE INDEX IF NOT EXISTS idx_cm_minute_bars_symbol_time ON market_data.cm_minute_bars (symbol, bar_time);
   ```

### 如何验证
1. 启动 FastAPI 服务：`uvicorn main:app --reload`
2. 访问健康检查接口：`curl http://localhost:8000/health`
   期望返回：`{"status": "ok", "database": "connected"}`

### DoD (完成定义)
- [ ] 目录结构创建完毕，生命周期事件正确挂载连接池。
- [ ] `/health` 接口成功通过 `pool.acquire()` 执行了 SQL（如 `SELECT 1`）并返回 HTTP 200。
- [ ] 数据库索引已创建完毕。
- [ ] **Git 提交**：`git commit -m "feat: init chart api service and db pool lifecycle"`

---

## 阶段 2：实现数据库查询逻辑 (Service 层)

### 要做什么
在 `services/chart_service.py` 中实现核心业务逻辑，负责执行 SQL 查询并将数据库行记录转换为 Lightweight Charts 所需的 JSON 格式。返回数据将统一包含 Metadata，以便于前端处理。

**操作细节**：
1. 编写 `get_bars(symbol: str, limit: int)`。
2. 统一查询模型：为了默认获取**最新**的数据，SQL 查询必须使用 `ORDER BY bar_time DESC` 并加上 `LIMIT`。
   ```sql
   SELECT bar_time, open, high, low, close 
   FROM market_data.cm_minute_bars 
   WHERE symbol = $1 
   ORDER BY bar_time DESC 
   LIMIT $2;
   ```
3. 在 Python 中获取结果后执行 `rows.reverse()`，确保最终返回给前端的时间是升序。
4. 转换并封装 Metadata 结构：
   ```json
   {
       "symbol": "MES.U26.CM",
       "count": 1000,
       "has_more": true,
       "bars": [
           {"time": 1783670400, "open": float, "high": float, "low": float, "close": float}
       ]
   }
   ```

### 如何验证
编写临时脚本 `test_service.py` 运行查询并打印结果。检查包含的 `symbol`, `count` 等元数据，确认 `bars` 中的时间戳为整数、价格为浮点数，且 `bars` 数组内部按时间升序排列。

### DoD (完成定义)
- [ ] SQL 采用 DESC 查询获取最新数据。
- [ ] 数据转换符合 Lightweight Charts `setData` 要求的格式，并且包裹了 Metadata 外壳。
- [ ] Python 中执行了 reverse 操作保证最终升序。
- [ ] **Git 提交**：`git commit -m "feat: implement chart data service transformation"`

---

## 阶段 3：暴露 RESTful API 并添加严格参数校验

### 要做什么
在 `api/chart.py` 中创建路由，为前端提供接口，并**严格限制请求参数**，防止恶意的大规模查询或 SQL 注入风险。同时预留 `before` 和 `after` 参数供后续扩展。

**操作细节**：
1. 定义 `GET /api/chart/bars` 端点。
2. 引入 `fastapi.Query`，限制 `symbol` 长度，限制 `limit` 范围。预留分页字段。
   ```python
   from typing import Optional
   from fastapi import Query
   
   async def get_bars(
       symbol: str = Query(..., min_length=1, max_length=50),
       limit: int = Query(1000, ge=10, le=5000),
       before: Optional[int] = Query(None, description="Unix timestamp"),
       after: Optional[int] = Query(None, description="Unix timestamp")
   ):
   ```
3. 在 `main.py` 注册路由。

### 如何验证
1. 测试正常请求：`curl "http://localhost:8000/api/chart/bars?symbol=MES.U26.CM&limit=100"`
2. 测试超限请求：`curl "http://localhost:8000/api/chart/bars?symbol=M&limit=999999"`，期望返回 422 Validation Error。
3. 测试非法 Symbol：`curl "http://localhost:8000/api/chart/bars?symbol="`，期望 422。

### DoD (完成定义)
- [ ] 端点路由注册成功。
- [ ] 参数校验生效，越界 `limit` 和非法 `symbol` 被拦截。
- [ ] `before` 和 `after` 参数在接口层被接收（业务逻辑留待阶段 5）。
- [ ] **Git 提交**：`git commit -m "feat: add chart bars endpoint with validation"`

---

## 阶段 4：跨域配置与前端联调测试 (CORS)

### 要做什么
配置 CORS 以允许前端（如 localhost:3000）请求 FastAPI。

**操作细节**：
1. 在 `main.py` 中添加 `CORSMiddleware`。
2. 严格指定 `allow_origins=["http://localhost:3000"]`（根据实际前端端口配置）。

### 如何验证
在前端项目中使用 `fetch` 获取数据，解构 `const { symbol, bars, has_more } = response`，确保浏览器无 CORS 报错且能渲染图表。

### DoD (完成定义)
- [ ] CORS 配置生效。
- [ ] 前端能成功 `fetch` 数据并处理 metadata 结构。
- [ ] **Git 提交**：`git commit -m "feat: enable frontend integration via CORS"`

---

## 阶段 5：支持历史 K 线分页 / 增量加载

### 要做什么
为了支持图表向左拖动加载更老的历史数据，在 Service 层实现基于 `before` 时间戳的分页逻辑（向右实时加载的 `after` 暂不实现具体 SQL，仅留接口占位）。

**操作细节**：
1. 修改 `chart_service.py` 中的 `get_bars`，处理传入的 `before` 参数。
2. 如果传入了 `before`：
   ```sql
   SELECT bar_time, open, high, low, close 
   FROM market_data.cm_minute_bars 
   WHERE symbol = $1 AND bar_time < to_timestamp($2)
   ORDER BY bar_time DESC 
   LIMIT $3
   ```
   **注意**：无论是否带有 `before`，查询完毕后统一执行 `rows.reverse()`，返回给前端升序的 K 线。

### 如何验证
1. 先获取最新 100 条，记录最旧一条的 `time`（Unix时间戳）。
2. 将该时间戳作为 `before` 参数发起请求，验证返回的 `bars` 数据是否紧接在上一次数据之前。
3. 检查两次返回的 `bars` 数组内部都是严格升序。

### DoD (完成定义)
- [ ] Service 成功处理 `before` 参数查询历史数据。
- [ ] 无论是否传 `before`，最终返回给前端的数据始终保持时间**升序**。
- [ ] Metadata 中的 `has_more` 可根据返回条数是否等于 `limit` 进行简单的逻辑判断。
- [ ] **Git 提交**：`git commit -m "feat: support historical pagination with before param"`

---

## 未来扩展点（不在本次 MVP 范围）
1. **实时增量追加**：实现 Service 层的 `after` 逻辑，用于向右加载最新数据。
2. **WebSocket / Redis Stream**：实现毫秒级图表跳动推送。
3. **Symbol 列表接口**：提供 `GET /api/chart/symbols` 供前端选择品种。