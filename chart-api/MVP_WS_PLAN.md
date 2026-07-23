# Chart-api WebSocket 实时 K线开发步骤 (MVP 阶段)

根据 MVP 原则，我们将采用“小步快跑”的策略，每次只实现一个核心功能，验证通过后再进行下一步。在开发过程中请频繁进行 Git 提交。

## Step 1: Redis 连接与配置引入

**要做什么：**
- 更新 `requirements.txt` 加入 Redis 依赖
- 在 `config.py` 中增加 Redis 连接相关的环境变量
- 建立 Redis 客户端单例 `redis/stream.py`

**代码片段：**

`requirements.txt` 追加：
```text
redis>=5.0.1
```

`config.py` 追加：
```python
# Redis 配置
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))
REDIS_PASSWORD = os.getenv("REDIS_PASSWORD", None)

REDIS_STREAM_NAME = "ppro8:market:minute_bars_stream"
REDIS_GROUP_NAME = "chart-api-group"
REDIS_CONSUMER_NAME = "chart-worker-1"
```

`redis/stream.py` 新建：
```python
import redis.asyncio as redis
from config import REDIS_HOST, REDIS_PORT, REDIS_PASSWORD

redis_client = None

async def init_redis():
    global redis_client
    redis_client = redis.Redis(
        host=REDIS_HOST, 
        port=REDIS_PORT, 
        password=REDIS_PASSWORD, 
        decode_responses=True
    )
    return redis_client

async def close_redis():
    global redis_client
    if redis_client:
        await redis_client.close()

def get_redis():
    return redis_client
```

**如何验证：**
1. 运行 `pip install -r requirements.txt` 安装依赖
2. 编写一个测试脚本 `test_redis.py`，调用 `init_redis` 并执行 `await redis_client.ping()`，检查是否输出 `True`。

**DoD（完成定义）：**
- 依赖安装成功。
- 能够成功连接到本地/远端 Redis 实例并返回 ping 的结果。
- Git 提交：`feat: add redis configuration and client connection`

---

## Step 2: 实现 Connection Manager (连接管理器)

**要做什么：**
- 创建 `services/connection_manager.py`，用于管理 WebSocket 连接。
- 实现连接、断开、和广播机制。

**代码片段：**

`services/connection_manager.py` 新建：
```python
from fastapi import WebSocket
import json

class ConnectionManager:
    def __init__(self):
        # 格式: {"MES.U26.CM": [websocket1, websocket2]}
        self.clients: dict[str, list[WebSocket]] = {}

    async def connect(self, symbol: str, websocket: WebSocket):
        if symbol not in self.clients:
            self.clients[symbol] = []
        self.clients[symbol].append(websocket)

    def disconnect(self, symbol: str, websocket: WebSocket):
        if symbol in self.clients and websocket in self.clients[symbol]:
            self.clients[symbol].remove(websocket)
            if not self.clients[symbol]:
                del self.clients[symbol]

    async def broadcast(self, symbol: str, bar: dict):
        if symbol in self.clients:
            for ws in self.clients[symbol]:
                try:
                    await ws.send_json(bar)
                except Exception:
                    # 如果发送失败，通常是连接已断开，这里仅忽略，由路由层的 disconnect 处理
                    pass

manager = ConnectionManager()
```

**如何验证：**
通过单元测试或简单的 Python REPL，实例化 `ConnectionManager`，测试 `connect` 和 `disconnect` 方法是否正确维护了字典结构。

**DoD（完成定义）：**
- `clients` 字典可以按 symbol 正确增删 WebSocket 对象。
- Git 提交：`feat: implement websocket connection manager`

---

## Step 3: 创建 WebSocket 端点

**要做什么：**
- 创建 `websocket/chart_ws.py`，定义 WebSocket 路由。
- 在 `main.py` 中注册该路由。

**代码片段：**

`websocket/chart_ws.py` 新建：
```python
from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from services.connection_manager import manager

router = APIRouter()

@router.websocket("/ws/chart/{symbol}")
async def chart_ws(websocket: WebSocket, symbol: str):
    await websocket.accept()
    await manager.connect(symbol, websocket)
    
    try:
        while True:
            # 保持连接，可以接收心跳或其他控制消息，目前MVP只需挂起
            await websocket.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(symbol, websocket)
```

`main.py` 追加路由：
```python
from websocket.chart_ws import router as ws_router

# ... 其他代码 ...
app.include_router(ws_router)
```

**如何验证：**
1. 启动服务 `uvicorn main:app --reload`
2. 使用浏览器的开发者工具控制台或工具 (如 wscat, postman):
   ```javascript
   let ws = new WebSocket("ws://localhost:8000/ws/chart/MES.U26.CM");
   ws.onopen = () => console.log("Connected");
   ```
3. 检查后端终端是否没有报错。

**DoD（完成定义）：**
- 可以通过 WebSocket URL 成功建立连接。
- 断开连接时不会引起服务端崩溃（通过 `WebSocketDisconnect` 捕获）。
- Git 提交：`feat: add websocket endpoint for chart`

---

## Step 4: 实现 Realtime Worker 消费 Redis Stream

**要做什么：**
- 创建 `services/realtime_service.py`，从 Redis Stream 读取数据，转换格式后进行广播。
- 在 `main.py` 的 lifespan 中启动和关闭 worker。

**代码片段：**

`services/realtime_service.py` 新建：
```python
import asyncio
import logging
from datetime import datetime
from redis.exceptions import ConnectionError
from redis.stream import get_redis
from services.connection_manager import manager
from config import REDIS_STREAM_NAME, REDIS_GROUP_NAME, REDIS_CONSUMER_NAME

logger = logging.getLogger(__name__)

async def setup_stream_group():
    redis_client = get_redis()
    try:
        # 尝试创建消费组，如果已存在则忽略
        await redis_client.xgroup_create(REDIS_STREAM_NAME, REDIS_GROUP_NAME, mkstream=True)
    except Exception as e:
        if "BUSYGROUP Consumer Group name already exists" not in str(e):
            logger.error(f"Error creating group: {e}")

def normalize_bar(msg: dict) -> dict:
    """将 Redis 消息转换为 Lightweight Charts 所需格式"""
    try:
        # 假设原始 bar_time 是 ISO8601 字符串，例如 "2026-07-10T14:30:00Z"
        # 实际情况请根据录入的数据格式调整解析
        dt = datetime.fromisoformat(msg["bar_time"].replace('Z', '+00:00'))
        return {
            "time": int(dt.timestamp()),
            "open": float(msg["open"]),
            "high": float(msg["high"]),
            "low": float(msg["low"]),
            "close": float(msg["close"]),
            "volume": float(msg.get("volume", 0))
        }
    except Exception as e:
        logger.error(f"Data normalization error: {e}")
        return None

async def realtime_worker():
    await setup_stream_group()
    redis_client = get_redis()
    
    while True:
        try:
            # 读取新消息 (阻塞模式，避免空转死循环)
            messages = await redis_client.xreadgroup(
                groupname=REDIS_GROUP_NAME,
                consumername=REDIS_CONSUMER_NAME,
                streams={REDIS_STREAM_NAME: ">"},
                count=10,
                block=2000
            )
            
            for stream_name, stream_msgs in messages:
                for message_id, msg in stream_msgs:
                    symbol = msg.get("symbol")
                    if not symbol:
                        continue
                        
                    bar = normalize_bar(msg)
                    if bar:
                        await manager.broadcast(symbol, bar)
                        
                    # 消费完必须 ACK
                    await redis_client.xack(REDIS_STREAM_NAME, REDIS_GROUP_NAME, message_id)
                    
        except ConnectionError:
            logger.warning("Redis connection lost. Retrying in 3 seconds...")
            await asyncio.sleep(3)
        except Exception as e:
            logger.error(f"Unexpected error in realtime_worker: {e}")
            await asyncio.sleep(1)
```

`main.py` 修改 lifespan 逻辑：
```python
from redis.stream import init_redis, close_redis
from services.realtime_service import realtime_worker
import asyncio

@asynccontextmanager
async def lifespan(app: FastAPI):
    await create_pool()
    await init_redis()
    
    # 启动后台实时工作协程
    worker_task = asyncio.create_task(realtime_worker())
    
    yield
    
    worker_task.cancel()
    await close_pool()
    await close_redis()
```

**如何验证：**
1. 启动 API 服务。
2. 建立一个 WebSocket 连接到 `ws://localhost:8000/ws/chart/MES.U26.CM`。
3. 通过 Redis CLI 或 redis-cli 手动往 `ppro8:market:minute_bars_stream` 插入一条消息：
   ```bash
   XADD ppro8:market:minute_bars_stream * symbol "MES.U26.CM" bar_time "2026-07-10T14:30:00Z" open 6520 high 6523 low 6519 close 6522 volume 1500
   ```
4. 观察 WebSocket 客户端是否收到了格式化好的 JSON。

**DoD（完成定义）：**
- Worker 协程可以持续运行并在后台打印/处理消息。
- Redis 连接断开能优雅重试。
- 往 Redis Stream 插入对应 symbol 的测试数据后，WebSocket 能准确实时地推送转换后的格式。
- Git 提交：`feat: add realtime worker to consume redis stream and broadcast`

---

## Step 5: 端到端联调测试

**要做什么：**
- 确保从历史 HTTP 请求（GET `/api/chart/bars`）与 WebSocket (`/ws/chart/{symbol}`) 可以无缝配合。
- 清理冗余代码和注释，统一日志。

**如何验证：**
- 客户端使用 HTTP 抓取历史。
- 客户端建立 WebSocket 监听增量更新，新来的 Bar 在 Lightweight Charts 的 `update` 方法中能正确表现（Time 字段为 Unix timestamp 且类型匹配）。

**DoD（完成定义）：**
- 完成本地环境验证，并无任何 500 / 资源泄漏。
- 最终代码 Review 通过，准备对接 React。
- Git 提交：`chore: finalize websocket MVP setup`