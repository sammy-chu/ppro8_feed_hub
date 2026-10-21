from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from db.postgres import create_pool, close_pool, get_pool
from api import chart
from websocket.chart_ws import router as ws_router

from redis_client.stream import init_redis, close_redis
from services.realtime_service import realtime_worker
import asyncio

@asynccontextmanager
async def lifespan(app: FastAPI):
    # 启动时：初始化数据库连接池
    await create_pool()
    await init_redis()
    
    # 启动后台实时工作协程
    worker_task = asyncio.create_task(realtime_worker())
    
    yield
    # 关闭时：销毁连接池
    worker_task.cancel()
    await close_pool()
    await close_redis()

app = FastAPI(title="Chart API", lifespan=lifespan)

# 配置 CORS 跨域
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:3000", "http://localhost:5173", "http://localhost:8080"], # 根据前端开发端口适配，也可加更多白名单
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# 注册路由
app.include_router(chart.router)
app.include_router(ws_router)

@app.get("/health")
async def health():
    pool = await get_pool()
    if not pool:
        raise HTTPException(status_code=500, detail="Database pool not initialized")
    
    try:
        async with pool.acquire() as conn:
            # 验证连接可用性
            await conn.fetchval("SELECT 1")
            
        # 获取当前连接池中打开的连接数
        pool_size = pool.get_size()
        
        return {
            "status": "ok",
            "database": "connected",
            "pool_size": pool_size
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Database connection failed: {str(e)}")
