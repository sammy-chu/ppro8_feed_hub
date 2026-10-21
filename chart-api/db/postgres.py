import asyncpg
from config import DB_HOST, DB_PORT, DB_USER, DB_PASSWORD, DB_NAME, DB_MIN_SIZE, DB_MAX_SIZE

# 全局数据库连接池
pool = None

async def create_pool():
    global pool
    pool = await asyncpg.create_pool(
        host=DB_HOST,
        port=DB_PORT,
        user=DB_USER,
        password=DB_PASSWORD,
        database=DB_NAME,
        min_size=DB_MIN_SIZE,
        max_size=DB_MAX_SIZE
    )

async def close_pool():
    global pool
    if pool:
        await pool.close()

async def get_pool():
    return pool
