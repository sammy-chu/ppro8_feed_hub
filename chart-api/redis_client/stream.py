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