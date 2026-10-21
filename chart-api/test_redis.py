import asyncio
from redis_client.stream import init_redis, close_redis

async def test():
    client = await init_redis()
    pong = await client.ping()
    print(f"Redis ping result: {pong}")
    await close_redis()

if __name__ == "__main__":
    asyncio.run(test())