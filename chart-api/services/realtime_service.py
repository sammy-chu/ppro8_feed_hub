import asyncio
import logging
from datetime import datetime
from redis.exceptions import ConnectionError
from redis_client.stream import get_redis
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