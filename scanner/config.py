import os

class Config:
    REDIS_HOST = os.getenv("REDIS_HOST", "127.0.0.1")
    REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
    REDIS_DB = int(os.getenv("REDIS_DB", "0"))
    REDIS_PASSWORD = os.getenv("REDIS_PASSWORD", None)
    
    DB_HOST = os.getenv("DB_HOST", "localhost")
    DB_PORT = os.getenv("DB_PORT", "5432")
    DB_NAME = os.getenv("DB_NAME", "ppro8_market_data")
    DB_USER = os.getenv("DB_USER", "postgres")
    DB_PASS = os.getenv("DB_PASSWORD", "postgres")
    
    STREAM_KEY = "ppro8:market:indicator_stream"
    CONSUMER_GROUP = "scanner_engine_group"
    CONSUMER_NAME = "scanner_worker_1"
    
    BATCH_SIZE = 100
    BLOCK_TIME_MS = 5000
    PENDING_IDLE_TIME_MS = 300000 # 5 mins
