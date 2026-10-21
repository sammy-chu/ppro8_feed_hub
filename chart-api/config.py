import os

# 数据库连接配置
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = int(os.getenv("DB_PORT", 5432))
DB_USER = os.getenv("DB_USER", "postgres")
DB_PASSWORD = os.getenv("DB_PASSWORD", "postgres")
DB_NAME = os.getenv("DB_NAME", "ppro8_market_data")

# 连接池配置
DB_MIN_SIZE = int(os.getenv("DB_MIN_SIZE", 2))
DB_MAX_SIZE = int(os.getenv("DB_MAX_SIZE", 10))

# Redis 配置
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))
REDIS_PASSWORD = os.getenv("REDIS_PASSWORD", None)

REDIS_STREAM_NAME = "ppro8:market:minute_bars_stream"
REDIS_GROUP_NAME = "chart-api-group"
REDIS_CONSUMER_NAME = "chart-worker-1"
