import psycopg2
import logging
import os
import time
import redis
from datetime import datetime, timezone

from ohlcv_aggregator import OHLCVAggregator, Bar1m
from raw_feature_calculator import RawFeatureCalculator

logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(name)s] %(message)s')
logger = logging.getLogger("OHLCVRawFeatureWriter")

UPSERT_OHLCV_SQL = """
INSERT INTO market_data.ohlcv_1m (symbol, bucket, open_price, high_price, low_price, close_price, volume, trade_count, vwap, updated_at)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
ON CONFLICT (symbol, bucket) DO UPDATE SET
    high_price = GREATEST(market_data.ohlcv_1m.high_price, EXCLUDED.high_price),
    low_price = LEAST(market_data.ohlcv_1m.low_price, EXCLUDED.low_price),
    close_price = EXCLUDED.close_price,
    volume = EXCLUDED.volume,
    trade_count = EXCLUDED.trade_count,
    vwap = EXCLUDED.vwap,
    updated_at = NOW()
"""

UPSERT_FEATURES_SQL = """
INSERT INTO market_data.raw_features_1m (
    symbol, bucket, close_price, tr, atr10, atr30, ma_atr15,
    vol10, vol60, slope_c_10, hv10, ma_hv15, updated_at
)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
ON CONFLICT (symbol, bucket) DO UPDATE SET
    close_price = EXCLUDED.close_price,
    tr = EXCLUDED.tr,
    atr10 = EXCLUDED.atr10,
    atr30 = EXCLUDED.atr30,
    ma_atr15 = EXCLUDED.ma_atr15,
    vol10 = EXCLUDED.vol10,
    vol60 = EXCLUDED.vol60,
    slope_c_10 = EXCLUDED.slope_c_10,
    hv10 = EXCLUDED.hv10,
    ma_hv15 = EXCLUDED.ma_hv15,
    updated_at = NOW()
"""

def write_ohlcv_batch(conn, bars: list):
    if not bars:
        return
    with conn.cursor() as cur:
        for bar in bars:
            cur.execute(UPSERT_OHLCV_SQL, (
                bar.symbol, bar.bucket, bar.open_price, bar.high_price,
                bar.low_price, bar.close_price, bar.volume, bar.trade_count, bar.vwap
            ))
    conn.commit()
    logger.info('[OHLCVWriter] upserted %d bars', len(bars))

def write_features_batch(conn, features: list):
    if not features:
        return
    with conn.cursor() as cur:
        for f in features:
            cur.execute(UPSERT_FEATURES_SQL, (
                f['symbol'], f['bucket'], f['close_price'],
                f.get('tr'), f.get('atr10'), f.get('atr30'), f.get('ma_atr15'),
                f.get('vol10'), f.get('vol60'), f.get('slope_c_10'),
                f.get('hv10'), f.get('ma_hv15')
            ))
    conn.commit()
    logger.info('[RawFeatureWriter] upserted %d feature rows', len(features))

def reconnect_db():
    db_url = os.environ.get("DATABASE_URL")
    if not db_url:
        logger.warning("DATABASE_URL not set. Running in dummy mode without DB.")
        return None
    try:
        conn = psycopg2.connect(db_url)
        return conn
    except Exception as e:
        logger.error(f"Failed to connect to DB: {e}")
        return None

def poll_redis(r: redis.Redis, streams: dict) -> dict:
    """Reads from Redis streams. Returns {stream_name: [(msg_id, msg_dict), ...]}"""
    try:
        # Block for 1000ms
        messages = r.xread(streams, block=1000, count=100)
        return dict(messages) if messages else {}
    except Exception as e:
        logger.error(f"Redis poll error: {e}")
        return {}

def main_loop():
    aggregator = OHLCVAggregator()
    calculator = RawFeatureCalculator()
    
    pg_conn = reconnect_db()
    
    # Initialize Redis connection
    redis_host = os.environ.get("REDIS_HOST", "127.0.0.1")
    redis_port = int(os.environ.get("REDIS_PORT", 6379))
    try:
        r = redis.Redis(host=redis_host, port=redis_port, decode_responses=True)
        r.ping()
        logger.info(f"Connected to Redis at {redis_host}:{redis_port}")
    except Exception as e:
        logger.error(f"Could not connect to Redis: {e}")
        return

    # Assuming we are listening to a known list of symbols for MVP
    # In a real scenario, this might dynamically subscribe via pattern matching or a set
    symbols = ['AAPL.BL', 'MSFT.BL', 'TSLA.BL']
    streams = {f"ppro8:tos:{sym}": "$" for sym in symbols}

    logger.info("Starting OHLCV Raw Feature Writer main loop...")
    
    while True:
        try:
            # 1. 从 Redis 读取 trades
            stream_messages = poll_redis(r, streams)
            
            completed_bars = []
            
            for stream_name, msgs in stream_messages.items():
                symbol = stream_name.split(":")[-1]
                last_id = "$"
                for msg_id, msg_data in msgs:
                    last_id = msg_id
                    try:
                        price = float(msg_data.get('price', 0))
                        size = int(msg_data.get('size', 0))
                        ts = float(msg_data.get('ts', time.time()))
                        
                        # 2. 聚合 OHLCV
                        bar = aggregator.on_trade(symbol, price, size, ts)
                        if bar:
                            completed_bars.append(bar)
                    except ValueError as e:
                        logger.error(f"Invalid data in stream {stream_name}: {msg_data} - {e}")
                        continue
                
                # Update stream cursor
                streams[stream_name] = last_id

            if completed_bars:
                # 3. 写入 OHLCV
                if pg_conn:
                    try:
                        write_ohlcv_batch(pg_conn, completed_bars)
                    except Exception as e:
                        logger.error('[OHLCVWriter] DB write failed: %s', e)
                        pg_conn = reconnect_db()
                else:
                    logger.info(f"[DryRun] Would write {len(completed_bars)} bars")
                
                # 4. 计算特征并写入
                features = [calculator.add_bar(b) for b in completed_bars]
                features = [f for f in features if f is not None]
                if features:
                    if pg_conn:
                        try:
                            write_features_batch(pg_conn, features)
                        except Exception as e:
                            logger.error('[RawFeatureWriter] DB write failed: %s', e)
                            pg_conn = reconnect_db()
                    else:
                        logger.info(f"[DryRun] Would write {len(features)} feature rows")
                        
        except KeyboardInterrupt:
            logger.info("Shutting down...")
            break
        except Exception as e:
            logger.error('[MainLoop] unexpected error: %s', e)
            time.sleep(5)

if __name__ == '__main__':
    # This will run the main loop instead of the previous static test
    main_loop()
