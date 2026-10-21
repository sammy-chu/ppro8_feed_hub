import argparse
import os
import sys
import time
import logging
from datetime import datetime
import psycopg2
import redis
import psycopg2.extras

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def main():
    parser = argparse.ArgumentParser(description="Historical Indicator Replay for Scanner Engine")
    parser.add_argument("--date", required=True, help="Trade date to replay (YYYY-MM-DD)")
    parser.add_argument("--symbol", help="Optional: specific symbol to replay")
    parser.add_argument("--speed", type=float, default=1.0, help="Playback speed multiplier (e.g., 10 for 10x)")
    
    parser.add_argument("--db-host", default=os.getenv("DB_HOST", "localhost"))
    parser.add_argument("--db-port", default=os.getenv("DB_PORT", "5432"))
    parser.add_argument("--db-name", default=os.getenv("DB_NAME", "ppro8_market_data"))
    parser.add_argument("--db-user", default=os.getenv("DB_USER", "postgres"))
    parser.add_argument("--db-pass", default=os.getenv("DB_PASSWORD", "postgres"))
    
    parser.add_argument("--redis-host", default=os.getenv("REDIS_HOST", "127.0.0.1"))
    parser.add_argument("--redis-port", type=int, default=int(os.getenv("REDIS_PORT", "6379")))
    parser.add_argument("--redis-db", type=int, default=0)
    parser.add_argument("--redis-password", default=os.getenv("REDIS_PASSWORD", None))
    
    args = parser.parse_args()
    
    logger.info(f"Connecting to DB {args.db_host}:{args.db_port}/{args.db_name}")
    try:
        conn = psycopg2.connect(
            host=args.db_host, port=args.db_port, dbname=args.db_name,
            user=args.db_user, password=args.db_pass
        )
    except Exception as e:
        logger.error(f"DB connection failed: {e}")
        sys.exit(1)
        
    logger.info(f"Connecting to Redis {args.redis_host}:{args.redis_port}/{args.redis_db}")
    try:
        r_client = redis.Redis(
            host=args.redis_host, port=args.redis_port, db=args.redis_db,
            password=args.redis_password, decode_responses=True
        )
        r_client.ping()
    except Exception as e:
        logger.error(f"Redis connection failed: {e}")
        sys.exit(1)
        
    stream_key = "ppro8:market:indicator_stream"
    
    query = """
        SELECT symbol, trade_date, bar_time, close, volume, synthetic,
               tr, atr10, atr30, ma_atr15, slope10, log_return, hv10, ma_hv15, vol10, vol60,
               hh10, ll10, range10, upper10, lower10, count_upper10, count_lower10,
               hh20, ll20, mid20, up_count20, dn_count20
        FROM market_data.minute_indicators
        WHERE trade_date = %s
    """
    params = [args.date]
    if args.symbol:
        query += " AND symbol = %s"
        params.append(args.symbol.upper())
        
    query += " ORDER BY bar_time ASC, symbol ASC"
    
    logger.info("Fetching historical indicators...")
    with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cursor:
        cursor.execute(query, params)
        rows = cursor.fetchall()
        
    if not rows:
        logger.warning(f"No data found for date {args.date}")
        sys.exit(0)
        
    logger.info(f"Found {len(rows)} records. Starting replay at {args.speed}x speed...")
    
    first_bar_time = rows[0]['bar_time']
    start_real_time = time.time()
    
    sent_count = 0
    for row in rows:
        current_bar_time = row['bar_time']
        
        # Calculate target real time for this bar
        time_diff_seconds = (current_bar_time - first_bar_time).total_seconds()
        target_real_time = start_real_time + (time_diff_seconds / args.speed)
        
        now = time.time()
        if now < target_real_time:
            time.sleep(target_real_time - now)
            
        # Prepare payload
        payload = {}
        # Generate a synthetic indicator_id since the DB doesn't have an 'id' column
        payload['indicator_id'] = f"{row['symbol']}_{int(current_bar_time.timestamp())}"
        
        for k, v in row.items():
            if v is not None:
                if isinstance(v, datetime):
                    payload[k] = v.isoformat()
                elif isinstance(v, bool):
                    payload[k] = str(v).lower()
                else:
                    payload[k] = str(v)
                    
        # XADD to Redis
        try:
            r_client.xadd(stream_key, payload)
            sent_count += 1
            if sent_count % 500 == 0:
                logger.info(f"Sent {sent_count}/{len(rows)} messages. Current bar_time: {current_bar_time}")
        except Exception as e:
            logger.error(f"Failed to send to Redis: {e}")
            
    logger.info(f"Replay finished. Total messages sent: {sent_count}")

if __name__ == "__main__":
    main()
