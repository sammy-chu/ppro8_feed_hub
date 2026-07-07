import json

def run_calculator_redis(args):
    symbols = []
    if os.path.exists(args.file):
        with open(args.file, 'r') as f:
            for line in f:
                sym = line.strip().split(',')[0].strip().upper()
                if sym and not sym.startswith('#'):
                    symbols.append(sym)
    if not symbols:
        logger.error(f"No symbols found in file: {args.file}")
        sys.exit(1)
        
    logger.info(f"Connecting to DB: {args.db_host}:{args.db_port}/{args.db_name}")
    conn = psycopg2.connect(
        host=args.db_host, port=args.db_port, dbname=args.db_name,
        user=args.db_user, password=args.db_pass
    )
    conn.autocommit = False
    
    import redis
    r_client = redis.Redis(
        host=args.redis_host, port=args.redis_port, db=args.redis_db,
        password=args.redis_password, decode_responses=True
    )
    
    stream_key = "ppro8:bars"
    try:
        r_client.xgroup_create(stream_key, args.redis_group, id='0', mkstream=True)
        logger.info(f"Created consumer group {args.redis_group} for stream {stream_key}")
    except redis.exceptions.ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise
            
    states = {sym: IndicatorState(sym) for sym in symbols}
    
    # Warmup
    logger.info("Starting Warmup from minute_bars...")
    with conn.cursor() as cursor:
        chunk_size = 500
        for i in range(0, len(symbols), chunk_size):
            chunk_symbols = symbols[i:i + chunk_size]
            logger.info(f"Warming up batch {i // chunk_size + 1} ({len(chunk_symbols)} symbols)...")
            
            cursor.execute("""
                WITH RankedBars AS (
                    SELECT symbol, trade_date, bar_time, open, high, low, close, volume, synthetic,
                           ROW_NUMBER() OVER(PARTITION BY symbol ORDER BY bar_time DESC) as rn
                    FROM market_data.minute_bars
                    WHERE symbol = ANY(%s)
                )
                SELECT symbol, trade_date, bar_time, open, high, low, close, volume, synthetic
                FROM RankedBars
                WHERE rn <= 160
                ORDER BY symbol, bar_time ASC;
            """, (chunk_symbols,))
            rows = cursor.fetchall()
            
            for r in rows:
                sym = r[0]
                bar = {
                    'trade_date': r[1], 'bar_time': r[2], 'open': float(r[3]),
                    'high': float(r[4]), 'low': float(r[5]), 'close': float(r[6]),
                    'volume': float(r[7]), 'synthetic': r[8]
                }
                _, state_upd = states[sym].calculate_indicators(bar)
                states[sym].apply_state(state_upd)
                
    logger.info("Warmup completed. Starting Redis consumer loop...")
    
    processed_bars_count = 0
    written_indicators_count = 0
    last_status_time = time.time()
    last_hb_time = time.time()
    last_bar_time = None
    
    def process_messages(messages):
        nonlocal processed_bars_count, written_indicators_count, last_bar_time
        to_insert = []
        pending_state_updates = defaultdict(list)
        msg_ids = []
        
        for msg_id, fields in messages:
            msg_ids.append(msg_id)
            sym = fields.get('symbol')
            if not sym or sym not in states:
                continue
                
            try:
                bt_str = fields['bar_time']
                if bt_str.endswith('Z'):
                    bt_str = bt_str[:-1] + '+00:00'
                bt = datetime.fromisoformat(bt_str)
                td = bt.date()
                
                bar = {
                    'trade_date': td, 'bar_time': bt,
                    'open': float(fields['open']), 'high': float(fields['high']),
                    'low': float(fields['low']), 'close': float(fields['close']),
                    'volume': float(fields['volume']),
                    'synthetic': str(fields.get('synthetic', 'false')).lower() == 'true'
                }
                
                # Check if already processed
                st_last = states[sym].last_processed_bar_time
                if st_last is not None and bar['bar_time'] <= st_last:
                    continue
                    
                indicator_row, state_upd = states[sym].calculate_indicators(bar)
                if indicator_row:
                    to_insert.append((
                        indicator_row['symbol'], indicator_row['trade_date'], indicator_row['bar_time'],
                        indicator_row['close'], indicator_row['volume'], indicator_row['synthetic'],
                        indicator_row['tr'], indicator_row['atr10'], indicator_row['atr30'],
                        indicator_row['ma_atr15'], indicator_row['atr_day5'], indicator_row['slope10'],
                        indicator_row['log_return'], indicator_row['hv10'], indicator_row['ma_hv15'],
                        indicator_row['vol10'], indicator_row['vol60'],
                        indicator_row['hh10'], indicator_row['ll10'], indicator_row['range10'],
                        indicator_row['upper10'], indicator_row['lower10'],
                        indicator_row['count_upper10'], indicator_row['count_lower10'],
                        indicator_row['hh20'], indicator_row['ll20'], indicator_row['mid20'],
                        indicator_row['up_count20'], indicator_row['dn_count20']
                    ))
                    pending_state_updates[sym].append(state_upd)
                    processed_bars_count += 1
                    last_bar_time = bt
            except Exception as e:
                logger.error(f"Error parsing message {msg_id} for {sym}: {e}")
                
        if to_insert:
            try:
                with conn.cursor() as cursor:
                    execute_values(cursor, UPSERT_SQL, to_insert, page_size=1000)
                conn.commit()
                written_indicators_count += len(to_insert)
                
                for sym, updates in pending_state_updates.items():
                    for upd in updates:
                        states[sym].apply_state(upd)
                        
                r_client.xack(stream_key, args.redis_group, *msg_ids)
            except psycopg2.Error as e:
                conn.rollback()
                logger.error(f"DB Error during UPSERT, rolling back and skipping ACK: {e}")
                raise
        else:
            if msg_ids:
                r_client.xack(stream_key, args.redis_group, *msg_ids)

    # Pending Message Recovery
    logger.info("Processing pending messages...")
    while True:
        try:
            res = r_client.xreadgroup(args.redis_group, args.redis_consumer, {stream_key: '0'}, count=args.batch_size)
            if not res or not res[0][1]:
                break
            logger.info(f"Found {len(res[0][1])} pending messages for our consumer.")
            process_messages(res[0][1])
        except psycopg2.Error:
            time.sleep(5)
        except Exception as e:
            logger.error(f"Error reading pending messages: {e}")
            break

    # Claim others' pending messages > 5 mins
    logger.info("Claiming idle pending messages...")
    while True:
        try:
            pending_info = r_client.xpending_ext(stream_key, args.redis_group, min='-', max='+', count=100, idle=300000)
            if not pending_info:
                break
            msg_ids = [p['message_id'] for p in pending_info]
            if msg_ids:
                claimed = r_client.xclaim(stream_key, args.redis_group, args.redis_consumer, min_idle_time=300000, message_ids=msg_ids)
                if claimed:
                    logger.info(f"Claimed {len(claimed)} idle pending messages.")
                    process_messages(claimed)
                else:
                    break
            else:
                break
        except Exception as e:
            logger.error(f"Error claiming idle messages: {e}")
            break

    logger.info("Entering main loop...")
    while True:
        try:
            res = r_client.xreadgroup(args.redis_group, args.redis_consumer, {stream_key: '>'}, count=args.batch_size, block=5000)
            if res and res[0][1]:
                process_messages(res[0][1])
                
            now_time = time.time()
            if now_time - last_status_time >= args.status_interval:
                logger.info(f"Status -> Processed: {processed_bars_count}, Written: {written_indicators_count}, Last Bar Time: {last_bar_time}")
                last_status_time = now_time
                
            if now_time - last_hb_time >= 10:
                r_client.set("ppro8:indicator:heartbeat", json.dumps({
                    "consumer": args.redis_consumer,
                    "last_bar_time": str(last_bar_time) if last_bar_time else "",
                    "processed": processed_bars_count,
                    "timestamp": now_time
                }))
                last_hb_time = now_time
                
        except redis.exceptions.ConnectionError as e:
            logger.error(f"Redis ConnectionError: {e}")
            time.sleep(5)
            # Reconnect will happen outside if raised, or we can just raise it
            raise
        except psycopg2.Error as e:
            logger.error(f"DB Error: {e}")
            raise


def main():
    parser = argparse.ArgumentParser(description="Minute Indicator Calculator (Redis Consumer)")
    parser.add_argument("--file", required=True, help="Whitelist file (e.g., BL.txt)")
    parser.add_argument("--batch-size", type=int, default=1000, help="Batch size for writing to DB")
    parser.add_argument("--db-host", default=os.getenv("DB_HOST", "localhost"))
    parser.add_argument("--db-port", default=os.getenv("DB_PORT", "5432"))
    parser.add_argument("--db-name", default=os.getenv("DB_NAME", "ppro8_market_data"))
    parser.add_argument("--db-user", default=os.getenv("DB_USER", "postgres"))
    parser.add_argument("--db-pass", default=os.getenv("DB_PASSWORD", "postgres"))
    
    parser.add_argument("--redis-host", default=os.getenv("REDIS_HOST", "127.0.0.1"))
    parser.add_argument("--redis-port", type=int, default=int(os.getenv("REDIS_PORT", "6379")))
    parser.add_argument("--redis-db", type=int, default=0)
    parser.add_argument("--redis-password", default=os.getenv("REDIS_PASSWORD", None))
    parser.add_argument("--redis-group", default="indicator_group")
    parser.add_argument("--redis-consumer", default="worker1")
    
    parser.add_argument("--status-interval", type=int, default=60, help="Status print interval")
    
    args = parser.parse_args()
    
    while True:
        try:
            run_calculator_redis(args)
        except KeyboardInterrupt:
            logger.info("Process interrupted by user.")
            break
        except Exception as e:
            logger.error(f"Critical error, reconnecting in 5 seconds... {e}")
            time.sleep(5)

if __name__ == "__main__":
    main()
