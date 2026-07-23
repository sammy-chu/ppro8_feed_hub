import time
import logging
import redis
import psycopg2
from .config import Config
from .writer import ScannerResultWriter

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class ScannerEngine:
    def __init__(self):
        self.r_client = redis.Redis(
            host=Config.REDIS_HOST, port=Config.REDIS_PORT, db=Config.REDIS_DB,
            password=Config.REDIS_PASSWORD, decode_responses=True
        )
        self.writer = ScannerResultWriter()
        self.scanners = []
        
        self._setup_redis()
        
    def _setup_redis(self):
        try:
            self.r_client.xgroup_create(Config.STREAM_KEY, Config.CONSUMER_GROUP, id='0', mkstream=True)
            logger.info(f"Created consumer group {Config.CONSUMER_GROUP}")
        except redis.exceptions.ResponseError as e:
            if "BUSYGROUP" not in str(e):
                raise
                
    def register_scanner(self, scanner_instance):
        self.scanners.append(scanner_instance)
        logger.info(f"Registered scanner: {scanner_instance.name} ({scanner_instance.version})")
        
    def _process_messages(self, messages):
        results_to_write = []
        msg_ids = []
        
        for msg_id, fields in messages:
            msg_ids.append(msg_id)
            
            # evaluate each scanner
            for scanner in self.scanners:
                try:
                    res = scanner.evaluate(fields)
                    if res is not None and 'score' in res:
                        bar_time_val = fields.get('bar_time')
                        # Only proceed if we have a valid bar_time string (cannot be null for DB constraint)
                        if not bar_time_val or bar_time_val in ('None', 'null', ''):
                            continue
                            
                        results_to_write.append({
                            'symbol': fields.get('symbol', 'UNKNOWN'),
                            'timeframe': fields.get('timeframe', '1min'), # default to 1min if not in stream
                            'bar_time': bar_time_val,
                            'scanner_type': scanner.name,
                            'scanner_version': scanner.version,
                            'score': res['score'],
                            'conditions': res.get('conditions', {})
                        })
                except Exception as e:
                    logger.error(f"Scanner {scanner.name} error on msg {msg_id}: {e}")
                    
        # write results
        if results_to_write:
            try:
                self.writer.write_results(results_to_write)
            except psycopg2.Error:
                # db error, don't ack, let pending catch it
                return
                
        # ack
        if msg_ids:
            self.r_client.xack(Config.STREAM_KEY, Config.CONSUMER_GROUP, *msg_ids)
            
    def _process_pending(self):
        logger.info("Processing pending messages...")
        while True:
            try:
                res = self.r_client.xreadgroup(Config.CONSUMER_GROUP, Config.CONSUMER_NAME, {Config.STREAM_KEY: '0'}, count=Config.BATCH_SIZE)
                if not res or not res[0][1]:
                    break
                self._process_messages(res[0][1])
            except Exception as e:
                logger.error(f"Error processing pending: {e}")
                break
                
    def _claim_idle_messages(self):
        logger.info("Claiming idle pending messages...")
        while True:
            try:
                pending_info = self.r_client.xpending_range(Config.STREAM_KEY, Config.CONSUMER_GROUP, min='-', max='+', count=100, idle=Config.PENDING_IDLE_TIME_MS)
                if not pending_info:
                    break
                msg_ids = [p['message_id'] for p in pending_info]
                if msg_ids:
                    claimed = self.r_client.xclaim(Config.STREAM_KEY, Config.CONSUMER_GROUP, Config.CONSUMER_NAME, min_idle_time=Config.PENDING_IDLE_TIME_MS, message_ids=msg_ids)
                    if claimed:
                        self._process_messages(claimed)
                    else:
                        break
                else:
                    break
            except Exception as e:
                logger.error(f"Error claiming idle messages: {e}")
                break

    def run(self):
        self._process_pending()
        self._claim_idle_messages()
        
        logger.info("Starting main scanner loop...")
        while True:
            try:
                res = self.r_client.xreadgroup(Config.CONSUMER_GROUP, Config.CONSUMER_NAME, {Config.STREAM_KEY: '>'}, count=Config.BATCH_SIZE, block=Config.BLOCK_TIME_MS)
                if res and res[0][1]:
                    self._process_messages(res[0][1])
            except redis.exceptions.ConnectionError as e:
                logger.error(f"Redis ConnectionError: {e}")
                time.sleep(5)
                while True:
                    try:
                        self.r_client.ping()
                        logger.info("Reconnected to Redis.")
                        break
                    except Exception:
                        time.sleep(5)

if __name__ == "__main__":
    from .scanners.breakout import BreakoutScanner
    from .scanners.range import RangeScanner
    
    engine = ScannerEngine()
    engine.register_scanner(BreakoutScanner())
    engine.register_scanner(RangeScanner())
    
    try:
        engine.run()
    except KeyboardInterrupt:
        logger.info("Scanner engine stopped.")
