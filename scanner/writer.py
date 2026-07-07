import psycopg2
from psycopg2.extras import execute_values
import logging
from .config import Config
import json

logger = logging.getLogger(__name__)

class ScannerResultWriter:
    def __init__(self):
        self.conn = psycopg2.connect(
            host=Config.DB_HOST, port=Config.DB_PORT, dbname=Config.DB_NAME,
            user=Config.DB_USER, password=Config.DB_PASS
        )
        self.conn.autocommit = False
        self._init_db()

    def _init_db(self):
        with self.conn.cursor() as cur:
            cur.execute("""
            CREATE TABLE IF NOT EXISTS market_data.scanner_results (
                id BIGSERIAL PRIMARY KEY,
                symbol TEXT NOT NULL,
                timeframe VARCHAR(10) NOT NULL,
                bar_time TIMESTAMPTZ NOT NULL,
                scanner_type VARCHAR(50) NOT NULL,
                scanner_version VARCHAR(20) NOT NULL,
                score SMALLINT NOT NULL,
                conditions JSONB NOT NULL,
                detected_at TIMESTAMPTZ DEFAULT NOW()
            );
            """)
            cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_scanner_results_sym_time ON market_data.scanner_results (symbol, timeframe, bar_time DESC);
            """)
            cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_scanner_results_type_det ON market_data.scanner_results (scanner_type, detected_at DESC);
            """)
        self.conn.commit()

    def write_results(self, results):
        if not results:
            return
            
        sql = """
        INSERT INTO market_data.scanner_results (
            symbol, timeframe, bar_time, scanner_type, scanner_version, score, conditions
        ) VALUES %s
        """
        
        values = []
        for r in results:
            values.append((
                r['symbol'],
                r['timeframe'],
                r['bar_time'],
                r['scanner_type'],
                r['scanner_version'],
                r['score'],
                json.dumps(r['conditions'])
            ))
            
        try:
            with self.conn.cursor() as cur:
                execute_values(cur, sql, values, page_size=1000)
            self.conn.commit()
            logger.info(f"Wrote {len(values)} scanner results to DB.")
        except psycopg2.Error as e:
            self.conn.rollback()
            logger.error(f"Failed to write scanner results: {e}")
            raise
