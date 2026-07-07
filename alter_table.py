import psycopg2
import os

conn = psycopg2.connect(
    host=os.getenv("DB_HOST", "localhost"), port=os.getenv("DB_PORT", "5432"), dbname=os.getenv("DB_NAME", "ppro8_market_data"),
    user=os.getenv("DB_USER", "postgres"), password=os.getenv("DB_PASSWORD", "postgres")
)
conn.autocommit = True
with conn.cursor() as cur:
    cur.execute("ALTER TABLE market_data.minute_indicators ADD COLUMN IF NOT EXISTS publish_status VARCHAR(20) DEFAULT 'PENDING'")
    print("Column publish_status added.")
