import psycopg2
import os
import json

conn = psycopg2.connect(
    host=os.getenv("DB_HOST", "localhost"), port=os.getenv("DB_PORT", "5432"), dbname=os.getenv("DB_NAME", "ppro8_market_data"),
    user=os.getenv("DB_USER", "postgres"), password=os.getenv("DB_PASSWORD", "postgres")
)
with conn.cursor() as cur:
    cur.execute("SELECT COUNT(*) FROM market_data.scanner_results")
    print(f"Total results: {cur.fetchone()[0]}")
    
    cur.execute("SELECT scanner_type, COUNT(*) FROM market_data.scanner_results GROUP BY scanner_type")
    print("Breakdown by type:")
    for row in cur.fetchall():
        print(f"  {row[0]}: {row[1]}")
        
    cur.execute("SELECT * FROM market_data.scanner_results ORDER BY bar_time DESC LIMIT 2")
    cols = [desc[0] for desc in cur.description]
    print("\nSample records:")
    for row in cur.fetchall():
        d = dict(zip(cols, row))
        d['conditions'] = json.dumps(d['conditions']) # stringify json for printing
        print(d)
