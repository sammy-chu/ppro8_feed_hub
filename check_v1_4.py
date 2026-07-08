import psycopg2
import os
import json

conn = psycopg2.connect(
    host=os.getenv("DB_HOST", "localhost"), port=os.getenv("DB_PORT", "5432"), dbname=os.getenv("DB_NAME", "ppro8_market_data"),
    user=os.getenv("DB_USER", "postgres"), password=os.getenv("DB_PASSWORD", "postgres")
)
with conn.cursor() as cur:
    cur.execute("SELECT COUNT(*) FROM market_data.scanner_results WHERE scanner_version = 'v1.4'")
    print(f"Total V1.4 results: {cur.fetchone()[0]}")
    
    cur.execute("SELECT scanner_type, COUNT(*) FROM market_data.scanner_results WHERE scanner_version = 'v1.4' GROUP BY scanner_type")
    print("Breakdown by type:")
    for row in cur.fetchall():
        print(f"  {row[0]}: {row[1]}")
        
    cur.execute("SELECT * FROM market_data.scanner_results WHERE scanner_version = 'v1.4' AND score = 0 ORDER BY bar_time DESC LIMIT 1")
    cols = [desc[0] for desc in cur.description]
    print("\nSample Score 0 record:")
    for row in cur.fetchall():
        d = dict(zip(cols, row))
        d['conditions'] = json.dumps(d['conditions'])
        print(d)
        
    cur.execute("SELECT * FROM market_data.scanner_results WHERE scanner_version = 'v1.4' AND score >= 75 ORDER BY bar_time DESC LIMIT 1")
    cols = [desc[0] for desc in cur.description]
    print("\nSample Score >= 75 record:")
    for row in cur.fetchall():
        d = dict(zip(cols, row))
        d['conditions'] = json.dumps(d['conditions'])
        print(d)
