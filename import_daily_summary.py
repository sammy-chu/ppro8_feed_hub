import psycopg2
import csv
from datetime import datetime, timezone

conn = psycopg2.connect(
    host='192.168.31.177', port=5432,
    dbname='ppro8_market_data', user='postgres', password='postgres'
)
cur = conn.cursor()

update_time = datetime.now(timezone.utc)

with open('dailysummary_2026_07_15.csv', newline='') as f:
    reader = csv.DictReader(f)
    rows = [(
        r['symbol'], '2026-07-15',
        float(r['open']),
        float(r['close']),
        float(r['high']),
        float(r['low']),
        int(r['volume']),
        update_time
    ) for r in reader]

cur.executemany("""
    INSERT INTO market_data.daily_summary
        (symbol, trade_date, open_price, close_price, high_price, low_price, total_volume, update_time)
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (symbol, trade_date) DO UPDATE SET
        open_price   = EXCLUDED.open_price,
        close_price  = EXCLUDED.close_price,
        high_price   = EXCLUDED.high_price,
        low_price    = EXCLUDED.low_price,
        total_volume = EXCLUDED.total_volume,
        update_time  = EXCLUDED.update_time
""", rows)

conn.commit()
print(f"Upserted {len(rows)} rows for 2026-07-15")
cur.close()
conn.close()