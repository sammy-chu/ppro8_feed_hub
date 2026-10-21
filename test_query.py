import psycopg2
from datetime import datetime
import time

conn = psycopg2.connect(
    host="localhost",
    port="5432",
    dbname="ppro8_market_data",
    user="postgres",
    password="postgres"
)
conn.autocommit = False

chunk_syms = ["AAPL"] * 500
chunk_times = [datetime(1970, 1, 1)] * 500
batch_size = 1000

with conn.cursor() as cursor:
    print("Executing query...")
    try:
        cursor.execute("""
            WITH LastTimes AS (
                SELECT unnest(%s::varchar[]) as sym, unnest(%s::timestamp[]) as last_time
            )
            SELECT b.symbol, b.trade_date, b.bar_time, b.open, b.high, b.low, b.close, b.volume, b.synthetic
            FROM market_data.minute_bars b
            JOIN LastTimes lt ON b.symbol = lt.sym
            WHERE b.bar_time > lt.last_time
            ORDER BY b.bar_time ASC
            LIMIT %s
        """, (chunk_syms, chunk_times, batch_size))
        print("Query executed.")
        rows = cursor.fetchall()
        print("Fetched", len(rows))
    except Exception as e:
        print("Exception:", type(e), e)
    finally:
        print("Inside finally block.")
        
print("End of script.")
time.sleep(1)
