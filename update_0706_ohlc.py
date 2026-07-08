import csv
import os
import psycopg2
from psycopg2.extras import execute_values

DB_CONFIG = {
    'host':     os.getenv('DB_HOST',     '192.168.31.177'),
    'port':     int(os.getenv('DB_PORT', '5432')),
    'dbname':   os.getenv('DB_NAME',     'ppro8_market_data'),
    'user':     os.getenv('DB_USER',     'postgres'),
    'password': os.getenv('DB_PASSWORD', 'postgres'),
    'connect_timeout': 10,
}

CSV_FILE = r'f:\TradingPlatform\ppro8-feed-hub\0701OCHLV.csv'
TRADE_DATE = '2026-07-01'

# 使用 UPSERT 方法，如果不存在则插入(此时 total_volume 为空或来自CSV)，如果存在则只更新 OHLC
UPDATE_SQL = """
    INSERT INTO market_data.daily_summary (
        symbol, trade_date, open_price, close_price, low_price, high_price, update_time
    )
    SELECT
        unnest(%s::text[])    AS symbol,
        %s::date              AS trade_date,
        unnest(%s::numeric[]) AS open_price,
        unnest(%s::numeric[]) AS close_price,
        unnest(%s::numeric[]) AS low_price,
        unnest(%s::numeric[]) AS high_price,
        NOW() AT TIME ZONE 'UTC' AS update_time
    ON CONFLICT (symbol, trade_date)
    DO UPDATE SET
        open_price   = EXCLUDED.open_price,
        close_price  = EXCLUDED.close_price,
        low_price    = EXCLUDED.low_price,
        high_price   = EXCLUDED.high_price,
        update_time  = EXCLUDED.update_time
        -- 故意不写 total_volume = EXCLUDED.total_volume，保留原有成交量
"""

def main():
    if not os.path.exists(CSV_FILE):
        print(f"找不到 CSV 文件: {CSV_FILE}")
        return

    symbols = []
    open_prices = []
    close_prices = []
    low_prices = []
    high_prices = []

    # 1. 读取 CSV 数据
    with open(CSV_FILE, 'r', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        for row in reader:
            # 过滤掉缺失价格的数据
            if not row['open_price'] or not row['close_price']:
                continue
                
            symbols.append(row['symbol'])
            open_prices.append(float(row['open_price']))
            close_prices.append(float(row['close_price']))
            low_prices.append(float(row['low_price']))
            high_prices.append(float(row['high_price']))

    total_records = len(symbols)
    print(f"从 CSV 成功读取了 {total_records} 条有效记录，准备更新到数据库...")

    if total_records == 0:
        return

    # 2. 连接数据库并批量更新
    conn = None
    try:
        conn = psycopg2.connect(**DB_CONFIG)
        conn.autocommit = False
        
        with conn.cursor() as cur:
            cur.execute(UPDATE_SQL, (
                symbols, 
                TRADE_DATE,
                open_prices, 
                close_prices, 
                low_prices, 
                high_prices
            ))
            updated_count = cur.rowcount
            
        conn.commit()
        print(f"成功更新了 {updated_count} 条记录到 market_data.daily_summary (日期: {TRADE_DATE})")
        print("注意: 没有在目标表中找到匹配 (symbol, trade_date) 的记录将被跳过，且未修改成交量数据。")

    except Exception as e:
        if conn:
            conn.rollback()
        print(f"数据库更新失败: {e}")
    finally:
        if conn:
            conn.close()

if __name__ == '__main__':
    main()
