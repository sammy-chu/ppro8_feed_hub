import os
import psycopg2
import argparse
from datetime import datetime, timezone

def get_db_conn():
    config = {
        'host':     os.getenv('DB_HOST',     'localhost'),
        'port':     int(os.getenv('DB_PORT', '5432')),
        'dbname':   os.getenv('DB_NAME',     'ppro8_market_data'),
        'user':     os.getenv('DB_USER',     'postgres'),
        'password': os.getenv('DB_PASSWORD', 'postgres'),
        'connect_timeout': 10,
    }
    return psycopg2.connect(**config)

def check_open_prices(target_date):
    """
    Compare open prices between ohlc_snapshot and tos_trades_bl for a specific date.
    Note: ohlc_snapshot usually only holds the CURRENT day's data, so this is most effective
    when target_date is today.
    """
    conn = get_db_conn()
    
    # 1. Query open prices from ohlc_snapshot
    snapshot_sql = """
        SELECT symbol, open_price
        FROM market_data.ohlc_snapshot
        WHERE open_price IS NOT NULL AND open_price > 0
    """
    
    # 2. Query derived open prices from tos_trades_bl using DISTINCT ON
    # We filter by the created_at UTC partition boundaries for the given local date
    tos_sql = """
        WITH open_data AS (
            SELECT DISTINCT ON (symbol) 
                symbol, 
                price AS tos_open_price
            FROM market_data.tos_trades_bl
            WHERE created_at >= %s::timestamptz 
              AND created_at < (%s::timestamptz + interval '1 day')
            ORDER BY symbol ASC, market_time ASC, id ASC
        )
        SELECT symbol, tos_open_price FROM open_data
    """
    
    # Create the timestamp strings for the target date (assuming UTC boundaries for partitioning logic)
    # The actual date strings passed should represent the midnight boundaries of the target day.
    target_dt_start = f"{target_date} 00:00:00+00"
    
    snapshot_data = {}
    tos_data = {}
    
    try:
        with conn.cursor() as cur:
            print(f"Loading data from market_data.ohlc_snapshot...")
            cur.execute(snapshot_sql)
            for row in cur.fetchall():
                snapshot_data[row[0]] = float(row[1])
            print(f"  Found {len(snapshot_data)} symbols in ohlc_snapshot.\n")
                
            print(f"Loading calculated open prices from market_data.tos_trades_bl for {target_date}...")
            cur.execute(tos_sql, (target_dt_start, target_dt_start))
            for row in cur.fetchall():
                tos_data[row[0]] = float(row[1])
            print(f"  Found {len(tos_data)} symbols in tos_trades_bl.\n")
                
    finally:
        conn.close()
        
    # 3. Compare the data
    print("=" * 60)
    print("COMPARISON RESULTS")
    print("=" * 60)
    
    all_symbols = set(snapshot_data.keys()) | set(tos_data.keys())
    
    match_count = 0
    diff_count = 0
    snapshot_only = 0
    tos_only = 0
    
    diff_details = []
    
    for sym in sorted(all_symbols):
        s_price = snapshot_data.get(sym)
        t_price = tos_data.get(sym)
        
        if s_price is not None and t_price is not None:
            # Check if prices match (allowing for minor floating point differences)
            if abs(s_price - t_price) < 0.0001:
                match_count += 1
            else:
                diff_count += 1
                diff_details.append((sym, s_price, t_price, abs(s_price - t_price)))
        elif s_price is not None:
            snapshot_only += 1
        elif t_price is not None:
            tos_only += 1
            
    print(f"Total symbols checked: {len(all_symbols)}")
    print(f"Exact matches: {match_count}")
    print(f"Differences found: {diff_count}")
    print(f"Only in snapshot: {snapshot_only}")
    print(f"Only in tos_trades: {tos_only}")
    
    if diff_count > 0:
        print("\n" + "-" * 60)
        print("TOP DIFFERENCES (Snapshot vs TOS)")
        print("-" * 60)
        print(f"{'Symbol':<15} | {'Snapshot Open':<15} | {'TOS Open':<15} | {'Diff'}")
        print("-" * 60)
        
        # Sort by largest difference
        diff_details.sort(key=lambda x: x[3], reverse=True)
        
        for sym, s_price, t_price, diff in diff_details[:50]: # Show up to 50 differences
            print(f"{sym:<15} | {s_price:<15.4f} | {t_price:<15.4f} | {diff:.4f}")
            
        if len(diff_details) > 50:
            print(f"... and {len(diff_details) - 50} more.")
            
    print("=" * 60)

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Compare open prices between ohlc_snapshot and tos_trades_bl")
    # Default to today's date in YYYY-MM-DD format
    default_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    parser.add_argument('--date', type=str, default=default_date, help='Target date (YYYY-MM-DD), defaults to today')
    
    args = parser.parse_args()
    
    print(f"Starting comparison for target date: {args.date}")
    check_open_prices(args.date)