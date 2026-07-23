import argparse
import os
import sys
import psycopg2
from datetime import datetime, timedelta
import math

from minute_indicator_calculator import IndicatorState

def run_test(args):
    conn = psycopg2.connect(
        host=args.db_host, port=args.db_port, dbname=args.db_name,
        user=args.db_user, password=args.db_pass
    )
    
    sym = args.symbol.upper()
    print(f"Testing Indicator Replay for {sym}...")
    
    with conn.cursor() as cursor:
        # Get the latest trade date for this symbol
        cursor.execute("""
            SELECT MAX(trade_date) FROM market_data.minute_bars WHERE symbol = %s
        """, (sym,))
        res = cursor.fetchone()
        if not res or not res[0]:
            print(f"No bars found for {sym}")
            return
            
        trade_date = res[0]
        print(f"Latest trade date: {trade_date}")
        
        # Load 160 historical bars before this trade date for warmup
        cursor.execute("""
            SELECT bar_time, open, high, low, close, volume, synthetic
            FROM market_data.minute_bars
            WHERE symbol = %s AND trade_date < %s
            ORDER BY bar_time DESC
            LIMIT 160
        """, (sym, trade_date))
        warmup_rows = cursor.fetchall()
        warmup_rows.reverse()
        
        state = IndicatorState(sym)
        for r in warmup_rows:
            bar = {
                'trade_date': trade_date, # dummy for warmup
                'bar_time': r[0], 'open': float(r[1]), 'high': float(r[2]),
                'low': float(r[3]), 'close': float(r[4]), 'volume': float(r[5]),
                'synthetic': r[6]
            }
            _, state_upd = state.calculate_indicators(bar)
            state.apply_state(state_upd)
            
        print(f"Warmed up with {len(warmup_rows)} bars.")
        
        # Load test day bars
        cursor.execute("""
            SELECT bar_time, open, high, low, close, volume, synthetic
            FROM market_data.minute_bars
            WHERE symbol = %s AND trade_date = %s
            ORDER BY bar_time ASC
        """, (sym, trade_date))
        test_rows = cursor.fetchall()
        
        # Load DB indicators for the test day
        cursor.execute("""
            SELECT bar_time, close, volume, atr10, hv10, slope10, tr
            FROM market_data.minute_indicators
            WHERE symbol = %s AND trade_date = %s
            ORDER BY bar_time ASC
        """, (sym, trade_date))
        db_ind_rows = cursor.fetchall()
        db_inds = {r[0]: r for r in db_ind_rows}
        
    print(f"Loaded {len(test_rows)} bars and {len(db_inds)} DB indicators for test day.")
    
    match_count = 0
    mismatch_count = 0
    
    for r in test_rows:
        bar = {
            'trade_date': trade_date,
            'bar_time': r[0], 'open': float(r[1]), 'high': float(r[2]),
            'low': float(r[3]), 'close': float(r[4]), 'volume': float(r[5]),
            'synthetic': r[6]
        }
        
        calc_ind, state_upd = state.calculate_indicators(bar)
        state.apply_state(state_upd)
        
        bt = r[0]
        if bt not in db_inds:
            # We don't complain if DB is missing some (maybe real-time hasn't processed)
            continue
            
        db_r = db_inds[bt]
        db_close, db_vol, db_atr10, db_hv10, db_slope10, db_tr = db_r[1:]
        
        # Compare
        errors = []
        if calc_ind['close'] is not None and db_close is not None and abs(calc_ind['close'] - float(db_close)) > 0:
            errors.append(f"close {calc_ind['close']} != {db_close}")
        if calc_ind['volume'] is not None and db_vol is not None and abs(calc_ind['volume'] - float(db_vol)) > 0:
            errors.append(f"volume {calc_ind['volume']} != {db_vol}")
        if calc_ind['atr10'] is not None and db_atr10 is not None and abs(calc_ind['atr10'] - float(db_atr10)) > 1e-6:
            errors.append(f"atr10 {calc_ind['atr10']} != {db_atr10}")
        if calc_ind['hv10'] is not None and db_hv10 is not None and abs(calc_ind['hv10'] - float(db_hv10)) > 1e-8:
            errors.append(f"hv10 {calc_ind['hv10']} != {db_hv10}")
        if calc_ind['slope10'] is not None and db_slope10 is not None and abs(calc_ind['slope10'] - float(db_slope10)) > 1e-8:
            errors.append(f"slope10 {calc_ind['slope10']} != {db_slope10}")
            
        if errors:
            print(f"Mismatch at {bt}: {', '.join(errors)}")
            mismatch_count += 1
        else:
            match_count += 1
            
    print(f"\nTest Summary for {sym}:")
    print(f"Matches: {match_count}")
    print(f"Mismatches: {mismatch_count}")
    
    if mismatch_count == 0:
        print("✅ Replay exactness verified.")
    else:
        print("❌ Replay exactness failed.")

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--symbol", required=True)
    parser.add_argument("--db-host", default=os.getenv("DB_HOST", "localhost"))
    parser.add_argument("--db-port", default=os.getenv("DB_PORT", "5432"))
    parser.add_argument("--db-name", default=os.getenv("DB_NAME", "ppro8_market_data"))
    parser.add_argument("--db-user", default=os.getenv("DB_USER", "postgres"))
    parser.add_argument("--db-pass", default=os.getenv("DB_PASSWORD", "postgres"))
    
    args = parser.parse_args()
    run_test(args)
