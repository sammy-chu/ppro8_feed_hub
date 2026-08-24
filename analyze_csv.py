import csv
from datetime import datetime
import sys

csv_file = r'f:\TradingPlatform\ppro8-feed-hub\tos_trades_tr_PASEU.csv'

records = []
with open(csv_file, 'r', encoding='utf-8') as f:
    reader = csv.DictReader(f)
    for row in reader:
        try:
            # Parse trade_time HH:MM:SS.mmm
            t_str = row['trade_time']
            dt = datetime.strptime(t_str, '%H:%M:%S.%f')
            secs = dt.hour * 3600 + dt.minute * 60 + dt.second + dt.microsecond / 1e6
            
            size = int(float(row['size']))
            price = float(row['price'])
            records.append((secs, size, price, t_str))
        except Exception as e:
            pass

# Sort ascending by time
records.sort(key=lambda x: x[0])

BURST = 10.0
QUIET = 180.0
MIN_BURST_VOL = 100000
MIN_TRADES = 20
QUIET_MAX = 5000
RATIO_MIN = 10.0

max_burst_vol = 0
max_burst_trades = 0
best_candidate = None

for i, (t, size, price, t_str) in enumerate(records):
    # Calculate window metrics at time t
    b_start = t - BURST
    q_start = t - BURST - QUIET
    
    burst_vol = 0
    burst_trades = 0
    quiet_vol = 0
    
    # Very naive O(N^2) but N is small enough for 150KB CSV
    for j in range(i, -1, -1):
        tj, sj, pj, _ = records[j]
        if tj >= b_start:
            burst_vol += sj
            burst_trades += 1
        elif tj >= q_start:
            quiet_vol += sj
        else:
            break
            
    if burst_vol > max_burst_vol:
        max_burst_vol = burst_vol
        max_burst_trades = burst_trades
        
    burst_rate = burst_vol / BURST
    quiet_rate = quiet_vol / QUIET
    ratio = (burst_rate / quiet_rate) if quiet_rate > 0 else 999999
    
    # Check if it meets criteria
    if burst_vol >= MIN_BURST_VOL and burst_trades >= MIN_TRADES and quiet_vol <= QUIET_MAX and ratio >= RATIO_MIN:
        print(f"Triggered at {t_str}: burst_vol={burst_vol}, trades={burst_trades}, quiet_vol={quiet_vol}, ratio={ratio}")
        best_candidate = (t_str, burst_vol, burst_trades, quiet_vol, ratio)

print(f"--- Analysis Summary ---")
print(f"Total trades parsed: {len(records)}")
print(f"Max burst volume in any 10s window: {max_burst_vol}")
print(f"Max burst trades in that window: {max_burst_trades}")

# Let's find the best window that came close to MIN_BURST_VOL
best_close = None
max_v = 0
for i, (t, size, price, t_str) in enumerate(records):
    b_start = t - BURST
    q_start = t - BURST - QUIET
    burst_vol = 0; burst_trades = 0; quiet_vol = 0
    for j in range(i, -1, -1):
        tj, sj, pj, _ = records[j]
        if tj >= b_start:
            burst_vol += sj; burst_trades += 1
        elif tj >= q_start:
            quiet_vol += sj
        else:
            break
    if burst_vol > max_v:
        max_v = burst_vol
        best_close = (t_str, burst_vol, burst_trades, quiet_vol)
        
if best_close:
    print(f"Highest volume 10s window ended at {best_close[0]}:")
    print(f"  - Burst Vol: {best_close[1]} (needs >= {MIN_BURST_VOL})")
    print(f"  - Burst Trades: {best_close[2]} (needs >= {MIN_TRADES})")
    print(f"  - Quiet Vol: {best_close[3]} (needs <= {QUIET_MAX})")
