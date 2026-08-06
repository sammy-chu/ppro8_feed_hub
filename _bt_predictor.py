import pandas as pd
from datetime import datetime
import time

import shoot_star_predictor_tr

class DummyArgs:
    win_secs = 10
    base_secs = 60
    
shoot_star_predictor_tr.args = DummyArgs()

print("Loading CSV...")
df = pd.read_csv('CWENE.csv')
df['clean_time'] = df['local_time'].astype(str).str.replace(r'\.-1f.*', '', regex=True)
df['dt'] = pd.to_datetime(df['clean_time'], format='%d/%m/%Y %H:%M:%S', errors='coerce')
df = df.dropna(subset=['dt', 'price', 'size']).sort_values('dt')
df['ts'] = df['dt'].astype('int64') // 10**9

sym = 'CWENE.TR'

print("Simulating tick stream...")
last_eval_time = 0
for _, row in df.iterrows():
    ts = row['ts']
    price = row['price']
    size = row['size']
    
    shoot_star_predictor_tr._on_tick(sym, ts, price, size)
    
    # 模拟每秒检查一次
    if ts > last_eval_time:
        feats = shoot_star_predictor_tr._calc_features(sym, ts)
        if feats:
            dt_str = datetime.utcfromtimestamp(ts).strftime('%H:%M:%S')
            if '15:16:' in dt_str or '18:20:' in dt_str or '18:21:' in dt_str:
                print(f"[{dt_str}] Inefficiency: {feats['inefficiency']:>10.0f} | Delta: {feats['delta']:>8} | Vol: {feats['win_vol']:>8} | PriceBurst: {feats['price_burst']:>6.2f}%")
        shoot_star_predictor_tr.check_and_alert(feats)
        last_eval_time = ts
