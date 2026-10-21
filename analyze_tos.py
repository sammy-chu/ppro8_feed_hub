import pandas as pd

df = pd.read_csv('TOS_LRCX.BL_2026-07-15.csv')
df.columns = [c.strip().lower() for c in df.columns]
today = '2026-07-15'
df['ts'] = pd.to_datetime(today + ' ' + df['trade_time'].astype(str).str.strip(), errors='coerce')
df['price'] = pd.to_numeric(df['price'], errors='coerce')
df['size']  = pd.to_numeric(df['size'],  errors='coerce').fillna(0).astype(int)
df['side']  = df['tick'].fillna('').str.strip().str.upper()
df = df.dropna(subset=['ts','price']).sort_values('ts').reset_index(drop=True)

# 按分钟统计
df['minute'] = df['ts'].dt.floor('1min')
grp = df.groupby('minute').agg(
    trades=('price','count'),
    vol=('size','sum'),
    hi=('price','max'),
    lo=('price','min'),
    buy_vol=('size', lambda x: x[df.loc[x.index,'side']=='U'].sum()),
    sell_vol=('size', lambda x: x[df.loc[x.index,'side']=='D'].sum()),
).reset_index()
grp['range'] = (grp['hi'] - grp['lo']).round(2)
grp['buy_pct'] = (grp['buy_vol'] / grp['vol'].replace(0,1) * 100).round(0).astype(int)

# 标注特殊区间
def label(t):
    h = t.hour * 60 + t.minute
    if h < 8*60+32:  return '预热'
    if h < 9*60+30:  return '早盘'
    if h < 12*60:    return '上午'
    if h < 13*60:    return '中午'
    if h == 13*60:   return '*** 事件 ***'
    return '下午'

grp['段'] = grp['minute'].apply(label)

print("=== 全天逐分钟成交统计 ===")
print(f"{'时间':^8} {'笔':>5} {'量':>6} {'波幅':>6} {'买%':>5}  {'段'}")
print('-' * 55)
for _, r in grp.iterrows():
    print(f"{r['minute'].strftime('%H:%M'):^8} {int(r['trades']):>5} {int(r['vol']):>6} "
          f"{r['range']:>6.2f} {r['buy_pct']:>4}%  {r['段']}")

# 关键统计
print("\n=== 关键区间对比 ===")
for label_, start, end in [
    ('开盘段 08:30-08:45', '08:30', '08:45'),
    ('上午低流量 09:30-12:00', '09:30', '12:00'),
    ('事件前30min 12:30-13:00', '12:30', '13:00'),
    ('事件段 13:00-13:05', '13:00', '13:05'),
    ('事件后 13:05-13:30', '13:05', '13:30'),
]:
    mask = (df['ts'] >= pd.Timestamp(f'2026-07-15 {start}')) & \
           (df['ts'] <  pd.Timestamp(f'2026-07-15 {end}'))
    seg = df[mask]
    if seg.empty:
        print(f"  {label_}: 无数据")
        continue
    dur_min = (seg['ts'].max() - seg['ts'].min()).total_seconds() / 60
    trades_per_min = len(seg) / max(dur_min, 0.1)
    vol_per_min = seg['size'].sum() / max(dur_min, 0.1)
    buy_pct = seg[seg['side']=='U']['size'].sum() / max(seg['size'].sum(),1) * 100
    print(f"  {label_}")
    print(f"    笔数={len(seg)}  量={seg['size'].sum()}  "
          f"笔/分={trades_per_min:.1f}  量/分={vol_per_min:.0f}  "
          f"买占{buy_pct:.0f}%  "
          f"价格={seg['price'].min():.2f}~{seg['price'].max():.2f}")
