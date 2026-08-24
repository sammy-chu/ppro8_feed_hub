import pandas as pd

df = pd.read_csv('TOS_LRCX.BL_2026-07-15.csv')
df.columns = [c.strip().lower() for c in df.columns]

print("=== 列名 ===")
for i, c in enumerate(df.columns):
    print(f"  [{i}] '{c}'")

print("\n=== 前5行关键列 ===")
print(df.head(5).to_string())

print("\n=== tick 列值分布 ===")
if 'tick' in df.columns:
    print(df['tick'].value_counts(dropna=False).head(10))
else:
    print("没有 tick 列")

print("\n=== side 列值分布 ===")
if 'side' in df.columns:
    print(df['side'].value_counts(dropna=False).head(10))
else:
    print("没有 side 列")
