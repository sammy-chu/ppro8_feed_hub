""" 
稳定矩形区间扫描器 — 基于1分钟K线 
 
检测股票在历史K线中是否形成稳定矩形区间： 
  - 最高价近似一致 
  - 最低价近似一致 
  - 持续≥10分钟 
 
用法: 
    python rect_scanner.py --csv-dir minute_bars_CSX.csv 
    python rect_scanner.py --csv-dir ./csv_pool/ --min-duration 15 
""" 
 
import os 
import sys 
import argparse 
import glob 
import pandas as pd 
 
parser = argparse.ArgumentParser(description='稳定矩形区间扫描器') 
parser.add_argument('--csv-dir',        type=str, required=True, help='CSV文件或目录') 
parser.add_argument('--symbols',        type=str, default=None, help='指定股票(逗号分隔)') 
parser.add_argument('--start-time',     type=str, default='08:00', help='开始时间 HH:MM') 
parser.add_argument('--end-time',       type=str, default='16:00', help='结束时间 HH:MM') 
parser.add_argument('--min-duration',   type=int, default=10, help='最小持续分钟数(默认10)') 
parser.add_argument('--min-inlier-pct', type=float, default=0.80, help='矩形内K线最低比例(默认80%)') 
parser.add_argument('--max-breach',     type=int, default=2, help='允许最大明显突破数(默认2)') 
parser.add_argument('--init-window',    type=int, default=5, help='初始窗口大小(默认5根)') 
args = parser.parse_args() 
 
 
def load_csv(csv_path: str, symbols: list = None) -> pd.DataFrame: 
    """加载CSV K线数据。""" 
    if os.path.isfile(csv_path): 
        files = [csv_path] 
    else: 
        files = glob.glob(os.path.join(csv_path, '*.csv')) 
    if not files: 
        print(f"未找到CSV: {csv_path}") 
        return pd.DataFrame() 
 
    dfs = [] 
    for f in files: 
        dfs.append(pd.read_csv(f)) 
    df = pd.concat(dfs, ignore_index=True) 
    df.columns = [c.strip().lower() for c in df.columns] 
 
    # 解析时间 
    df['bar_time'] = pd.to_datetime(df['bar_time']) 
 
    # 数值类型 
    for col in ['open', 'high', 'low', 'close', 'volume']: 
        if col in df.columns: 
            df[col] = pd.to_numeric(df[col], errors='coerce') 
    df['volume'] = df['volume'].fillna(0).astype(int) 
 
    # 过滤股票 
    if symbols: 
        df = df[df['symbol'].str.upper().isin([s.upper() for s in symbols])] 
 
    # 过滤时间 
    df['hhmm'] = df['bar_time'].dt.strftime('%H:%M') 
    df = df[(df['hhmm'] >= args.start_time) & (df['hhmm'] <= args.end_time)] 
 
    return df 
 
 
def main(): 
    print(f"{'='*60}") 
    print(f"  稳定矩形区间扫描器") 
    print(f"  参数: duration≥{args.min_duration}min  inlier≥{args.min_inlier_pct:.0%}  max_breach={args.max_breach}") 
    print(f"{'='*60}") 
 
    symbols = [s.strip().upper() for s in args.symbols.split(',')] if args.symbols else None 
    df = load_csv(args.csv_dir, symbols) 
 
    if df.empty: 
        print("无数据") 
        return 
 
    print(f"  加载: {len(df)} 条K线, {df['symbol'].nunique()} 只股票") 
    print(f"  时段: {args.start_time} ~ {args.end_time}") 
    # TODO: Step 2 — 矩形检测 
 
 
if __name__ == '__main__': 
    main() 