"""数据加载"""
import os
import glob
import datetime
import pandas as pd


def load_csv(csv_path: str, start_time: str = '12:30', end_time: str = '16:00') -> pd.DataFrame:
    """从CSV加载K线数据。
    
    Args:
        csv_path: CSV文件路径或目录
        start_time: 开始时间 HH:MM
        end_time: 结束时间 HH:MM
    
    Returns:
        DataFrame with columns: symbol, bar_time, open, high, low, close, volume, trade_count, vwap, synthetic
    """
    if os.path.isfile(csv_path):
        files = [csv_path]
    else:
        files = glob.glob(os.path.join(csv_path, '*.csv'))

    if not files:
        print(f"未找到CSV: {csv_path}")
        return pd.DataFrame()

    dfs = []
    for f in files:
        df = pd.read_csv(f)
        dfs.append(df)
    df = pd.concat(dfs, ignore_index=True)

    # 标准化列名
    df.columns = [c.strip().strip('"').lower() for c in df.columns]

    # 解析 bar_time
    df['bar_time'] = pd.to_datetime(df['bar_time'])

    # 数值类型
    for col in ['open', 'high', 'low', 'close', 'volume', 'trade_count']:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors='coerce')
    df['volume'] = df['volume'].fillna(0).astype(int)

    if 'vwap' in df.columns:
        df['vwap'] = pd.to_numeric(df['vwap'], errors='coerce')

    # 时间过滤
    df['hhmm'] = df['bar_time'].dt.strftime('%H:%M')
    df = df[(df['hhmm'] >= start_time) & (df['hhmm'] <= end_time)].copy()
    df = df.sort_values(['symbol', 'bar_time']).reset_index(drop=True)

    return df