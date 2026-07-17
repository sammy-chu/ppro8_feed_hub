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

def load_db(
    trade_date: str,
    start_time: str = '12:30',
    end_time: str = '16:00',
    symbols: list = None,
    table: str = 'market_data.minute_bars',
    max_active_ratio: float = 0.70,
    min_active_bars: int = 5,
) -> pd.DataFrame:
    """两步加载：先预筛稀疏股票，再加载数据。"""
    import psycopg2

    db_config = {
        'host': os.getenv('DB_HOST', 'localhost'),
        'port': int(os.getenv('DB_PORT', '5432')),
        'dbname': os.getenv('DB_NAME', 'ppro8_market_data'),
        'user': os.getenv('DB_USER', 'postgres'),
        'password': os.getenv('DB_PASSWORD', 'postgres'),
        'connect_timeout': 30,
    }

    try:
        conn = psycopg2.connect(**db_config)
        cur = conn.cursor()
    except Exception as e:
        print(f"  DB connection failed: {e}")
        return pd.DataFrame()

    # Step 1: 预筛候选(如果没有指定symbols)
    if symbols:
        candidates = symbols
        print(f"  Using specified symbols: {len(candidates)}")
    else:
        scan_start_ts = f"{trade_date} {start_time}:00"
        # 用于预筛的时间段(不含lookback)
        prefilter_start = f"{trade_date} 13:00:00"  # 核心套利窗口
        prefilter_end = f"{trade_date} {end_time}:00"
        
        prefilter_sql = f"""
            SELECT symbol,
                   COUNT(*) as total_bars,
                   SUM(CASE WHEN volume > 0 THEN 1 ELSE 0 END) as active_bars
            FROM {table}
            WHERE trade_date = %s
              AND bar_time >= %s::timestamp
              AND bar_time <= %s::timestamp
            GROUP BY symbol
            HAVING SUM(CASE WHEN volume > 0 THEN 1 ELSE 0 END)::float / NULLIF(COUNT(*), 0) <= %s
               AND SUM(CASE WHEN volume > 0 THEN 1 ELSE 0 END) >= %s
        """
        print(f"  Step 1: Pre-filtering sparse symbols (active_ratio <= {max_active_ratio:.0%})...")
        cur.execute(prefilter_sql, [trade_date, prefilter_start, prefilter_end,
                                     max_active_ratio, min_active_bars])
        rows = cur.fetchall()
        candidates = [row[0] for row in rows]
        print(f"  Found {len(candidates)} candidate symbols (from {len(rows)} results)")
        
        if not candidates:
            conn.close()
            return pd.DataFrame()

    # Step 2: 加载候选股票数据
    load_start_ts = f"{trade_date} {start_time}:00"
    load_end_ts = f"{trade_date} {end_time}:00"
    
    data_sql = f"""
        SELECT symbol, bar_time, open, high, low, close, volume, trade_count, vwap, synthetic
        FROM {table}
        WHERE trade_date = %s
          AND symbol = ANY(%s)
          AND bar_time >= %s::timestamp
          AND bar_time <= %s::timestamp
        ORDER BY symbol, bar_time
    """
    print(f"  Step 2: Loading data for {len(candidates)} symbols...")
    cur.execute(data_sql, [trade_date, candidates, load_start_ts, load_end_ts])
    print("  [DEBUG] executed query")
    columns = [desc[0] for desc in cur.description]
    data = cur.fetchall()
    print("  [DEBUG] fetched all")
    conn.close()

    print("  [DEBUG] creating df")
    df = pd.DataFrame(data, columns=columns)
    print("  [DEBUG] created df")
    
    if not df.empty:
        print("  [DEBUG] converting time")
        df['bar_time'] = pd.to_datetime(df['bar_time'])
        print("  [DEBUG] converted time")
        for col in ['open', 'high', 'low', 'close', 'volume', 'trade_count']:
            if col in df.columns:
                print(f"  [DEBUG] converting {col}")
                df[col] = pd.to_numeric(df[col], errors='coerce')
        print("  [DEBUG] converting volume fillna")
        df['volume'] = df['volume'].fillna(0).astype(int)
        if 'vwap' in df.columns:
            print("  [DEBUG] converting vwap")
            df['vwap'] = pd.to_numeric(df['vwap'], errors='coerce')

    print(f"  Loaded {len(df)} bars, {df['symbol'].nunique() if not df.empty else 0} symbols", flush=True)
    return df