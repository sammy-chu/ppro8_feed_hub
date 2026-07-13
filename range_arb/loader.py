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
) -> pd.DataFrame:
    """从数据库加载单日K线数据。
    
    Args:
        trade_date: 日期 YYYY-MM-DD
        start_time: 开始时间 HH:MM
        end_time: 结束时间 HH:MM
        symbols: 限定股票列表(None=全部)
        table: 表名
    """
    try:
        from sqlalchemy import create_engine
    except ImportError:
        print("  sqlalchemy not installed, cannot use DB mode")
        return pd.DataFrame()
    
    import os
    db_config = {
        'host': os.getenv('DB_HOST', 'localhost'),
        'port': int(os.getenv('DB_PORT', '5432')),
        'dbname': os.getenv('DB_NAME', 'ppro8_market_data'),
        'user': os.getenv('DB_USER', 'postgres'),
        'password': os.getenv('DB_PASSWORD', 'postgres'),
    }
    
    try:
        db_url = f"postgresql://{db_config['user']}:{db_config['password']}@{db_config['host']}:{db_config['port']}/{db_config['dbname']}"
        engine = create_engine(db_url, connect_args={'connect_timeout': 30})
    except Exception as e:
        print(f"  DB connection failed: {e}")
        return pd.DataFrame()
    
    start_ts = f"{trade_date} {start_time}:00"
    end_ts = f"{trade_date} {end_time}:00"
    
    sql = f"""
        SELECT symbol, bar_time, open, high, low, close, volume, trade_count, vwap, synthetic
        FROM {table}
        WHERE trade_date = %s
          AND bar_time >= %s::timestamp
          AND bar_time <= %s::timestamp
    """
    params = [trade_date, start_ts, end_ts]
    
    if symbols:
        sql += " AND symbol = ANY(%s)"
        params.append(symbols)
    
    sql += " ORDER BY symbol, bar_time"
    
    # SQLAlchemy expects tuple for positional params
    df = pd.read_sql(sql, engine, params=tuple(params))
    engine.dispose()
    
    if not df.empty:
        df['bar_time'] = pd.to_datetime(df['bar_time'])
        for col in ['open', 'high', 'low', 'close', 'volume', 'trade_count']:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors='coerce')
        df['volume'] = df['volume'].fillna(0).astype(int)
    
    return df