""" 
批量绘制 Top 30 机会的 K 线图 
""" 
import os 
import argparse 
import pandas as pd 
 
parser = argparse.ArgumentParser(description='绘制 Top30 机会 K线图') 
parser.add_argument('--events-csv', type=str, required=True, help='events CSV 文件路径') 
parser.add_argument('--top-n', type=int, default=30, help='取前N条') 
parser.add_argument('--output-dir', type=str, default='./kline_charts/', help='输出目录') 
parser.add_argument('--start-time', type=str, default='08:00', help='K线起始时间') 
parser.add_argument('--end-time', type=str, default='16:00', help='K线结束时间') 
args = parser.parse_args() 
 
 
def load_top_opportunities(csv_path: str, top_n: int) -> pd.DataFrame: 
    """读取 events CSV，按 opportunity_score 降序，每个 (symbol, trade_date) 取最高分。""" 
    df = pd.read_csv(csv_path) 
 
    # 仅保留验证通过的信号 
    df = df[df['v_validated'] == True].copy() 
 
    # 按 opportunity_score 降序 
    df = df.sort_values('opportunity_score', ascending=False) 
 
    # 每个 (symbol, trade_date) 取最高分 
    df = df.drop_duplicates(subset=['symbol', 'trade_date'], keep='first') 
 
    # 再按 score 排序取 top_n 
    df = df.head(top_n).reset_index(drop=True) 
    return df 

import psycopg2 
 
DB_CONFIG = { 
    'host':     os.getenv('DB_HOST', 'localhost'), 
    'port':     int(os.getenv('DB_PORT', '5432')), 
    'dbname':   os.getenv('DB_NAME', 'ppro8_market_data'), 
    'user':     os.getenv('DB_USER', 'postgres'), 
    'password': os.getenv('DB_PASSWORD', 'postgres'), 
    'connect_timeout': 30, 
} 
 
 
def fetch_kline(symbol: str, trade_date: str, start_time: str, end_time: str) -> pd.DataFrame: 
    """从 DB 获取指定股票全天 1 分钟 K 线，返回 mplfinance 兼容 DataFrame。""" 
    conn = psycopg2.connect(**DB_CONFIG) 
    sql = """ 
        SELECT bar_time, open, high, low, close, volume 
        FROM market_data.minute_bars 
        WHERE trade_date = %s 
          AND symbol = %s 
          AND bar_time >= %s::timestamp 
          AND bar_time <= %s::timestamp 
          AND synthetic = 'f' 
        ORDER BY bar_time 
    """ 
    params = [trade_date, symbol, 
              f"{trade_date} {start_time}:00", 
              f"{trade_date} {end_time}:00"] 
    df = pd.read_sql(sql, conn, params=params) 
    conn.close() 
 
    if df.empty: 
        return df 
 
    df['bar_time'] = pd.to_datetime(df['bar_time']) 
    df.set_index('bar_time', inplace=True) 
    df = df.rename(columns={'open': 'Open', 'high': 'High', 'low': 'Low', 
                            'close': 'Close', 'volume': 'Volume'}) 
    df = df.astype(float) 
    return df 
 
 
def main(): 
    top = load_top_opportunities(args.events_csv, args.top_n) 
    print(f"Top {len(top)} 机会:") 
    print(f"{'#':<4}{'Symbol':<12}{'Date':<14}{'Time':<8}{'VA':<20}{'Score'}") 
    print("-" * 60) 
    for i, row in top.iterrows(): 
        print(f"{i+1:<4}{row['symbol']:<12}{row['trade_date']:<14}" 
              f"{row['confirmed_time']:<8}" 
              f"${row['va_low']:.2f}-${row['va_high']:.2f}" 
              f"({row['range_width']:.2f})  " 
              f"{row['opportunity_score']:.1f}") 
 
    # 测试: 获取第一条记录的K线 
    first = top.iloc[0] 
    print(f"\n测试获取 K线: {first['symbol']} {first['trade_date']}") 
    kdf = fetch_kline(first['symbol'], first['trade_date'], 
                      args.start_time, args.end_time) 
    print(f"  获取 {len(kdf)} 条K线, 时间: {kdf.index[0]} ~ {kdf.index[-1]}") 
 
 
if __name__ == '__main__': 
    main()