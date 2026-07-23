""" 
从 events CSV 读取 Top 30 机会，从 DB 导出对应股票全天 K 线为 CSV。 
用法: 
    python export_top30_klines.py --events-csv range_arb_v2_2026-06-24_2026-07-13_events.csv 
""" 
import os 
import argparse 
import pandas as pd 
import psycopg2 
 
parser = argparse.ArgumentParser(description='导出 Top30 机会的 K 线数据为 CSV') 
parser.add_argument('--events-csv', type=str, required=True) 
parser.add_argument('--top-n', type=int, default=30) 
parser.add_argument('--output-dir', type=str, default='./kline_csv/') 
parser.add_argument('--start-time', type=str, default='08:00') 
parser.add_argument('--end-time', type=str, default='16:00') 
args = parser.parse_args() 
 
DB_CONFIG = { 
    'host':     os.getenv('DB_HOST', 'localhost'), 
    'port':     int(os.getenv('DB_PORT', '5432')), 
    'dbname':   os.getenv('DB_NAME', 'ppro8_market_data'), 
    'user':     os.getenv('DB_USER', 'postgres'), 
    'password': os.getenv('DB_PASSWORD', 'postgres'), 
} 
 
 
def get_top_opportunities(csv_path, top_n): 
    df = pd.read_csv(csv_path) 
    df = df[df['v_validated'] == True].copy() 
    df = df.sort_values('opportunity_score', ascending=False) 
    df = df.drop_duplicates(subset=['symbol', 'trade_date'], keep='first') 
    return df.head(top_n).reset_index(drop=True) 
 
 
def export_kline(conn, symbol, trade_date, start_time, end_time, output_path): 
    sql = """ 
        SELECT symbol, trade_date, bar_time, open, high, low, close, 
               volume, trade_count, vwap, synthetic 
        FROM market_data.minute_bars 
        WHERE trade_date = %s AND symbol = %s 
          AND bar_time >= %s::timestamp 
          AND bar_time <= %s::timestamp 
        ORDER BY bar_time 
    """ 
    params = [trade_date, symbol, 
              f"{trade_date} {start_time}:00", 
              f"{trade_date} {end_time}:00"] 
    df = pd.read_sql(sql, conn, params=params) 
    df.to_csv(output_path, index=False) 
    return len(df) 
 
 
def main(): 
    top = get_top_opportunities(args.events_csv, args.top_n) 
    print(f"导出 Top {len(top)} 股票 K 线数据...") 
 
    os.makedirs(args.output_dir, exist_ok=True) 
    conn = psycopg2.connect(**DB_CONFIG) 
 
    for i, row in top.iterrows(): 
        sym = row['symbol'] 
        date = row['trade_date'] 
        filename = f"{sym.replace('.', '_')}_{date}.csv" 
        out_path = os.path.join(args.output_dir, filename) 
 
        n = export_kline(conn, sym, date, args.start_time, args.end_time, out_path) 
        print(f"  [{i+1}/{len(top)}] {sym} {date} -> {n} 条K线 -> {filename}") 
 
    conn.close() 
    print(f"\n完成! CSV 保存在: {os.path.abspath(args.output_dir)}") 
 
 
if __name__ == '__main__': 
    main() 