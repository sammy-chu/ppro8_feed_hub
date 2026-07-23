""" 
从 rect_scan_results.txt 解析扫描结果，导出K线CSV + 绘制K线图。 

用法: 
    python export_rect_klines.py --results rect_scan_results.txt 
    python export_rect_klines.py --results rect_scan_results.txt --top-n 50 
    python export_rect_klines.py --results rect_scan_results.txt --no-plot 
""" 
import os 
import re 
import argparse 
import pandas as pd 
import psycopg2 
import mplfinance as mpf 
import matplotlib.pyplot as plt 

parser = argparse.ArgumentParser(description='导出矩形扫描结果的K线数据并绘图') 
parser.add_argument('--results', type=str, default='rect_scan_results.txt', help='扫描结果文件') 
parser.add_argument('--top-n', type=int, default=None, help='只处理前N条(默认全部)') 
parser.add_argument('--date', type=str, default='2026-07-13', help='交易日期') 
parser.add_argument('--csv-dir', type=str, default='./rect_kline_csv/', help='CSV输出目录') 
parser.add_argument('--chart-dir', type=str, default='./rect_charts/', help='图表输出目录') 
parser.add_argument('--no-plot', action='store_true', help='只导出CSV不绘图') 
parser.add_argument('--start-time', type=str, default='08:00', help='K线起始时间') 
parser.add_argument('--end-time', type=str, default='16:00', help='K线结束时间') 
args = parser.parse_args() 

DB_CONFIG = { 
    'host':     os.getenv('DB_HOST', 'localhost'), 
    'port':     int(os.getenv('DB_PORT', '5432')), 
    'dbname':   os.getenv('DB_NAME', 'ppro8_market_data'), 
    'user':     os.getenv('DB_USER', 'postgres'), 
    'password': os.getenv('DB_PASSWORD', 'postgres'), 
} 


def parse_results(filepath: str) -> list: 
    """解析 rect_scan_results.txt 文件。""" 
    results = [] 
    pattern = re.compile( 
        r'(\d+)\.\s+(\S+)\s+(\d{2}:\d{2})-(\d{2}:\d{2})\s+' 
        r'\$([0-9.]+)-\$([0-9.]+)\(\$([0-9.]+)\)' 
    ) 
    with open(filepath, 'r', encoding='utf-8') as f: 
        for line in f: 
            m = pattern.match(line.strip()) 
            if m: 
                results.append({ 
                    'rank': int(m.group(1)), 
                    'symbol': m.group(2), 
                    'start_time': m.group(3), 
                    'end_time': m.group(4), 
                    'lower': float(m.group(5)), 
                    'upper': float(m.group(6)), 
                    'range_width': float(m.group(7)), 
                }) 
    return results 


def fetch_kline(conn, symbol: str, trade_date: str, 
                start_time: str, end_time: str) -> pd.DataFrame: 
    """从DB获取K线数据。""" 
    sql = """ 
        SELECT symbol, bar_time, open, high, low, close, volume, trade_count, vwap, synthetic 
        FROM market_data.minute_bars 
        WHERE trade_date = %s AND symbol = %s 
          AND bar_time >= %s::timestamp 
          AND bar_time <= %s::timestamp 
        ORDER BY bar_time 
    """ 
    params = [trade_date, symbol, 
              f"{trade_date} {start_time}:00", 
              f"{trade_date} {end_time}:00"] 
    return pd.read_sql(sql, conn, params=params) 


def plot_rect_kline(df: pd.DataFrame, r: dict, trade_date: str, chart_dir: str): 
    """绘制K线图 + 分时图，各一张。""" 
    plot_df = df.copy() 
    plot_df['bar_time'] = pd.to_datetime(plot_df['bar_time']) 
    plot_df = plot_df[plot_df['volume'] > 0] 
    if plot_df.empty or len(plot_df) < 3: 
        return False 

    plot_df.set_index('bar_time', inplace=True) 
    plot_df = plot_df.rename(columns={ 
        'open': 'Open', 'high': 'High', 'low': 'Low', 
        'close': 'Close', 'volume': 'Volume' 
    }) 
    plot_df[['Open', 'High', 'Low', 'Close', 'Volume']] = plot_df[['Open', 'High', 'Low', 'Close', 'Volume']].astype(float) 

    # 公共参数 
    hlines = dict(hlines=[r['lower'], r['upper']], 
                  colors=['blue', 'red'], 
                  linewidths=[1.5, 1.5], 
                  linestyle='--') 

    vlines_list = [] 
    rect_start = pd.Timestamp(f"{trade_date} {r['start_time']}:00") 
    rect_end = pd.Timestamp(f"{trade_date} {r['end_time']}:00") 
    if len(plot_df) >= 2:  # 至少2根K线才画垂直线 
        if rect_start >= plot_df.index[0] and rect_start <= plot_df.index[-1]: 
            vlines_list.append(rect_start) 
        if rect_end >= plot_df.index[0] and rect_end <= plot_df.index[-1]: 
            vlines_list.append(rect_end) 
    vlines = dict(vlines=vlines_list, colors=['green', 'orange'], 
                  linewidths=[2, 2], linestyle='-') if vlines_list else {} 

    title = (f"#{r['rank']} {r['symbol']} | {trade_date} | " 
             f"{r['start_time']}-{r['end_time']} | " 
             f"${r['lower']:.2f}-${r['upper']:.2f}(${r['range_width']:.2f})") 

    base_name = f"{r['rank']:03d}_{r['symbol'].replace('.', '_')}_{trade_date}" 

    # 1. K线图 
    kline_path = os.path.join(chart_dir, f"{base_name}_kline.png") 
    kwargs_k = dict(type='candle', volume=True, title=title + ' [K线]', 
                    style='charles', figsize=(20, 8), hlines=hlines, 
                    savefig=kline_path) 
    if vlines: 
        kwargs_k['vlines'] = vlines 
    mpf.plot(plot_df, **kwargs_k) 
    plt.close('all') 

    # 2. 分时图 
    time_path = os.path.join(chart_dir, f"{base_name}_time.png") 
    
    close_min = plot_df['Close'].min() 
    close_max = plot_df['Close'].max() 
    y1_val = close_min - (close_max - close_min) * 0.1 if close_max > close_min else close_min - 0.01 
    
    kwargs_t = dict(type='line', volume=True, title=title + ' [分时]', 
                    style='charles', figsize=(20, 6), hlines=hlines, 
                    linecolor='blue', 
                    fill_between=dict(y1=y1_val, color='lightblue', alpha=0.3), 
                    savefig=time_path) 
    if vlines: 
        kwargs_t['vlines'] = vlines 
    mpf.plot(plot_df, **kwargs_t) 
    plt.close('all') 

    return True 


def main(): 
    results = parse_results(args.results) 
    if args.top_n: 
        results = results[:args.top_n] 

    print(f"解析到 {len(results)} 条矩形记录") 
    print(f"日期: {args.date}") 
    print(f"CSV目录: {args.csv_dir}") 
    if not args.no_plot: 
        print(f"图表目录: {args.chart_dir}") 

    os.makedirs(args.csv_dir, exist_ok=True) 
    if not args.no_plot: 
        os.makedirs(args.chart_dir, exist_ok=True) 

    conn = psycopg2.connect(**DB_CONFIG) 
    success_csv = 0 
    success_plot = 0 

    for r in results: 
        sym = r['symbol'] 
        print(f"  [{r['rank']}/{len(results)}] {sym} {r['start_time']}-{r['end_time']}...", end=' ') 

        # 导出CSV 
        df = fetch_kline(conn, sym, args.date, args.start_time, args.end_time) 
        if df.empty: 
            print("无数据") 
            continue 

        csv_path = os.path.join(args.csv_dir, 
                                f"{r['rank']:03d}_{sym.replace('.', '_')}_{args.date}.csv") 
        df.to_csv(csv_path, index=False) 
        success_csv += 1 

        # 绘图 
        if not args.no_plot: 
            ok = plot_rect_kline(df, r, args.date, args.chart_dir) 
            if ok: 
                success_plot += 1 
                print(f"CSV + K线 + 分时 OK") 
            else: 
                print(f"CSV OK, 图表跳过") 
        else: 
            print(f"CSV OK") 

    conn.close() 
    print(f"\n完成! CSV: {success_csv}, 图表: {success_plot}") 


if __name__ == '__main__': 
    main() 