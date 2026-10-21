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

import mplfinance as mpf 
import matplotlib.pyplot as plt 
from datetime import datetime 
 
 
def plot_one(df: pd.DataFrame, symbol: str, trade_date: str, 
             va_low: float, va_high: float, confirmed_time: str, 
             score: float, output_path: str): 
    """绘制带区间标注的 K 线图并保存。""" 
    if df.empty: 
        print(f"  [SKIP] {symbol} {trade_date}: 无数据") 
        return False 
 
    # 区间水平线 
    hlines = dict(hlines=[va_low, va_high], 
                  colors=['blue', 'red'], 
                  linewidths=[1.5, 1.5], 
                  linestyle='--') 
 
    # confirmed_time 垂直线 
    vlines_list = [] 
    try: 
        ct = pd.Timestamp(f"{trade_date} {confirmed_time}:00") 
        if ct in df.index or (df.index[0] <= ct <= df.index[-1]): 
            vlines_list.append(ct) 
    except Exception: 
        pass 
 
    vlines = dict(vlines=vlines_list, colors=['green'], 
                  linewidths=[2], linestyle='-') if vlines_list else {} 
 
    title = f"{symbol} | {trade_date} | Score={score:.0f} | VA=${va_low:.2f}-${va_high:.2f}" 
 
    kwargs = dict( 
        type='candle', 
        volume=True, 
        title=title, 
        style='charles', 
        figsize=(20, 8), 
        hlines=hlines, 
        savefig=output_path, 
    ) 
    if vlines: 
        kwargs['vlines'] = vlines 
 
    mpf.plot(df, **kwargs) 
    plt.close('all') 
    return True 
 
 
def main(): 
    top = load_top_opportunities(args.events_csv, args.top_n) 
    print(f"Top {len(top)} 机会，开始绘制 K 线图...") 
    print(f"输出目录: {args.output_dir}\n") 
 
    os.makedirs(args.output_dir, exist_ok=True) 
 
    success = 0 
    failed = 0 
 
    for i, row in top.iterrows(): 
        rank = i + 1 
        sym = row['symbol'] 
        date = row['trade_date'] 
        print(f"  [{rank}/{len(top)}] {sym} {date} (score={row['opportunity_score']:.0f})...", end=' ') 
 
        try: 
            kdf = fetch_kline(sym, date, args.start_time, args.end_time) 
            out_path = os.path.join(args.output_dir, 
                                    f"{rank:02d}_{sym.replace('.', '_')}_{date}.png") 
            ok = plot_one(kdf, sym, date, 
                          row['va_low'], row['va_high'], 
                          str(row['confirmed_time']), 
                          row['opportunity_score'], out_path) 
            if ok: 
                print("OK") 
                success += 1 
            else: 
                print("SKIP (no data)") 
                failed += 1 
        except Exception as e: 
            print(f"FAIL: {e}") 
            failed += 1 
 
    print(f"\n完成! 成功: {success}, 失败: {failed}") 
    print(f"图表保存在: {os.path.abspath(args.output_dir)}") 
 
 
if __name__ == '__main__': 
    main()