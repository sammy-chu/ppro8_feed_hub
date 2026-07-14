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
import numpy as np
 
parser = argparse.ArgumentParser(description='稳定矩形区间扫描器') 
parser.add_argument('--csv-dir',        type=str, default=None, help='CSV文件或目录') 
parser.add_argument('--date',           type=str, default=None, help='DB模式加载的日期 YYYY-MM-DD') 
parser.add_argument('--symbols',        type=str, default=None, help='指定股票(逗号分隔)') 
parser.add_argument('--start-time',     type=str, default='08:00', help='开始时间 HH:MM') 
parser.add_argument('--end-time',       type=str, default='16:00', help='结束时间 HH:MM') 
parser.add_argument('--min-duration',   type=int, default=10, help='最小持续分钟数(默认10)') 
parser.add_argument('--min-inlier-pct', type=float, default=0.80, help='矩形内K线最低比例(默认80%)') 
parser.add_argument('--max-breach',     type=int, default=2, help='允许最大明显突破数(默认2)') 
parser.add_argument('--init-window',    type=int, default=5, help='初始窗口大小(默认5根)') 
args = parser.parse_args() 
 
 
def load_from_db(trade_date: str, start_time: str, end_time: str, 
                 symbols: list = None) -> pd.DataFrame: 
    """从PostgreSQL加载K线数据。""" 
    try: 
        import psycopg2 
    except ImportError: 
        print("错误: psycopg2 未安装") 
        sys.exit(1) 
 
    DB_CONFIG = { 
        'host':     os.getenv('DB_HOST', 'localhost'), 
        'port':     int(os.getenv('DB_PORT', '5432')), 
        'dbname':   os.getenv('DB_NAME', 'ppro8_market_data'), 
        'user':     os.getenv('DB_USER', 'postgres'), 
        'password': os.getenv('DB_PASSWORD', 'postgres'), 
    } 
 
    conn = psycopg2.connect(**DB_CONFIG) 
    sql = """ 
        SELECT symbol, bar_time, open, high, low, close, volume, synthetic 
        FROM market_data.minute_bars 
        WHERE trade_date = %s 
          AND bar_time::time >= %s::time 
          AND bar_time::time <= %s::time 
    """ 
    params = [trade_date, start_time + ':00', end_time + ':00'] 
    if symbols: 
        sql += " AND symbol = ANY(%s)" 
        params.append(symbols) 
    sql += " ORDER BY symbol, bar_time" 
 
    df = pd.read_sql(sql, conn, params=params) 
    conn.close() 
    return df 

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
 
 
def calc_tolerance(price, range_width): 
    """自适应容差：根据股价和区间宽度动态调整。""" 
    return max(0.05, range_width * 0.10, price * 0.001) 
 
 
def detect_rectangles(sym_df: pd.DataFrame, args) -> list: 
    """ 
    检测单只股票的稳定矩形区间。 
 
    算法： 
    1. 从每个位置开始，取 init_window 根K线确定上下沿候选 
    2. 向后扩展，逐根判断 inlier/轻微突破/明显突破 
    3. 明显突破累计 > max_breach 则停止 
    4. 验证 duration 和 inlier_pct 
    """ 
    sym_df = sym_df.sort_values('bar_time').reset_index(drop=True) 
 
    # 只看有真实交易的K线来确定边界，但所有K线参与持续时间计算 
    highs = sym_df['high'].values 
    lows = sym_df['low'].values 
    times = sym_df['bar_time'].values 
    n = len(sym_df) 
 
    rectangles = [] 
    i = 0 
 
    while i <= n - args.min_duration: 
        # 初始窗口 
        init_end = min(i + args.init_window, n) 
        init_highs = highs[i:init_end] 
        init_lows = lows[i:init_end] 
 
        # 上下沿候选 = 中位数 
        upper = float(np.median(init_highs)) 
        lower = float(np.median(init_lows)) 
        range_width = upper - lower 
        mid_price = (upper + lower) / 2 
 
        # 跳过区间太窄(价格完全不动)或太宽的情况 
        if range_width < 0 or mid_price <= 0: 
            i += 1 
            continue 
 
        tol = calc_tolerance(mid_price, range_width) 
 
        # 向后扩展 
        breach_count = 0 
        end_idx = i 
        inlier_count = 0 
 
        for j in range(i, n): 
            h, l = highs[j], lows[j] 
            # 判断是否在矩形内(含容差) 
            high_excess = h - (upper + tol) 
            low_excess = (lower - tol) - l 
 
            if high_excess <= 0 and low_excess <= 0: 
                # inlier 
                inlier_count += 1 
                end_idx = j 
            elif high_excess <= tol or low_excess <= tol: 
                # 轻微突破 
                end_idx = j 
            else: 
                # 明显突破 
                breach_count += 1 
                if breach_count > args.max_breach: 
                    break 
                end_idx = j 
 
        # 验证 
        duration = end_idx - i + 1  # 分钟数(1min K线) 
        total_bars = end_idx - i + 1 
        inlier_pct = inlier_count / total_bars if total_bars > 0 else 0 
 
        if duration >= args.min_duration and inlier_pct >= args.min_inlier_pct: 
            rect = { 
                'start_time': pd.Timestamp(times[i]), 
                'end_time': pd.Timestamp(times[end_idx]), 
                'duration_min': duration, 
                'upper': round(upper, 4), 
                'lower': round(lower, 4), 
                'range_width': round(range_width, 4), 
                'tolerance': round(tol, 4), 
                'inlier_pct': round(inlier_pct, 4), 
                'breach_count': breach_count, 
                'total_bars': total_bars, 
            } 
            rectangles.append(rect) 
            # 跳到矩形结束后继续 
            i = end_idx + 1 
        else: 
            i += 1 
 
    return rectangles 

def main(): 
    print(f"{'='*60}") 
    print(f"  稳定矩形区间扫描器") 
    print(f"  参数: duration≥{args.min_duration}min  inlier≥{args.min_inlier_pct:.0%}  max_breach={args.max_breach}") 
    print(f"{'='*60}") 
 
    symbols = [s.strip().upper() for s in args.symbols.split(',')] if args.symbols else None 
    
    if args.csv_dir:
        print(f"  模式: CSV加载 ({args.csv_dir})")
        df = load_csv(args.csv_dir, symbols) 
    elif args.date:
        print(f"  模式: DB加载 ({args.date})")
        df = load_from_db(args.date, args.start_time, args.end_time, symbols)
    else:
        print("错误: 必须指定 --csv-dir 或 --date")
        sys.exit(1)
 
    if df.empty: 
        print("无数据") 
        return 
 
    print(f"  加载: {len(df)} 条K线, {df['symbol'].nunique()} 只股票") 
    print(f"  时段: {args.start_time} ~ {args.end_time}") 
    all_results = [] 
    for sym in df['symbol'].unique(): 
        sym_df = df[df['symbol'] == sym] 
        rects = detect_rectangles(sym_df, args) 
        for r in rects: 
            r['symbol'] = sym 
            all_results.append(r) 
 
    print(f"\n检测到 {len(all_results)} 个矩形区间:") 
    # 排序: 持续时间 × inlier比例 
    all_results.sort(key=lambda x: x['duration_min'] * x['inlier_pct'], reverse=True) 
 
    # 表格输出 
    print(f"\n{'#':<4}{'Symbol':<12}{'Time':<16}{'Range($)':<20}{'Duration':<10}{'Inlier%':<9}{'Breach':<8}{'Tol'}") 
    print("-" * 90) 
    for rank, r in enumerate(all_results[:50], 1): 
        print(f"{rank:<4}{r['symbol']:<12}" 
              f"{r['start_time'].strftime('%H:%M')}-{r['end_time'].strftime('%H:%M'):<9} " 
              f"${r['lower']:.2f}-${r['upper']:.2f}(${r['range_width']:.2f})  " 
              f"{r['duration_min']}min     " 
              f"{r['inlier_pct']:.0%}      {r['breach_count']:<8}" 
              f"${r['tolerance']:.3f}") 
 
    # 保存文件 
    out_file = f"rect_scan_results.txt" 
    with open(out_file, 'w', encoding='utf-8') as f: 
        f.write(f"稳定矩形区间扫描结果\n") 
        f.write(f"参数: duration≥{args.min_duration}min  inlier≥{args.min_inlier_pct:.0%}  max_breach={args.max_breach}\n\n") 
        for rank, r in enumerate(all_results[:50], 1): 
            f.write(f"{rank}. {r['symbol']}  {r['start_time'].strftime('%H:%M')}-{r['end_time'].strftime('%H:%M')}  " 
                    f"${r['lower']:.2f}-${r['upper']:.2f}(${r['range_width']:.2f})  " 
                    f"{r['duration_min']}min  inlier={r['inlier_pct']:.0%}  breach={r['breach_count']}\n") 
    print(f"\n结果已保存: {out_file}") 
 
 
if __name__ == '__main__': 
    main() 