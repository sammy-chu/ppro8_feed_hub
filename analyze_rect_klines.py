""" 
读取 rect_kline_csv/ 中的K线CSV，计算各项指标，输出对比表格。 

用法: 
    python analyze_rect_klines.py --csv-dir ./rect_kline_csv/ --results rect_scan_results.txt 
""" 
import os 
import re 
import argparse 
import pandas as pd 
import numpy as np 

parser = argparse.ArgumentParser(description='矩形区间K线指标分析') 
parser.add_argument('--csv-dir', type=str, default='./rect_kline_csv/', help='K线CSV目录') 
parser.add_argument('--results', type=str, default='rect_scan_results.txt', help='扫描结果文件') 
parser.add_argument('--output', type=str, default='rect_analysis.csv', help='输出CSV表格') 
args = parser.parse_args() 


def parse_results(filepath: str) -> list: 
    """解析 rect_scan_results.txt""" 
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
                    'rect_start': m.group(3), 
                    'rect_end': m.group(4), 
                    'lower': float(m.group(5)), 
                    'upper': float(m.group(6)), 
                    'range_width': float(m.group(7)), 
                }) 
    return results 


def analyze_one(csv_path: str, r: dict) -> dict: 
    """对单只股票的CSV计算指标。""" 
    df = pd.read_csv(csv_path) 
    df['bar_time'] = pd.to_datetime(df['bar_time']) 
    
    # 全天数据 
    all_bars = len(df) 
    all_active = df[df['volume'] > 0] 
    total_volume_day = int(all_active['volume'].sum()) 
    
    # 矩形时段数据 
    rect_start = pd.Timestamp(f"{df['bar_time'].dt.date.iloc[0]} {r['rect_start']}:00") 
    rect_end = pd.Timestamp(f"{df['bar_time'].dt.date.iloc[0]} {r['rect_end']}:00") 
    rect_df = df[(df['bar_time'] >= rect_start) & (df['bar_time'] <= rect_end)] 
    rect_active = rect_df[rect_df['volume'] > 0] 
    
    rect_bars = len(rect_df) 
    rect_active_bars = len(rect_active) 
    rect_volume = int(rect_active['volume'].sum()) if not rect_active.empty else 0 
    rect_trades = int(rect_active['trade_count'].sum()) if 'trade_count' in rect_active.columns and not rect_active.empty else 0 
    
    # 指标计算 
    clock_duration = int((rect_end - rect_start).total_seconds() / 60) 
    bar_density = rect_active_bars / clock_duration if clock_duration > 0 else 0 
    avg_vol_per_bar = rect_volume / rect_active_bars if rect_active_bars > 0 else 0 
    avg_trades_per_bar = rect_trades / rect_active_bars if rect_active_bars > 0 else 0 
    
    # 价格统计（矩形内有量K线） 
    if not rect_active.empty: 
        price_std = float(rect_active['close'].std()) 
        price_mean = float(rect_active['close'].mean()) 
        cv = price_std / price_mean if price_mean > 0 else 0  # 变异系数 
        high_max = float(rect_active['high'].max()) 
        low_min = float(rect_active['low'].min()) 
        actual_range = high_max - low_min 
        # 区间利用率: 实际最大振幅 / 声明区间宽度 
        range_utilization = actual_range / r['range_width'] if r['range_width'] > 0 else 0 
    else: 
        price_std = cv = actual_range = range_utilization = 0 
    
    # VWAP偏离度（如果有vwap列） 
    vwap_std = 0 
    if 'vwap' in rect_active.columns and not rect_active.empty: 
        vwap_vals = pd.to_numeric(rect_active['vwap'], errors='coerce').dropna() 
        if len(vwap_vals) > 1: 
            vwap_std = float(vwap_vals.std()) 
    
    # 成交量集中度: 最大单根量 / 总量 
    vol_concentration = 0 
    if rect_volume > 0 and not rect_active.empty: 
        vol_concentration = float(rect_active['volume'].max()) / rect_volume 
    
    # 量的均匀度: volume标准差 / 均值 
    vol_cv = 0 
    if not rect_active.empty and avg_vol_per_bar > 0: 
        vol_cv = float(rect_active['volume'].std()) / avg_vol_per_bar 

    return { 
        'rank': r['rank'], 
        'symbol': r['symbol'], 
        'rect_time': f"{r['rect_start']}-{r['rect_end']}", 
        'range': f"${r['lower']:.2f}-${r['upper']:.2f}", 
        'range_width': r['range_width'], 
        'clock_min': clock_duration, 
        'active_bars': rect_active_bars, 
        'bar_density': round(bar_density, 3), 
        'total_volume': rect_volume, 
        'avg_vol_bar': round(avg_vol_per_bar, 1), 
        'total_trades': rect_trades, 
        'avg_trades_bar': round(avg_trades_per_bar, 1), 
        'price_std': round(price_std, 4), 
        'price_cv': round(cv, 6), 
        'actual_range': round(actual_range, 4), 
        'range_util': round(range_utilization, 2), 
        'vwap_std': round(vwap_std, 4), 
        'vol_concentration': round(vol_concentration, 3), 
        'vol_cv': round(vol_cv, 2), 
        'day_volume': total_volume_day, 
    } 


def main(): 
    results = parse_results(args.results) 
    print(f"解析到 {len(results)} 条记录") 

    # 找对应CSV文件 
    csv_files = {f: f for f in os.listdir(args.csv_dir) if f.endswith('.csv')} 
    
    rows = [] 
    for r in results: 
        # 匹配文件名: 001_EHGO_BL_2026-07-13.csv 
        prefix = f"{r['rank']:03d}_{r['symbol'].replace('.', '_')}_" 
        matched = [f for f in csv_files if f.startswith(prefix)] 
        if not matched: 
            print(f"  [{r['rank']}] {r['symbol']}: CSV未找到，跳过") 
            continue 
        
        csv_path = os.path.join(args.csv_dir, matched[0]) 
        try: 
            row = analyze_one(csv_path, r) 
            rows.append(row) 
        except Exception as e: 
            print(f"  [{r['rank']}] {r['symbol']}: 分析失败 {e}") 

    # 输出表格 
    out_df = pd.DataFrame(rows) 
    out_df.to_csv(args.output, index=False) 
    print(f"\n指标表格已保存: {args.output} ({len(rows)} 条)") 

    # 控制台预览 
    print(f"\n{'rank':<5}{'symbol':<10}{'time':<14}{'clk':<5}{'actB':<6}{'dens':<6}" 
          f"{'vol':<8}{'v/bar':<7}{'trades':<7}{'t/bar':<6}" 
          f"{'p_std':<8}{'rng_util':<9}{'v_conc':<7}{'v_cv':<6}{'day_vol'}") 
    print("-" * 120) 
    for row in rows: 
        print(f"{row['rank']:<5}{row['symbol']:<10}{row['rect_time']:<14}" 
              f"{row['clock_min']:<5}{row['active_bars']:<6}{row['bar_density']:<6.2f}" 
              f"{row['total_volume']:<8}{row['avg_vol_bar']:<7.0f}{row['total_trades']:<7}" 
              f"{row['avg_trades_bar']:<6.0f}" 
              f"{row['price_std']:<8.3f}{row['range_util']:<9.2f}" 
              f"{row['vol_concentration']:<7.2f}{row['vol_cv']:<6.1f}{row['day_volume']}") 


if __name__ == '__main__': 
    main() 