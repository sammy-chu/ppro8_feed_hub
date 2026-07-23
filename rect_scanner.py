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
parser.add_argument('--min-inlier-pct', type=float, default=0.80, help='矩形内K线最低比例(默认80%%)') 
parser.add_argument('--max-breach',     type=int, default=2, help='允许最大明显突破数(默认2)') 
parser.add_argument('--init-window',    type=int, default=5, help='初始窗口大小(默认5根)') 
parser.add_argument('--min-range',      type=float, default=0.10, help='最小区间宽度(默认0.10)') 
parser.add_argument('--min-active-bars',type=int, default=20, help='矩形内最少实际成交K线数(默认20)')
parser.add_argument('--min-touches',    type=int, default=2, help='单边最少独立触碰次数(默认2)')
parser.add_argument('--min-alternations',type=int, default=2, help='上下交替最少次数(默认2)')
parser.add_argument('--max-day-volume', type=int, default=0, help='全天最大成交量(0=不限)')
parser.add_argument('--plot',           action='store_true', help='是否绘制Top50的K线图')
parser.add_argument('--output-dir',     type=str, default='./rect_charts/', help='图表输出目录')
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
    """向量化优化版矩形检测。""" 
    sym_df = sym_df.sort_values('bar_time').reset_index(drop=True) 
    highs = sym_df['high'].values.astype(np.float64) 
    lows = sym_df['low'].values.astype(np.float64) 
    closes = sym_df['close'].values.astype(np.float64)
    volumes = sym_df['volume'].values.astype(np.float64)
    times = sym_df['bar_time'].values 
    n = len(sym_df) 
 
    if n < args.min_duration: 
        return [] 
 
    # 早期剪枝: 如果全局波动太大，跳过 
    global_range = highs.max() - lows.min() 
    mid_price = (highs.max() + lows.min()) / 2 
    if mid_price <= 0: 
        return [] 
 
    rectangles = [] 
    i = 0 
 
    while i <= n - args.min_duration: 
        init_end = min(i + args.init_window, n) 
        upper = float(np.median(highs[i:init_end])) 
        lower = float(np.median(lows[i:init_end])) 
        range_width = upper - lower 
        mid = (upper + lower) / 2 
        if mid <= 0 or range_width < args.min_range: 
            i += 1 
            continue 
 
        tol = calc_tolerance(mid, range_width) 
 
        # 向量化判断: 从i到末尾 
        segment_highs = highs[i:] 
        segment_lows = lows[i:] 
        high_excess = segment_highs - (upper + tol) 
        low_excess = (lower - tol) - segment_lows 
 
        # 分类 
        inlier_mask = (high_excess <= 0) & (low_excess <= 0) 
        minor_mask = ~inlier_mask & (high_excess <= tol) & (low_excess <= tol) 
        major_mask = ~inlier_mask & ~minor_mask 
 
        # 找明显突破累计>max_breach的位置 
        major_cumsum = np.cumsum(major_mask) 
        cutoff_positions = np.where(major_cumsum > args.max_breach)[0] 
        if len(cutoff_positions) > 0: 
            end_rel = cutoff_positions[0] - 1  # 截止到突破前 
        else: 
            end_rel = len(segment_highs) - 1 
 
        if end_rel < 0: 
            i += 1 
            continue 
 
        end_idx = i + end_rel 
        total_bars = end_rel + 1 
        inlier_count = int(inlier_mask[:end_rel + 1].sum()) 
        inlier_pct = inlier_count / total_bars 
        breach_count = int(major_cumsum[end_rel]) 
 
        if total_bars >= args.min_duration and inlier_pct >= args.min_inlier_pct: 
            cand_highs = segment_highs[:end_rel + 1]
            cand_lows = segment_lows[:end_rel + 1]
            cand_vols = volumes[i:end_idx + 1]
            
            active_mask = cand_vols > 0
            active_bar_count = int(np.sum(active_mask))
            
            if active_bar_count < args.min_active_bars:
                i += 1
                continue
                
            act_highs = cand_highs[active_mask]
            act_lows = cand_lows[active_mask]
            
            touch_band = max(tol, range_width * 0.15)
            high_zone = upper - touch_band
            low_zone = lower + touch_band
            
            high_touches = 0
            low_touches = 0
            alternations = 0
            was_at_high = False
            was_at_low = False
            last_touch_side = 0
            
            for h, l in zip(act_highs, act_lows):
                at_high = (h >= high_zone)
                at_low = (l <= low_zone)
                
                if at_high and not was_at_high:
                    high_touches += 1
                    if last_touch_side == -1:
                        alternations += 1
                    last_touch_side = 1
                
                if at_low and not was_at_low:
                    low_touches += 1
                    if last_touch_side == 1:
                        alternations += 1
                    last_touch_side = -1
                
                was_at_high = at_high
                was_at_low = at_low
                
            if high_touches < args.min_touches or low_touches < args.min_touches or alternations < args.min_alternations:
                i += 1
                continue
            
            # 计算持续时间
            start_ts = pd.Timestamp(times[i])
            end_ts = pd.Timestamp(times[end_idx])
            
            clock_duration_minutes = int((end_ts - start_ts).total_seconds() / 60) + 1
            
            active_indices = np.where(active_mask)[0]
            first_active_ts = pd.Timestamp(times[i + active_indices[0]])
            last_active_ts = pd.Timestamp(times[i + active_indices[-1]])
            active_duration_minutes = int((last_active_ts - first_active_ts).total_seconds() / 60) + 1

            act_closes = closes[i:end_idx+1][active_mask]
            at_upper = (act_closes >= upper - touch_band).sum()
            at_lower = (act_closes <= lower + touch_band).sum()
            close_at_edge_pct = (at_upper + at_lower) / len(act_closes) if len(act_closes) > 0 else 0

            # 单根K线覆盖率筛选 
            act_ranges = act_highs - act_lows 
            avg_bar_range = float(np.mean(act_ranges)) 
            bar_coverage = avg_bar_range / range_width if range_width > 0 else 0 

            total_volume = int(np.sum(cand_vols[active_mask]))

            rectangles.append({ 
                'start_time': start_ts, 
                'end_time': end_ts, 
                'duration_min': clock_duration_minutes, 
                'clock_duration_minutes': clock_duration_minutes,
                'active_bar_count': active_bar_count,
                'active_duration_minutes': active_duration_minutes,
                'total_volume': total_volume,
                'upper': round(upper, 4), 
                'lower': round(lower, 4), 
                'range_width': round(range_width, 4), 
                'tolerance': round(tol, 4), 
                'inlier_pct': round(inlier_pct, 4), 
                'breach_count': breach_count, 
                'high_touches': high_touches,
                'low_touches': low_touches,
                'alternations': alternations,
                'bar_coverage': round(bar_coverage, 3), 
                'close_at_edge_pct': round(close_at_edge_pct, 3),
                'total_bars': total_bars, 
            }) 
            i = end_idx + 1
        else:
            i += 1
 
    return rectangles 

def plot_top_rectangles(results: list, full_df: pd.DataFrame, output_dir: str):
    """绘制Top N结果的K线图。"""
    try:
        import mplfinance as mpf
        import matplotlib.pyplot as plt
    except ImportError:
        print("错误: 绘制K线图需要安装 mplfinance 和 matplotlib")
        return

    os.makedirs(output_dir, exist_ok=True)
    print(f"\n开始绘制 Top {len(results)} K线图...")
    
    success = 0
    for rank, r in enumerate(results, 1):
        sym = r['symbol']
        date_str = r['start_time'].strftime('%Y-%m-%d')
        
        # 提取K线
        kdf = full_df[full_df['symbol'] == sym].copy()
        if kdf.empty:
            continue
            
        kdf.set_index('bar_time', inplace=True)
        kdf = kdf.rename(columns={'open': 'Open', 'high': 'High', 'low': 'Low', 
                                  'close': 'Close', 'volume': 'Volume'})
        
        hlines = dict(hlines=[r['lower'], r['upper']], 
                      colors=['blue', 'red'], 
                      linewidths=[1.5, 1.5], 
                      linestyle='--')
                      
        vlines_list = []
        if r['start_time'] in kdf.index:
            vlines_list.append(r['start_time'])
        if r['end_time'] in kdf.index:
            vlines_list.append(r['end_time'])
            
        vlines = dict(vlines=vlines_list, colors=['green', 'red'], 
                      linewidths=[2, 2], linestyle='-') if vlines_list else {}
                      
        title = f"{sym} | {date_str} | ClkDur={r['clock_duration_minutes']}m ActBar={r['active_bar_count']} | Range=${r['lower']:.2f}-${r['upper']:.2f}"
        out_path = os.path.join(output_dir, f"{rank:02d}_{sym.replace('.', '_')}_{date_str}.png")
        
        kwargs = dict(
            type='candle',
            volume=True,
            title=title,
            style='charles',
            figsize=(20, 8),
            hlines=hlines,
            savefig=out_path,
        )
        if vlines:
            kwargs['vlines'] = vlines
            
        try:
            mpf.plot(kdf, **kwargs)
            plt.close('all')
            success += 1
            print(f"  [{rank}/{len(results)}] 保存 -> {out_path}")
        except Exception as e:
            print(f"  [{rank}/{len(results)}] 绘制失败 {sym}: {e}")
            
    print(f"绘图完成，成功: {success}")

def main(): 
    print(f"{'='*60}") 
    print(f"  稳定矩形区间扫描器") 
    print(f"  参数: duration≥{args.min_duration}min  inlier≥{args.min_inlier_pct:.0%}  max_breach={args.max_breach}  min_range≥${args.min_range:.2f}") 
    print(f"        active_bars≥{args.min_active_bars}  touches≥{args.min_touches}  alternations≥{args.min_alternations}  max_day_volume≤{args.max_day_volume}")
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
        
        # 全天成交量过滤
        day_active_mask = sym_df['volume'] > 0
        day_volume = int(sym_df[day_active_mask]['volume'].sum())
        day_active_bars = int(day_active_mask.sum())
        
        if args.max_day_volume > 0 and day_volume > args.max_day_volume:
            continue
                
        rects = detect_rectangles(sym_df, args) 
        for r in rects: 
            rect_vol_density = r['total_volume'] / r['active_bar_count'] if r['active_bar_count'] > 0 else 0
            day_vol_density = day_volume / day_active_bars if day_active_bars > 0 else 0
            vol_surge = rect_vol_density / day_vol_density if day_vol_density > 0 else 0
            
            r['symbol'] = sym 
            r['vol_surge'] = round(vol_surge, 2)
            all_results.append(r) 
 
    print(f"\n检测到 {len(all_results)} 个矩形区间:") 
    # 排序: 持续时间 × inlier比例 
    all_results.sort(key=lambda x: x['duration_min'] * x['inlier_pct'], reverse=True) 
 
    # 表格输出 
    print(f"\n{'#':<4}{'Symbol':<10}{'Time':<14}{'Range($)':<20}{'ClkDur':<8}{'ActDur':<8}{'ActBar':<8}{'Inlier%':<8}{'TchH/L/A':<10}{'BrCov':<7}{'Edge%':<7}{'VolSrg':<8}{'Breach':<8}{'Tol'}") 
    print("-" * 130) 
    for rank, r in enumerate(all_results, 1): 
        tch_str = f"{r['high_touches']}/{r['low_touches']}/{r['alternations']}"
        print(f"{rank:<4}{r['symbol']:<10}" 
              f"{r['start_time'].strftime('%H:%M')}-{r['end_time'].strftime('%H:%M'):<13} " 
              f"${r['lower']:.2f}-${r['upper']:.2f}({r['range_width']:.2f})".ljust(20) +
              f"{r['clock_duration_minutes']:<8}" 
              f"{r['active_duration_minutes']:<8}" 
              f"{r['active_bar_count']:<8}" 
              f"{r['inlier_pct']:<8.0%}" 
              f"{tch_str:<10}" 
              f"{r['bar_coverage']:<7.2f}" 
              f"{r['close_at_edge_pct']:<7.0%}" 
              f"{r['vol_surge']:<8.2f}" 
              f"{r['breach_count']:<8}" 
              f"${r['tolerance']:.3f}") 

    # 保存文件 
    out_file = f"rect_scan_results.txt" 
    with open(out_file, 'w', encoding='utf-8') as f: 
        f.write(f"稳定矩形区间扫描结果\n") 
        f.write(f"参数: duration≥{args.min_duration}min  inlier≥{args.min_inlier_pct:.0%}  max_breach={args.max_breach}  min_range≥${args.min_range:.2f}\n") 
        f.write(f"      active_bars≥{args.min_active_bars}  touches≥{args.min_touches}  alternations≥{args.min_alternations}  max_day_volume≤{args.max_day_volume}\n\n")
        for rank, r in enumerate(all_results, 1): 
            f.write(f"{rank}. {r['symbol']}  {r['start_time'].strftime('%H:%M')}-{r['end_time'].strftime('%H:%M')}  " 
                    f"${r['lower']:.2f}-${r['upper']:.2f}(${r['range_width']:.2f})  " 
                    f"ClkDur={r['clock_duration_minutes']}m  ActDur={r['active_duration_minutes']}m  ActBar={r['active_bar_count']}  "
                    f"inlier={r['inlier_pct']:.0%}  Tch(H/L/A)={r['high_touches']}/{r['low_touches']}/{r['alternations']}  BrCov={r['bar_coverage']:.2f}  "
                    f"Edge%={r['close_at_edge_pct']:.0%}  VolSrg={r['vol_surge']:.2f}  breach={r['breach_count']}\n") 
    print(f"\n结果已保存: {out_file}") 

    if args.plot:
        plot_top_rectangles(all_results, df, args.output_dir)

if __name__ == '__main__': 
    main() 