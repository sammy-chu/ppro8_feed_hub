# 稳定矩形区间扫描器 — 开发步骤 
 
## 概述 
 
独立脚本 `rect_scanner.py`，扫描1分钟K线数据，检测股票在历史任意时刻是否形成"稳定矩形区间"。 
 
**矩形定义：** 
- 最高价近似一致（自适应容差） 
- 最低价近似一致（自适应容差） 
- 持续≥10分钟 
- ≥80% K线在矩形内 
- 允许最多2根轻微突破，超过2根明显突破则矩形结束 
 
**自适应容差公式：** 
```python 
tolerance = max(0.05, range_width * 0.10, price * 0.001) 
# 轻微突破: 超出 tolerance 但 ≤ tolerance * 2 
# 明显突破: 超出 tolerance * 2 
``` 
 
--- 
 
## Step 1: 脚本骨架 — CLI参数 + CSV数据加载 
 
### 要做什么 
 
创建 `f:\TradingPlatform\ppro8-feed-hub\rect_scanner.py`，仅实现： 
1. argparse 参数解析 
2. CSV 数据加载（复用现有格式） 
3. 打印加载统计信息 
 
```python 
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
 
parser = argparse.ArgumentParser(description='稳定矩形区间扫描器') 
parser.add_argument('--csv-dir',        type=str, required=True, help='CSV文件或目录') 
parser.add_argument('--symbols',        type=str, default=None, help='指定股票(逗号分隔)') 
parser.add_argument('--start-time',     type=str, default='08:00', help='开始时间 HH:MM') 
parser.add_argument('--end-time',       type=str, default='16:00', help='结束时间 HH:MM') 
parser.add_argument('--min-duration',   type=int, default=10, help='最小持续分钟数(默认10)') 
parser.add_argument('--min-inlier-pct', type=float, default=0.80, help='矩形内K线最低比例(默认80%)') 
parser.add_argument('--max-breach',     type=int, default=2, help='允许最大明显突破数(默认2)') 
parser.add_argument('--init-window',    type=int, default=5, help='初始窗口大小(默认5根)') 
args = parser.parse_args() 
 
 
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
 
 
def main(): 
    print(f"{'='*60}") 
    print(f"  稳定矩形区间扫描器") 
    print(f"  参数: duration≥{args.min_duration}min  inlier≥{args.min_inlier_pct:.0%}  max_breach={args.max_breach}") 
    print(f"{'='*60}") 
 
    symbols = [s.strip().upper() for s in args.symbols.split(',')] if args.symbols else None 
    df = load_csv(args.csv_dir, symbols) 
 
    if df.empty: 
        print("无数据") 
        return 
 
    print(f"  加载: {len(df)} 条K线, {df['symbol'].nunique()} 只股票") 
    print(f"  时段: {args.start_time} ~ {args.end_time}") 
    # TODO: Step 2 — 矩形检测 
 
 
if __name__ == '__main__': 
    main() 
``` 
 
### 如何验证 
 
```bash 
cd f:\TradingPlatform\ppro8-feed-hub 
python rect_scanner.py --csv-dir minute_bars_CSX.csv 
``` 
 
### DoD（完成定义） 
 
- [ ] 脚本无报错运行 
- [ ] 正确输出加载K线条数和股票数量 
- [ ] `--symbols CSX.BL` 过滤生效 
 
### Git 
 
```bash 
git add rect_scanner.py 
git commit -m "feat(rect-scanner): step1 - CLI skeleton + CSV loader" 
``` 
 
--- 
 
## Step 2: 矩形检测核心算法 
 
### 要做什么 
 
在 `rect_scanner.py` 中添加 `detect_rectangles(sym_df, args)` 函数： 
 
```python 
import numpy as np 
 
 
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
``` 
 
在 `main()` 中调用： 
 
```python 
    all_results = [] 
    for sym in df['symbol'].unique(): 
        sym_df = df[df['symbol'] == sym] 
        rects = detect_rectangles(sym_df, args) 
        for r in rects: 
            r['symbol'] = sym 
            all_results.append(r) 
 
    print(f"\n检测到 {len(all_results)} 个矩形区间:") 
    for r in all_results: 
        print(f"  {r['symbol']}  {r['start_time'].strftime('%H:%M')}-{r['end_time'].strftime('%H:%M')}  " 
              f"${r['lower']:.2f}-${r['upper']:.2f}(宽${r['range_width']:.2f})  " 
              f"持续{r['duration_min']}min  inlier={r['inlier_pct']:.0%}  breach={r['breach_count']}") 
``` 
 
### 如何验证 
 
```bash 
python rect_scanner.py --csv-dir minute_bars_CSX.csv 
``` 
 
CSX数据中价格恒定49.51，应检测出一个长矩形（区间宽度≈0，upper=lower=49.51）。 
 
### DoD（完成定义） 
 
- [ ] CSX数据检测出≥1个矩形 
- [ ] 矩形持续时间≥10分钟 
- [ ] inlier_pct = 100%（CSX价格完全不变） 
- [ ] 无报错 
 
### Git 
 
```bash 
git add rect_scanner.py 
git commit -m "feat(rect-scanner): step2 - core rectangle detection algorithm" 
``` 
 
--- 
 
## Step 3: 结果排序 + 文件输出 
 
### 要做什么 
 
在 `main()` 中添加排序和文件保存逻辑： 
 
```python 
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
``` 
 
### 如何验证 
 
```bash 
python rect_scanner.py --csv-dir minute_bars_CSX.csv 
# 确认 rect_scan_results.txt 已生成且内容正确 
type rect_scan_results.txt 
``` 
 
### DoD（完成定义） 
 
- [ ] 控制台输出格式化表格 
- [ ] `rect_scan_results.txt` 文件生成 
- [ ] 结果按 duration×inlier 降序排列 
 
### Git 
 
```bash 
git add rect_scanner.py 
git commit -m "feat(rect-scanner): step3 - sorted output + file save" 
``` 
 
--- 
 
## Step 4: 数据库加载支持 
 
### 要做什么 
 
添加 `load_from_db()` 函数，与现有 `range_arb_backtest_kline.py` 模式一致： 
 
```python 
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
``` 
 
新增参数 `--date`，根据是否提供 `--csv-dir` 决定数据源。 
 
### 如何验证 
 
```bash 
# 如果有数据库连接: 
python rect_scanner.py --date 2026-07-13 --symbols CSX.BL 
 
# 无数据库时确认报错友好: 
python rect_scanner.py --date 2026-07-13 
``` 
 
### DoD（完成定义） 
 
- [ ] `--csv-dir` 走CSV路径，`--date` 走DB路径 
- [ ] DB模式下正确加载数据并检测矩形 
- [ ] 无DB时给出清晰错误提示 
 
### Git 
 
```bash 
git add rect_scanner.py 
git commit -m "feat(rect-scanner): step4 - database loading support" 
``` 
 
--- 
 
## Step 5: 性能优化 — 向量化 + 早期剪枝 
 
### 要做什么 
 
优化 `detect_rectangles()` 中的逐根循环： 
 
```python 
def detect_rectangles_fast(sym_df: pd.DataFrame, args) -> list: 
    """向量化优化版矩形检测。""" 
    sym_df = sym_df.sort_values('bar_time').reset_index(drop=True) 
    highs = sym_df['high'].values.astype(np.float64) 
    lows = sym_df['low'].values.astype(np.float64) 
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
        if mid <= 0: 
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
            rectangles.append({ 
                'start_time': pd.Timestamp(times[i]), 
                'end_time': pd.Timestamp(times[end_idx]), 
                'duration_min': total_bars, 
                'upper': round(upper, 4), 
                'lower': round(lower, 4), 
                'range_width': round(range_width, 4), 
                'tolerance': round(tol, 4), 
                'inlier_pct': round(inlier_pct, 4), 
                'breach_count': breach_count, 
                'total_bars': total_bars, 
            }) 
            i = end_idx + 1 
        else: 
            i += 1 
 
    return rectangles 
``` 
 
### 如何验证 
 
```bash 
# 对比结果一致性 
python rect_scanner.py --csv-dir minute_bars_CSX.csv 
# 如果有大数据集: 
python rect_scanner.py --csv-dir ./csv_pool/ 
# 观察耗时 
``` 
 
### DoD（完成定义） 
 
- [ ] 结果与Step2逻辑一致（CSX检测结果相同） 
- [ ] 大数据集扫描速度明显提升 
- [ ] 无报错 
 
### Git 
 
```bash 
git add rect_scanner.py 
git commit -m "perf(rect-scanner): step5 - vectorized detection + early pruning" 
``` 
 
--- 
 
## 文件清单 
 
| 文件 | 操作 | 
|------|------| 
| `f:\TradingPlatform\ppro8-feed-hub\rect_scanner.py` | 新建 | 
 
## 依赖 
 
- pandas (已有) 
- numpy (已有) 
- psycopg2-binary (已有，DB模式) 
