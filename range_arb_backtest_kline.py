"""
区间套利回测程序 — 基于1分钟K线数据

用1分钟K线做第一轮快速筛选，检测与 ALAB.BL 类似的区间套利模式。
数据量远小于 TOS 逐笔，适合大批量历史扫描。

检测逻辑(从K线中可提取的特征):
    1. 区间形成: 窗口内 max(high) - min(low) 在合理范围内
    2. 上下沿反复触及: high 多次接近区间顶部, low 多次接近底部
    3. 触及对称性: 上下沿触及次数大致均衡
    4. 活跃度突变: 前N分钟 volume=0 → 突然连续多分钟有量
    5. 方向交替: 阳线/阴线交替出现(非单边趋势)
    6. 买卖力量(近似): 阳线总量 vs 阴线总量 作为 U/D 代理
    7. 振幅/实体比: 影线长+实体短 = 区间震荡特征

数据源:
    - PostgreSQL: market_data.minute_bars (按日分区)
    - CSV文件: 格式同 ALAB.BL-07-10.csv

用法:
    # 从数据库
    python range_arb_backtest_kline.py --date 2026-10-07
    python range_arb_backtest_kline.py --date 2026-10-07 --start-time 13:00 --end-time 16:00

    # 从CSV
    python range_arb_backtest_kline.py --date 2026-10-07 --csv-dir ./csv_pool/
    python range_arb_backtest_kline.py --date 2026-10-07 --csv-dir ALAB.BL-07-10.csv

依赖:
    pip install psycopg2-binary pandas
"""

import os
import sys
import argparse
import datetime
from typing import Optional

try:
    import psycopg2
except ImportError:
    psycopg2 = None

import pandas as pd

# ══════════════════════════════════════════════
# 1. 参数
# ══════════════════════════════════════════════

parser = argparse.ArgumentParser(description='区间套利回测 — 1分钟K线版')
parser.add_argument('--date',           type=str, required=True, help='回测日期 YYYY-MM-DD')
parser.add_argument('--start-time',     type=str, default='08:00', help='开始时间 HH:MM')
parser.add_argument('--end-time',       type=str, default='16:00', help='结束时间 HH:MM')
parser.add_argument('--symbols',        type=str, default=None, help='指定股票(逗号分隔)')
parser.add_argument('--csv-dir',        type=str, default=None, help='从CSV加载(文件或目录)')
parser.add_argument('--window-mins',    type=int, default=10,   help='检测窗口分钟数(默认10)')
parser.add_argument('--step-mins',      type=int, default=1,    help='滑动步长分钟数(默认1)')
parser.add_argument('--min-range',      type=float, default=1.5, help='最小区间宽度$(默认1.50)')
parser.add_argument('--max-range',      type=float, default=8.0, help='最大区间宽度$(默认8.00)')
parser.add_argument('--min-touches',    type=int,   default=2,   help='上下沿各至少触及次数')
parser.add_argument('--min-active-bars', type=int,  default=5,   help='窗口内最少有成交的K线数(默认5)')
parser.add_argument('--max-active-bars', type=int,  default=None, help='窗口内最多有成交K线数(不设默认)')
parser.add_argument('--max-volume',     type=int,   default=3000, help='窗口内最大总成交量(默认3000,低流动性)')
parser.add_argument('--min-ud-ratio',   type=float, default=0.20, help='阳线量/阴线量 平衡度下限')
parser.add_argument('--min-touch-sym',  type=float, default=0.25, help='上下沿触及对称性下限')
parser.add_argument('--min-reversals',  type=int,   default=3,    help='阳阴方向翻转最少次数')
parser.add_argument('--touch-pct',      type=float, default=0.15, help='边界带占区间宽度比例')
parser.add_argument('--quiet-mins',     type=int,   default=20,   help='静默期分钟数(默认20,检测长时间无交易后突然活跃)')
parser.add_argument('--quiet-max-bars', type=int,   default=3,    help='静默期最多有量K线数(默认3)')
parser.add_argument('--max-day-density', type=float, default=0.50, help='全天K线密度上限:有量K线/总K线≤此值(默认50%,超出说明流动性太好)')
parser.add_argument('--min-score',      type=int,   default=60,   help='最低输出分数')
parser.add_argument('--top-n',          type=int,   default=30,   help='输出前N只')
parser.add_argument('--table',          type=str, default='market_data.minute_bars', help='K线表名')
args = parser.parse_args()

DB_CONFIG = {
    'host':     os.getenv('DB_HOST',     'localhost'),
    'port':     int(os.getenv('DB_PORT', '5432')),
    'dbname':   os.getenv('DB_NAME',     'ppro8_market_data'),
    'user':     os.getenv('DB_USER',     'postgres'),
    'password': os.getenv('DB_PASSWORD', 'postgres'),
    'connect_timeout': 30,
}

# ══════════════════════════════════════════════
# 2. 数据加载
# ══════════════════════════════════════════════

def load_from_csv(csv_path: str, start_time: str, end_time: str,
                  symbols: list = None) -> pd.DataFrame:
    """从CSV加载K线数据。"""
    import glob
    if os.path.isfile(csv_path):
        files = [csv_path]
    else:
        files = glob.glob(os.path.join(csv_path, '*.csv'))
    if not files:
        print(f"未找到 CSV: {csv_path}")
        return pd.DataFrame()

    print(f"  加载 {len(files)} 个 CSV 文件...")
    dfs = []
    for f in files:
        df = pd.read_csv(f)
        dfs.append(df)
    df = pd.concat(dfs, ignore_index=True)
    df.columns = [c.strip().lower() for c in df.columns]

    # 解析 bar_time
    if 'bar_time' in df.columns:
        df['bar_time'] = pd.to_datetime(df['bar_time'])
        df['hhmm'] = df['bar_time'].dt.strftime('%H:%M')
    else:
        print(f"CSV 缺少 bar_time 列: {df.columns.tolist()}")
        return pd.DataFrame()

    if symbols:
        df = df[df['symbol'].str.upper().isin([s.upper() for s in symbols])]

    # 前推静默期
    start_dt = datetime.datetime.strptime(start_time, '%H:%M')
    query_start = start_dt - datetime.timedelta(minutes=args.quiet_mins)
    query_start_str = query_start.strftime('%H:%M')

    df = df[(df['hhmm'] >= query_start_str) & (df['hhmm'] <= end_time)]
    print(f"  加载 {len(df)} 条K线, {df['symbol'].nunique()} 只股票")
    return df

def load_from_db(trade_date: str, start_time: str, end_time: str,
                 symbols: list = None) -> tuple:
    """从数据库加载K线数据。先筛出低密度股票，再加载其目标时段数据。
    返回 (df, density_map)。
    """
    if psycopg2 is None:
        print("错误: psycopg2 未安装")
        sys.exit(1)

    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor()

    # Step 1: 快速计算每只股票的全天密度
    print(f"  Step 1: 计算全天K线密度...")
    density_sql = f"""
        SELECT symbol,
               COUNT(*) as total_bars,
               SUM(CASE WHEN volume > 0 THEN 1 ELSE 0 END) as active_bars
        FROM {args.table}
        WHERE trade_date = %s
    """
    d_params = [trade_date]
    if symbols:
        density_sql += " AND symbol = ANY(%s)"
        d_params.append(symbols)
    density_sql += " GROUP BY symbol"

    cur.execute(density_sql, d_params)
    rows = cur.fetchall()
    density_map = {}
    low_density_syms = []
    for sym, total, active in rows:
        density = active / total if total > 0 else 1.0
        density_map[sym] = density
        if density <= args.max_day_density:
            low_density_syms.append(sym)

    print(f"    全部: {len(rows)} 只, 低密度(≤{args.max_day_density:.0%}): {len(low_density_syms)} 只")

    if not low_density_syms:
        conn.close()
        return pd.DataFrame(), density_map

    # Step 2: 只加载低密度股票的目标时段数据
    start_dt = datetime.datetime.strptime(start_time, '%H:%M')
    query_start = start_dt - datetime.timedelta(minutes=args.quiet_mins)
    query_start_time = query_start.strftime('%H:%M:%S')
    end_time_full = f"{end_time}:00"

    sql = f"""
        SELECT symbol, bar_time, open, high, low, close, volume, trade_count, vwap, synthetic
        FROM {args.table}
        WHERE trade_date = %s
          AND symbol = ANY(%s)
          AND bar_time >= %s::timestamp
          AND bar_time <= %s::timestamp
        ORDER BY symbol, bar_time
    """
    params = [trade_date, low_density_syms,
              f"{trade_date} {query_start_time}",
              f"{trade_date} {end_time_full}"]

    print(f"  Step 2: 加载 {len(low_density_syms)} 只股票 {query_start_time}~{end_time_full}...")
    df = pd.read_sql(sql, conn, params=params)
    conn.close()
    print(f"    加载 {len(df)} 条K线, {df['symbol'].nunique()} 只股票")
    return df, density_map

# ══════════════════════════════════════════════
# 3. 检测逻辑
# ══════════════════════════════════════════════

def analyze_kline_window(bars: pd.DataFrame) -> Optional[dict]:
    """分析一个K线窗口是否符合区间套利特征(向量化版)。"""
    # 过滤掉 synthetic 的空K线
    if 'synthetic' in bars.columns:
        real_bars = bars[bars['volume'] > 0]
    else:
        real_bars = bars[bars['volume'] > 0]

    n_real = len(real_bars)
    if n_real < args.min_active_bars:
        return None
    if args.max_active_bars and n_real > args.max_active_bars:
        return None

    total_volume = int(real_bars['volume'].sum())
    if total_volume > args.max_volume:
        return None

    # 区间
    highs = real_bars['high'].values
    lows = real_bars['low'].values
    opens = real_bars['open'].values
    closes = real_bars['close'].values
    volumes = real_bars['volume'].values

    range_high = float(highs.max())
    range_low = float(lows.min())
    range_width = range_high - range_low

    if range_width < args.min_range or range_width > args.max_range:
        return None

    # 上下沿
    touch_band = range_width * args.touch_pct
    upper_touches = int((highs >= range_high - touch_band).sum())
    lower_touches = int((lows <= range_low + touch_band).sum())

    if upper_touches < args.min_touches or lower_touches < args.min_touches:
        return None

    touch_max = max(upper_touches, lower_touches)
    touch_min = min(upper_touches, lower_touches)
    touch_symmetry = touch_min / touch_max if touch_max > 0 else 0
    if touch_symmetry < args.min_touch_sym:
        return None

    # 方向翻转
    diff = closes - opens
    up_mask = diff > 0
    dn_mask = diff < 0
    dirs = up_mask.astype(int) - dn_mask.astype(int)  # 1=up, -1=dn, 0=flat
    non_flat = dirs[dirs != 0]
    if len(non_flat) < 2:
        return None
    reversals = int((non_flat[1:] != non_flat[:-1]).sum())
    if reversals < args.min_reversals:
        return None

    # U/D
    up_vol = int(volumes[up_mask].sum())
    dn_vol = int(volumes[dn_mask].sum())
    ud_max = max(up_vol, dn_vol)
    ud_min = min(up_vol, dn_vol)
    ud_ratio = ud_min / ud_max if ud_max > 0 else 0
    if ud_ratio < args.min_ud_ratio:
        return None

    # 影线占比
    ranges = highs - lows
    bodies = abs(diff)
    avg_range = float(ranges.mean())
    avg_body = float(bodies.mean())
    shadow_ratio = (avg_range - avg_body) / avg_range if avg_range > 0 else 0

    # 评分
    score = 50
    if upper_touches >= 3 and lower_touches >= 3:
        score += 10
    if reversals >= 6:
        score += 10
    if range_width >= 2.0:
        score += 5
    if ud_ratio >= 0.40:
        score += 15
    elif ud_ratio >= 0.30:
        score += 8
    if n_real <= 30:
        score += 10
    if touch_symmetry >= 0.50:
        score += 5
    if shadow_ratio >= 0.50:
        score += 5

    return {
        'range_high': round(range_high, 2),
        'range_low': round(range_low, 2),
        'range_width': round(range_width, 2),
        'upper_touches': upper_touches,
        'lower_touches': lower_touches,
        'touch_symmetry': round(touch_symmetry, 2),
        'active_bars': n_real,
        'total_bars': len(bars),
        'total_volume': total_volume,
        'up_volume': up_vol,
        'dn_volume': dn_vol,
        'ud_ratio': round(ud_ratio, 2),
        'reversals': reversals,
        'shadow_ratio': round(shadow_ratio, 2),
        'score': min(score, 100),
    }

# ══════════════════════════════════════════════
# 4. 滑动窗口扫描
# ══════════════════════════════════════════════

def scan_symbol(sym_df: pd.DataFrame, start_time: str, end_time: str) -> list:
    """对单只股票做滑动窗口扫描(优化版)。"""
    # 计算分钟序号
    sym_df = sym_df.copy()
    if 'bar_time' in sym_df.columns and hasattr(sym_df['bar_time'].iloc[0], 'hour'):
        sym_df['_min_idx'] = sym_df['bar_time'].dt.hour * 60 + sym_df['bar_time'].dt.minute
    elif 'hhmm' in sym_df.columns:
        sym_df['_min_idx'] = sym_df['hhmm'].str[:2].astype(int) * 60 + sym_df['hhmm'].str[3:5].astype(int)
    else:
        return []

    start_min = int(start_time.split(':')[0]) * 60 + int(start_time.split(':')[1])
    end_min = int(end_time.split(':')[0]) * 60 + int(end_time.split(':')[1])

    min_idx_vals = sym_df['_min_idx'].values
    results = []
    win_start = start_min

    while win_start + args.window_mins <= end_min:
        win_end = win_start + args.window_mins

        # 用 numpy 切片
        win_mask = (min_idx_vals >= win_start) & (min_idx_vals < win_end)
        window_bars = sym_df[win_mask]

        if not window_bars.empty:
            result = analyze_kline_window(window_bars)
            if result is not None:
                # 静默期 — 必须满足(从长时间无交易突然活跃)
                quiet_mask = (min_idx_vals >= win_start - args.quiet_mins) & (min_idx_vals < win_start)
                quiet_bars = sym_df[quiet_mask]
                quiet_active = int((quiet_bars['volume'] > 0).sum()) if not quiet_bars.empty else 0
                activity_surge = quiet_active <= args.quiet_max_bars

                if not activity_surge:
                    win_start += args.step_mins
                    continue

                result['activity_surge'] = True
                result['score'] = min(result['score'] + 15, 100)
                result['window_start'] = f"{win_start//60:02d}:{win_start%60:02d}"
                result['window_end'] = f"{win_end//60:02d}:{win_end%60:02d}"
                results.append(result)

        win_start += args.step_mins

    # 合并连续窗口
    if not results:
        return []

    merged = []
    current = results[0]
    for r in results[1:]:
        cur_end_min = int(current['window_end'][:2])*60 + int(current['window_end'][3:5])
        next_start_min = int(r['window_start'][:2])*60 + int(r['window_start'][3:5])
        if next_start_min <= cur_end_min:
            if r['score'] > current['score']:
                for k in r:
                    current[k] = r[k]
            current['window_end'] = r['window_end']
        else:
            merged.append(current)
            current = r
    merged.append(current)
    return merged

# ══════════════════════════════════════════════
# 5. 主流程
# ══════════════════════════════════════════════

def main():
    print("=" * 68)
    print("  区间套利回测 — 1分钟K线版")
    print(f"  日期: {args.date}  时段: {args.start_time} ~ {args.end_time}")
    print(f"  规则:")
    print(f"    窗口: {args.window_mins}分钟  步长: {args.step_mins}分钟")
    print(f"    区间: ${args.min_range:.2f} ~ ${args.max_range:.2f}")
    print(f"    活跃K线: ≥{args.min_active_bars}  最大量: {args.max_volume}")
    print(f"    U/D平衡: ≥{args.min_ud_ratio:.0%}  触及对称: ≥{args.min_touch_sym:.0%}")
    print(f"    翻转: ≥{args.min_reversals}  触及: ≥{args.min_touches}次")
    print(f"    静默期: 前{args.quiet_mins}分钟 ≤{args.quiet_max_bars}根有量 (硬性要求)")
    print(f"    全天密度: ≤{args.max_day_density:.0%} (过滤高流动性股票)")
    print("=" * 68)

    symbols = None
    if args.symbols:
        symbols = [s.strip().upper() for s in args.symbols.split(',')]
        print(f"  指定股票: {symbols}")

    # 加载数据
    out_file = f"range_arb_kline_{args.date}.txt"
    density_map = {}
    if args.csv_dir:
        print(f"  数据源: CSV ({args.csv_dir})")
        df = load_from_csv(args.csv_dir, args.start_time, args.end_time, symbols)
    else:
        print(f"  数据源: DB {DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['dbname']}")
        df, density_map = load_from_db(args.date, args.start_time, args.end_time, symbols)

    if df.empty:
        print("未找到数据，退出")
        with open(out_file, 'w', encoding='utf-8') as f:
            f.write("未找到数据\n")
        return

    # 确保数值类型
    for col in ['open', 'high', 'low', 'close', 'volume']:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors='coerce')
    df['volume'] = df['volume'].fillna(0).astype(int)

    # 解析 bar_time
    if 'bar_time' in df.columns and not hasattr(df['bar_time'].iloc[0], 'hour'):
        df['bar_time'] = pd.to_datetime(df['bar_time'])

    # 扫描
    sym_list = df['symbol'].unique()
    print(f"\n扫描 {len(sym_list)} 只股票...")
    print(f"  预过滤: 全天K线密度 ≤ {args.max_day_density:.0%}")

    all_results = []
    skipped_density = 0
    for i, sym in enumerate(sym_list):
        sym_df = df[df['symbol'] == sym].copy()

        # 全天稀疏度过滤(CSV模式用本地计算,DB模式已预过滤)
        if not density_map:
            total_bars = len(sym_df)
            active_bars_day = int((sym_df['volume'] > 0).sum())
            if total_bars > 0:
                day_density = active_bars_day / total_bars
            else:
                day_density = 0
            if day_density > args.max_day_density:
                skipped_density += 1
                continue
        else:
            day_density = density_map.get(sym, 1.0)

        hits = scan_symbol(sym_df, args.start_time, args.end_time)
        for h in hits:
            h['symbol'] = sym
            h['day_density'] = round(day_density, 2)
            all_results.append(h)
        if (i + 1) % 200 == 0:
            print(f"  已扫描 {i+1}/{len(sym_list)} (密度过滤跳过{skipped_density})...")

    # 过滤+排序
    all_results = [r for r in all_results if r['score'] >= args.min_score]
    all_results.sort(key=lambda x: x['score'], reverse=True)

    # 去重: 每只股票取最高分时段
    seen = {}
    unique = []
    for r in all_results:
        sym = r['symbol']
        if sym not in seen or r['score'] > seen[sym]['score']:
            if sym in seen:
                unique.remove(seen[sym])
            seen[sym] = r
            unique.append(r)
    unique.sort(key=lambda x: x['score'], reverse=True)

    # 输出
    print(f"\n{'='*68}")
    print(f"  检测到 {len(unique)} 只区间套利标的 (≥{args.min_score}分)")
    print(f"{'='*68}\n")

    if not unique:
        print("未检测到符合条件的标的")
        return

    print(f"{'#':<4}{'Symbol':<12}{'Time':<14}{'Range($)':<18}{'Bars':<6}{'Vol':<7}"
          f"{'Up/Dn':<14}{'UD%':<6}{'Touch':<12}{'Rev':<5}{'Scr':<5}{'Density'}")
    print("-" * 110)

    for rank, r in enumerate(unique[:args.top_n], 1):
        print(f"{rank:<4}{r['symbol']:<12}"
              f"{r['window_start']}-{r['window_end']:<7} "
              f"{r['range_low']:.1f}-{r['range_high']:.1f}({r['range_width']:.1f})  "
              f"{r['active_bars']:<6}{r['total_volume']:<7}"
              f"{r['up_volume']}/{r['dn_volume']:<7} "
              f"{r['ud_ratio']:.0%}   "
              f"↑{r['upper_touches']}↓{r['lower_touches']}({r['touch_symmetry']:.0%})  "
              f"{r['reversals']:<5}{r['score']:<5}"
              f"{r.get('day_density',0):.0%}")

    # 保存结果
    with open(out_file, 'w', encoding='utf-8') as f:
        f.write(f"区间套利K线回测 {args.date} {args.start_time}~{args.end_time}\n")
        f.write(f"检测到 {len(unique)} 只标的\n\n")
        for rank, r in enumerate(unique[:args.top_n], 1):
            surge = "⚡突变" if r.get('activity_surge') else ""
            f.write(f"{rank}. {r['symbol']}  {r['window_start']}-{r['window_end']}  "
                    f"${r['range_low']:.1f}-{r['range_high']:.1f}(${r['range_width']:.1f})  "
                    f"bars={r['active_bars']} vol={r['total_volume']}  "
                    f"U/D={r['up_volume']}/{r['dn_volume']}({r['ud_ratio']:.0%})  "
                    f"↑{r['upper_touches']}↓{r['lower_touches']}({r['touch_symmetry']:.0%})  "
                    f"rev={r['reversals']} score={r['score']}  {surge}\n")
    print(f"\n结果已保存: {out_file}")

    # ALAB 参考
    print(f"\n{'='*68}")
    print(f"  ALAB.BL 参考: 区间$415-420($5.28) 活跃44/50分钟 量8697")
    print(f"    U/D=6090/2607(43%) 频繁翻转 活跃度突变 ⚡")
    print(f"{'='*68}")

if __name__ == '__main__':
    try:
        main()
    except Exception:
        import traceback
        traceback.print_exc()
