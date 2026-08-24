"""
区间套利回测程序 — 从 PostgreSQL 历史 TOS 数据中检测与 ALAB.BL 相似的套利模式

使用与 range_arb_detector.py 相同的检测逻辑，但数据源是数据库历史记录而非 Redis 实时流。

原理:
    1. 从 tos_trades_bl 表查询指定日期所有股票的逐笔成交
    2. 按滑动窗口（默认10分钟步进1分钟）逐段扫描
    3. 对每个窗口应用区间套利检测逻辑
    4. 输出所有检测到的区间套利时段

用法:
    python range_arb_backtest.py --date 2026-10-07
    python range_arb_backtest.py --date 2026-10-07 --start-time 13:00 --end-time 16:00
    python range_arb_backtest.py --date 2026-10-07 --symbols ALAB.BL,AMD.BL,DELL.BL

依赖:
    pip install psycopg2-binary pandas
"""

import os
import sys
import argparse
import datetime
from collections import Counter
from typing import Optional

try:
    import psycopg2
    import psycopg2.extras
except ImportError:
    print("错误: pip install psycopg2-binary")
    sys.exit(1)

try:
    import pandas as pd
except ImportError:
    print("错误: pip install pandas")
    sys.exit(1)

# ══════════════════════════════════════════════
# 1. 参数
# ══════════════════════════════════════════════

parser = argparse.ArgumentParser(description='区间套利回测(历史TOS数据)')
parser.add_argument('--date',           type=str, required=True, help='回测日期 YYYY-MM-DD')
parser.add_argument('--start-time',     type=str, default='08:00', help='开始时间 HH:MM(默认08:00)')
parser.add_argument('--end-time',       type=str, default='16:00', help='结束时间 HH:MM(默认16:00)')
parser.add_argument('--symbols',        type=str, default=None, help='指定股票(逗号分隔),不指定则扫描全部')
parser.add_argument('--window-secs',    type=float, default=600.0, help='检测窗口秒数(默认10分钟)')
parser.add_argument('--step-secs',      type=float, default=60.0,  help='滑动步长秒数(默认1分钟)')
parser.add_argument('--min-range',      type=float, default=1.5,   help='最小区间宽度$(默认1.50)')
parser.add_argument('--max-range',      type=float, default=8.0,   help='最大区间宽度$(默认8.00)')
parser.add_argument('--min-touches',    type=int,   default=2,     help='上下沿各至少触及次数(默认2)')
parser.add_argument('--min-trades',     type=int,   default=20,    help='窗口内最少成交笔数(默认20)')
parser.add_argument('--max-trades',     type=int,   default=500,   help='窗口内最大成交笔数(默认500)')
parser.add_argument('--max-volume',     type=int,   default=10000, help='窗口内最大成交量(默认10000)')
parser.add_argument('--min-ud-ratio',   type=float, default=0.20,  help='U/D平衡度下限(默认0.20)')
parser.add_argument('--min-touch-sym',  type=float, default=0.25,  help='上下沿触及对称性(默认0.25)')
parser.add_argument('--min-reversals',  type=int,   default=3,     help='tick方向翻转最少次数(默认3)')
parser.add_argument('--touch-pct',      type=float, default=0.15,  help='边界带宽度占比(默认15%)')
parser.add_argument('--quiet-secs',     type=float, default=300.0, help='静默期秒数(默认5分钟)')
parser.add_argument('--quiet-max-trades', type=int, default=5,     help='静默期最大笔数(默认5)')
parser.add_argument('--min-score',      type=int,   default=70,    help='最低输出分数(默认70)')
parser.add_argument('--top-n',          type=int,   default=20,    help='输出前N个结果(默认20)')
parser.add_argument('--table',          type=str, default='market_data.tos_trades_bl', help='TOS表名')
parser.add_argument('--csv-dir',        type=str, default=None, help='从CSV文件加载(格式同ALAB.BL-tos-07-10.csv),指定目录或单文件')
args = parser.parse_args()

DB_CONFIG = {
    'host':     os.getenv('DB_HOST',     '192.168.31.177'),
    'port':     int(os.getenv('DB_PORT', '5432')),
    'dbname':   os.getenv('DB_NAME',     'ppro8_market_data'),
    'user':     os.getenv('DB_USER',     'postgres'),
    'password': os.getenv('DB_PASSWORD', 'postgres'),
    'connect_timeout': 30,
}

# ══════════════════════════════════════════════
# 2. 数据库查询
# ══════════════════════════════════════════════

def get_db_conn():
    try:
        conn = psycopg2.connect(**DB_CONFIG)
        return conn
    except Exception as e:
        print(f"DB 连接失败: {e}")
        sys.exit(1)

def load_tos_from_csv(csv_path: str, start_time: str, end_time: str,
                      symbols: list = None) -> pd.DataFrame:
    """从CSV文件加载 TOS 数据（格式同 ALAB.BL-tos-07-10.csv）。"""
    import glob
    if os.path.isfile(csv_path):
        files = [csv_path]
    else:
        files = glob.glob(os.path.join(csv_path, '*-tos-*.csv'))
        if not files:
            files = glob.glob(os.path.join(csv_path, '*.csv'))
    if not files:
        print(f"未找到 CSV 文件: {csv_path}")
        return pd.DataFrame()

    print(f"  加载 {len(files)} 个 CSV 文件...")
    dfs = []
    for f in files:
        df = pd.read_csv(f)
        dfs.append(df)
    df = pd.concat(dfs, ignore_index=True)

    # 标准化列名
    df.columns = [c.strip().lower() for c in df.columns]

    if 'trade_time' not in df.columns:
        print(f"CSV缺少 trade_time 列: {df.columns.tolist()}")
        return pd.DataFrame()

    if symbols:
        df = df[df['symbol'].str.upper().isin([s.upper() for s in symbols])]

    # 过滤时间范围（含前置静默期）
    start_dt = datetime.datetime.strptime(start_time, '%H:%M')
    query_start = start_dt - datetime.timedelta(seconds=args.quiet_secs)
    query_start_str = query_start.strftime('%H:%M')

    df['_time_prefix'] = df['trade_time'].astype(str).str[:5]
    df = df[(df['_time_prefix'] >= query_start_str) & (df['_time_prefix'] <= end_time)]
    df = df.drop(columns=['_time_prefix'])

    print(f"  CSV 加载 {len(df)} 条 TOS 记录, 涉及 {df['symbol'].nunique()} 只股票")
    return df

def load_tos_data(conn, trade_date: str, start_time: str, end_time: str,
                  symbols: list = None) -> pd.DataFrame:
    """从数据库加载指定日期的 TOS 数据。"""
    start_dt = datetime.datetime.strptime(f"{trade_date} {start_time}", '%Y-%m-%d %H:%M')
    query_start = start_dt - datetime.timedelta(seconds=args.quiet_secs)
    query_start_time = query_start.strftime('%H:%M:%S')
    end_time_full = f"{end_time}:00"

    sql = f"""
        SELECT symbol, trade_time, price, size, tick
        FROM {args.table}
        WHERE created_at >= %s::date
          AND created_at < %s::date + interval '1 day'
          AND trade_time >= %s
          AND trade_time <= %s
    """
    params = [trade_date, trade_date, query_start_time, end_time_full]

    if symbols:
        sql += " AND symbol = ANY(%s)"
        params.append(symbols)

    sql += " ORDER BY symbol, trade_time"

    print(f"查询数据: {trade_date} {query_start_time} ~ {end_time_full}...")
    df = pd.read_sql(sql, conn, params=params)
    print(f"  加载 {len(df)} 条 TOS 记录, 涉及 {df['symbol'].nunique()} 只股票")
    return df

# ══════════════════════════════════════════════
# 3. 检测逻辑 (与 range_arb_detector.py 相同)
# ══════════════════════════════════════════════

def analyze_window(trades: list) -> Optional[dict]:
    """分析一个时间窗口内的成交是否符合区间套利特征。
    trades: list of (ts_seconds, price, size, tick)
    返回 dict 或 None。
    """
    if len(trades) < args.min_trades:
        return None
    if len(trades) > args.max_trades:
        return None

    total_vol = sum(s for _, _, s, _ in trades)
    if total_vol > args.max_volume:
        return None

    prices = [p for _, p, _, _ in trades]
    range_high = max(prices)
    range_low = min(prices)
    range_width = range_high - range_low

    if range_width < args.min_range or range_width > args.max_range:
        return None

    # 上下沿触及
    touch_band = range_width * args.touch_pct
    upper_band = range_high - touch_band
    lower_band = range_low + touch_band
    upper_touches = sum(1 for p in prices if p >= upper_band)
    lower_touches = sum(1 for p in prices if p <= lower_band)

    if upper_touches < args.min_touches or lower_touches < args.min_touches:
        return None

    # 触及对称性
    touch_max = max(upper_touches, lower_touches)
    touch_min = min(upper_touches, lower_touches)
    touch_symmetry = touch_min / touch_max if touch_max > 0 else 0
    if touch_symmetry < args.min_touch_sym:
        return None

    # Tick 翻转
    ticks = [t for _, _, _, t in trades if t in ('U', 'D')]
    reversals = sum(1 for i in range(1, len(ticks)) if ticks[i] != ticks[i - 1])
    if reversals < args.min_reversals:
        return None

    # U/D 平衡度
    up_vol = sum(s for _, _, s, t in trades if t == 'U')
    dn_vol = sum(s for _, _, s, t in trades if t == 'D')
    ud_max = max(up_vol, dn_vol)
    ud_min = min(up_vol, dn_vol)
    ud_ratio = ud_min / ud_max if ud_max > 0 else 0
    if ud_ratio < args.min_ud_ratio:
        return None

    # 重复 size
    size_counter = Counter(s for _, _, s, _ in trades)
    repeated_sizes = [sz for sz, cnt in size_counter.items() if cnt >= 3 and sz > 1]

    # 评分
    score = 50
    if upper_touches >= 3 and lower_touches >= 3:
        score += 10
    if reversals >= 6:
        score += 10
    if repeated_sizes:
        score += 10
    if range_width >= 2.0:
        score += 5
    if ud_ratio >= 0.40:
        score += 15
    elif ud_ratio >= 0.30:
        score += 8
    if len(trades) <= 200:
        score += 10
    if touch_symmetry >= 0.50:
        score += 5

    return {
        'range_high': round(range_high, 2),
        'range_low': round(range_low, 2),
        'range_width': round(range_width, 2),
        'upper_touches': upper_touches,
        'lower_touches': lower_touches,
        'touch_symmetry': round(touch_symmetry, 2),
        'trade_count': len(trades),
        'total_volume': total_vol,
        'up_volume': up_vol,
        'dn_volume': dn_vol,
        'ud_ratio': round(ud_ratio, 2),
        'reversals': reversals,
        'repeated_sizes': repeated_sizes[:5],
        'score': min(score, 100),
    }

# ══════════════════════════════════════════════
# 4. 滑动窗口扫描
# ══════════════════════════════════════════════

def time_to_seconds(t) -> float:
    """将 trade_time (timedelta or time str) 转为当天秒数。"""
    if isinstance(t, datetime.timedelta):
        return t.total_seconds()
    if isinstance(t, str):
        parts = t.split(':')
        h, m = int(parts[0]), int(parts[1])
        s = float(parts[2]) if len(parts) > 2 else 0
        return h * 3600 + m * 60 + s
    if hasattr(t, 'hour'):
        return t.hour * 3600 + t.minute * 60 + t.second + t.microsecond / 1e6
    return float(t)

def scan_symbol(sym_df: pd.DataFrame, start_secs: float, end_secs: float) -> list:
    """对单只股票做滑动窗口扫描，返回所有检测到的区间时段。"""
    # 转为 list of (ts_seconds, price, size, tick)
    records = []
    for _, row in sym_df.iterrows():
        ts = time_to_seconds(row['trade_time'])
        price = float(row['price'])
        size = int(row['size'])
        tick = str(row['tick']).strip() if pd.notna(row['tick']) else ''
        records.append((ts, price, size, tick))

    if not records:
        return []

    results = []
    window_start = start_secs

    while window_start + args.window_secs <= end_secs:
        window_end = window_start + args.window_secs

        # 当前窗口的成交
        window_trades = [(ts, p, s, t) for ts, p, s, t in records
                         if window_start <= ts < window_end]

        # 静默期检测
        quiet_start = window_start - args.quiet_secs
        quiet_trades = [(ts, p, s, t) for ts, p, s, t in records
                        if quiet_start <= ts < window_start]
        activity_surge = len(quiet_trades) <= args.quiet_max_trades

        result = analyze_window(window_trades)
        if result is not None:
            result['activity_surge'] = activity_surge
            if activity_surge:
                result['score'] = min(result['score'] + 15, 100)
            result['window_start'] = f"{int(window_start//3600):02d}:{int((window_start%3600)//60):02d}"
            result['window_end'] = f"{int(window_end//3600):02d}:{int((window_end%3600)//60):02d}"
            results.append(result)

        window_start += args.step_secs

    # 合并连续检出的窗口 — 取最高分的那个代表
    if not results:
        return []

    merged = []
    current = results[0]
    for r in results[1:]:
        # 如果窗口连续（下一个的start等于当前的start+step）
        if r['window_start'] == current['window_end'] or \
           abs(time_to_seconds_from_hhmm(r['window_start']) -
               time_to_seconds_from_hhmm(current['window_end'])) <= args.step_secs:
            # 取分数更高的
            if r['score'] > current['score']:
                current = r
                # 扩展时间范围
            current['window_end'] = r['window_end']
        else:
            merged.append(current)
            current = r
    merged.append(current)
    return merged

def time_to_seconds_from_hhmm(hhmm: str) -> float:
    parts = hhmm.split(':')
    return int(parts[0]) * 3600 + int(parts[1]) * 60

# ══════════════════════════════════════════════
# 5. 主流程
# ══════════════════════════════════════════════

def main():
    print("=" * 68)
    print("  区间套利回测程序 (Historical TOS Backtest)")
    print(f"  日期: {args.date}  时段: {args.start_time} ~ {args.end_time}")
    print(f"  规则:")
    print(f"    窗口: {args.window_secs:.0f}s  步长: {args.step_secs:.0f}s")
    print(f"    区间: ${args.min_range:.2f} ~ ${args.max_range:.2f}")
    print(f"    笔数: {args.min_trades} ~ {args.max_trades}  最大量: {args.max_volume}")
    print(f"    U/D平衡: ≥{args.min_ud_ratio:.0%}  触及对称: ≥{args.min_touch_sym:.0%}")
    print(f"    翻转: ≥{args.min_reversals}  触及: ≥{args.min_touches}次")
    print("=" * 68)

    # 解析 symbols
    symbols = None
    if args.symbols:
        symbols = [s.strip().upper() for s in args.symbols.split(',')]
        print(f"  指定股票: {symbols}")

    # 加载数据
    if args.csv_dir:
        print(f"  数据源: CSV ({args.csv_dir})")
        df = load_tos_from_csv(args.csv_dir, args.start_time, args.end_time, symbols)
    else:
        conn = get_db_conn()
        print(f"  DB: {DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['dbname']}")
        df = load_tos_data(conn, args.date, args.start_time, args.end_time, symbols)
        conn.close()
    if df.empty:
        print("未找到数据，退出")
        return

    # 计算时间范围
    start_secs = time_to_seconds_from_hhmm(args.start_time)
    end_secs = time_to_seconds_from_hhmm(args.end_time)

    # 逐股票扫描
    all_results = []
    sym_list = df['symbol'].unique()
    print(f"\n扫描 {len(sym_list)} 只股票...")

    for i, sym in enumerate(sym_list):
        sym_df = df[df['symbol'] == sym]
        hits = scan_symbol(sym_df, start_secs, end_secs)
        for h in hits:
            h['symbol'] = sym
            all_results.append(h)
        if (i + 1) % 100 == 0:
            print(f"  已扫描 {i+1}/{len(sym_list)}...")

    # 排序输出
    all_results.sort(key=lambda x: x['score'], reverse=True)

    # 过滤最低分数
    all_results = [r for r in all_results if r['score'] >= args.min_score]

    print(f"\n{'='*68}")
    print(f"  回测结果: 共检测到 {len(all_results)} 个区间套利时段")
    print(f"{'='*68}\n")

    if not all_results:
        print("未检测到符合条件的区间套利模式")
        return

    # 去重: 同一股票只保留得分最高的时段
    seen_symbols = {}
    unique_results = []
    for r in all_results:
        sym = r['symbol']
        if sym not in seen_symbols:
            seen_symbols[sym] = r
            unique_results.append(r)
        elif r['score'] > seen_symbols[sym]['score']:
            unique_results.remove(seen_symbols[sym])
            seen_symbols[sym] = r
            unique_results.append(r)

    unique_results.sort(key=lambda x: x['score'], reverse=True)

    print(f"去重后 {len(unique_results)} 只股票 (每只取最高分时段):\n")
    print(f"{'Rank':<5}{'Symbol':<12}{'Time':<14}{'Range':<20}{'Trades':<8}{'Volume':<8}"
          f"{'U/D':<14}{'UD%':<6}{'Touch':<12}{'Rev':<5}{'Score':<6}{'Surge'}")
    print("-" * 110)

    for rank, r in enumerate(unique_results[:args.top_n], 1):
        surge = "⚡" if r.get('activity_surge') else ""
        print(f"{rank:<5}{r['symbol']:<12}"
              f"{r['window_start']}-{r['window_end']:<7} "
              f"${r['range_low']:.1f}-{r['range_high']:.1f}({r['range_width']:.1f})  "
              f"{r['trade_count']:<8}{r['total_volume']:<8}"
              f"{r['up_volume']}/{r['dn_volume']:<8}{r['ud_ratio']:.0%}   "
              f"↑{r['upper_touches']}↓{r['lower_touches']}({r['touch_symmetry']:.0%})  "
              f"{r['reversals']:<5}{r['score']:<6}{surge}")

    # 额外统计
    print(f"\n{'='*68}")
    print(f"  ALAB.BL 特征对比参考:")
    print(f"    区间: $415-420 ($5.28)  笔数: 394  成交量: 8697")
    print(f"    U/D: 6090/2607 (43%)  翻转: 极多  活跃度突变: 是")
    print(f"{'='*68}")

    # 写入结果文件
    with open('range_arb_backtest_result.txt', 'w', encoding='utf-8') as f:
        f.write(f"回测日期: {args.date}  时段: {args.start_time}~{args.end_time}\n")
        f.write(f"检测到 {len(unique_results)} 只区间套利标的\n\n")
        for rank, r in enumerate(unique_results[:args.top_n], 1):
            surge = "⚡突变" if r.get('activity_surge') else ""
            f.write(f"{rank}. {r['symbol']}  {r['window_start']}-{r['window_end']}  "
                    f"${r['range_low']:.1f}-{r['range_high']:.1f}(${r['range_width']:.1f})  "
                    f"笔{r['trade_count']} 量{r['total_volume']}  "
                    f"U/D={r['up_volume']}/{r['dn_volume']}({r['ud_ratio']:.0%})  "
                    f"触及↑{r['upper_touches']}↓{r['lower_touches']}({r['touch_symmetry']:.0%})  "
                    f"翻转{r['reversals']}  分{r['score']}  {surge}\n")
    print(f"\n结果已保存到 range_arb_backtest_result.txt")

if __name__ == '__main__':
    try:
        main()
    except Exception as e:
        import traceback
        traceback.print_exc()
        with open('_backtest_error.txt', 'w') as f:
            traceback.print_exc(file=f)
