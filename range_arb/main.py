"""Pipeline主流程"""
import argparse
import sys
from .loader import load_csv
from .awakening import detect_awakenings
from .range_discovery import discover_ranges
from .range_quality import assess_quality
from .validation import validate_range
from .analyzer import build_results_table, print_ranking, print_feature_comparison, save_results
from datetime import date, timedelta, datetime

def parse_date_range(date_str: str = None, date_range_str: str = None) -> list:
    """解析日期参数，返回日期字符串列表。"""
    if date_str:
        return [date_str]
    
    if date_range_str:
        parts = date_range_str.split(':')
        if len(parts) != 2:
            print(f"错误: --date-range 格式应为 START:END, 如 2026-09-07:2026-10-07")
            return []
        start = datetime.strptime(parts[0], '%Y-%m-%d').date()
        end = datetime.strptime(parts[1], '%Y-%m-%d').date()
        dates = []
        d = start
        while d <= end:
            # 只包含工作日(周一到周五)
            if d.weekday() < 5:
                dates.append(d.strftime('%Y-%m-%d'))
            d += timedelta(days=1)
        return dates
    
    print("错误: 必须指定 --date 或 --date-range")
    return []


def run():
    parser = argparse.ArgumentParser(description='Range Arb Backtest V2')
    parser.add_argument('--date', type=str, default=None, help='单日回测 YYYY-MM-DD')
    parser.add_argument('--date-range', type=str, default=None, 
                        help='多日回测 START:END (例: 2026-09-07:2026-10-07)')
    parser.add_argument('--csv-dir', type=str, required=False, help='CSV文件路径或目录')
    parser.add_argument('--start-time', type=str, default='13:00', help='扫描开始(默认13:00)')
    parser.add_argument('--end-time', type=str, default='16:00', help='扫描结束(默认16:00)')
    parser.add_argument('--lookback', type=int, default=30, help='回看分钟数(默认30)')
    parser.add_argument('--symbols', type=str, default=None, help='指定股票(逗号分隔)')
    args = parser.parse_args()

    # 加载数据(前推lookback分钟)
    start_h, start_m = map(int, args.start_time.split(':'))
    load_start_minutes = start_h * 60 + start_m - args.lookback
    load_start = f"{load_start_minutes // 60:02d}:{load_start_minutes % 60:02d}"

    print("=" * 60)
    print("  Range Arb Backtest V2 - Phase 1: Awakening Detection")
    print(f"  Date: {args.date}")
    print(f"  Scan: {args.start_time} ~ {args.end_time}")
    print(f"  Lookback: {args.lookback} min (loading from {load_start})")
    print("=" * 60)

    df = load_csv(args.csv_dir, start_time=load_start, end_time=args.end_time)
    if df.empty:
        print("No data loaded.")
        return

    # 过滤symbols
    if args.symbols:
        symbols = [s.strip().upper() for s in args.symbols.split(',')]
        df = df[df['symbol'].isin(symbols)]

    sym_list = df['symbol'].unique()
    print(f"\nLoaded {len(df)} bars, {len(sym_list)} symbols")

    # 逐symbol检测
    all_events = []
    for sym in sym_list:
        sym_df = df[df['symbol'] == sym].copy()
        events = detect_awakenings(
            symbol=sym,
            bars=sym_df,
            scan_start=args.start_time,
            scan_end=args.end_time,
            lookback=args.lookback,
        )
        
        # Phase 2: Range Discovery
        for event in events:
            ranges = discover_ranges(event, sym_df)
            event.ranges = ranges
            
            # Phase 3: Forward Validation
            for r in event.ranges:
                r.quality = assess_quality(r, sym_df, event.confirmed_activity_time)
                r.validation = validate_range(r, sym_df, event.confirmed_activity_time)
            
        all_events.extend(events)

    # 输出
    print(f"\n{'=' * 60}")
    print(f"  Awakening Events: {len(all_events)}")
    print(f"{'=' * 60}\n")

    if not all_events:
        print("No awakening events detected.")
        return

    # 表头
    print(f"{'Symbol':<12}{'First':<10}{'Confirmed':<12}{'Quiet':<7}"
          f"{'ActRatio':<10}{'Sequence':<10}{'Vol30m':<8}{'Vol5m':<8}")
    print("-" * 77)

    for e in all_events:
        ratio_str = f"{e.activation_ratio:.1f}" if e.activation_ratio else "INF"
        print(f"{e.symbol:<12}"
              f"{e.first_activity_time.strftime('%H:%M'):<10}"
              f"{e.confirmed_activity_time.strftime('%H:%M'):<12}"
              f"{e.quiet_minutes:<7}"
              f"{ratio_str:<10}"
              f"{e.active_sequence_length:<10}"
              f"{e.previous_30min_volume:<8}"
              f"{e.current_5min_volume:<8}")

    print(f"\n{'=' * 60}")
    
    # 输出 Range Discovery 结果
    print(f"\n{'=' * 60}")
    print(f"  Range Discovery Results")
    print(f"{'=' * 60}\n")

    for e in all_events:
        if not e.ranges:
            print(f"{e.symbol} @ {e.confirmed_activity_time.strftime('%H:%M')}: No ranges found")
            continue
        
        print(f"{e.symbol} @ {e.confirmed_activity_time.strftime('%H:%M')}:")
        print(f"  {'Horizon':<10}{'VA Low':<10}{'VA High':<10}{'Width':<8}"
              f"{'VolInVA':<10}{'Bars':<6}{'Volume':<8}{'Duration'}")
        print(f"  {'-' * 68}")
        for r in e.ranges:
            print(f"  {r.horizon_minutes:<10}"
                  f"${r.value_area_low:<9.2f}"
                  f"${r.value_area_high:<9.2f}"
                  f"${r.range_width:<7.2f}"
                  f"{r.volume_in_va_pct:<10.0%}"
                  f"{r.active_bars_in_window:<6}"
                  f"{r.total_volume_in_window:<8}"
                  f"{r.range_duration}")
        print()

    # 合并输出: Range + Quality + Validation
    print(f"\n{'=' * 60}")
    print(f"  Complete Results: Range + Quality + Validation")
    print(f"{'=' * 60}\n")

    for e in all_events:
        if not e.ranges:
            continue
        
        print(f"{e.symbol} @ {e.confirmed_activity_time.strftime('%H:%M')} "
              f"(seq={e.active_sequence_length}min, ratio={e.activation_ratio or 'INF':.1f}):")
        print(f"  {'Hz':<5}{'VA':<20}{'Q':<5}{'Hold':<7}{'Act':<6}"
              f"{'RT':<4}{'PnL':<8}{'Valid':<7}{'Revert':<7}{'Bal':<6}{'Drift'}")
        print(f"  {'-' * 80}")
        
        for r in e.ranges:
            q = r.quality
            v = r.validation
            
            q_score = q.score if q else '-'
            hold = f"{v.hold_rate:.0%}" if v else '-'
            act = f"{v.active_rate:.0%}" if v else '-'
            rt = v.round_trips if v else '-'
            pnl = f"${v.theoretical_pnl:.1f}" if v else '-'
            valid = '✓' if (v and v.validated) else '✗'
            revert = q.mean_reversion_count if q else '-'
            bal = f"{q.volume_balance:.1f}" if q else '-'
            drift = f"{q.vwap_drift:.2f}" if q else '-'
            
            print(f"  {r.horizon_minutes:<5}"
                  f"${r.value_area_low:.1f}-${r.value_area_high:.1f}({r.range_width:.1f})  "
                  f"{q_score:<5}{hold:<7}{act:<6}"
                  f"{rt:<4}{pnl:<8}{valid:<7}{revert:<7}{bal:<6}{drift}")
        print()

    # Phase 5: Analysis
    results_df = build_results_table(all_events)
    
    if not results_df.empty:
        print_ranking(results_df)
        print_feature_comparison(results_df)
        save_results(results_df, args.date)