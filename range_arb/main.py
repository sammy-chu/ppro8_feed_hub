"""Pipeline主流程"""
import argparse
import sys
from .loader import load_csv, load_db
from .awakening import detect_awakenings
from .range_discovery import discover_ranges
from .range_quality import assess_quality
from .validation import validate_range
from .analyzer import build_results_table, print_ranking, print_feature_comparison, save_results, print_regulars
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


def process_single_day(
    trade_date: str,
    csv_dir: str = None,
    start_time: str = '13:00',
    end_time: str = '16:00',
    lookback: int = 30,
    symbols: list = None,
    verbose: bool = True,
) -> list:
    """处理单日数据，返回该日全部 AwakenEvent 列表。"""
    # 加载
    start_h, start_m = map(int, start_time.split(':'))
    load_start_minutes = start_h * 60 + start_m - lookback
    load_start = f"{load_start_minutes // 60:02d}:{load_start_minutes % 60:02d}"

    if csv_dir:
        df = load_csv(csv_dir, start_time=load_start, end_time=end_time)
    else:
        df = load_db(trade_date, start_time=load_start, end_time=end_time, symbols=symbols)

    if df.empty:
        if verbose:
            print(f"  [{trade_date}] No data")
        return []

    if symbols:
        df = df[df['symbol'].isin(symbols)]

    sym_list = df['symbol'].unique()
    if verbose:
        print(f"  [{trade_date}] {len(df)} bars, {len(sym_list)} symbols")

    # Pipeline
    all_events = []
    for i, sym in enumerate(sym_list):
        if (i+1) % 10 == 0:
            print(f"  [DEBUG] Processed {i+1}/{len(sym_list)} symbols...", flush=True)
        sym_df = df[df['symbol'] == sym].copy()
        events = detect_awakenings(
            symbol=sym,
            bars=sym_df,
            scan_start=start_time,
            scan_end=end_time,
            lookback=lookback,
        )
        
        for event in events:
            event.ranges = discover_ranges(event, sym_df)
            for r in event.ranges:
                r.quality = assess_quality(r, sym_df, event.confirmed_activity_time)
                r.validation = validate_range(r, sym_df, event.confirmed_activity_time)
        
        all_events.extend(events)

    if verbose:
        validated_count = sum(1 for e in all_events for r in e.ranges 
                           if r.validation and r.validation.validated)
        print(f"  [{trade_date}] Events: {len(all_events)}, Validated ranges: {validated_count}")

    return all_events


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

    dates = parse_date_range(args.date, getattr(args, 'date_range', None))
    if not dates:
        return

    symbols = None
    if args.symbols:
        symbols = [s.strip().upper() for s in args.symbols.split(',')]

    print("=" * 60)
    print("  Range Arb Backtest V2")
    print(f"  Dates: {dates[0]}" + (f" ~ {dates[-1]} ({len(dates)} days)" if len(dates) > 1 else ""))
    print(f"  Scan: {args.start_time} ~ {args.end_time}")
    print("=" * 60)

    # 多日循环
    all_events = []
    for trade_date in dates:
        day_events = process_single_day(
            trade_date=trade_date,
            csv_dir=args.csv_dir,
            start_time=args.start_time,
            end_time=args.end_time,
            lookback=args.lookback,
            symbols=symbols,
            verbose=True,
        )
        # 为每个事件标记日期(用于聚合)
        for e in day_events:
            e._trade_date = trade_date  # 临时属性
        all_events.extend(day_events)

    if not all_events:
        print("\nNo events detected across all dates.")
        return

    # 构建结果表
    results_df = build_results_table(all_events)
    # 添加日期列
    date_col = []
    for e in all_events:
        for _ in e.ranges:
            date_col.append(getattr(e, '_trade_date', 'unknown'))
    if len(date_col) == len(results_df):
        results_df.insert(0, 'trade_date', date_col)

    # 输出
    print_ranking(results_df)
    
    if len(dates) >= 1:
        print_regulars(results_df)
    
    print_feature_comparison(results_df)
    
    # 保存
    date_label = dates[0] if len(dates) == 1 else f"{dates[0]}_{dates[-1]}"
    save_results(results_df, date_label)