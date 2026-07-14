"""结果分析 + 输出"""
import os
import pandas as pd
from typing import List
from .models import AwakenEvent, RangeEvent


def calculate_opportunity_score(event: AwakenEvent, range_event: RangeEvent) -> float:
    """计算单个 horizon 的 Opportunity Score。
    
    公式:
        RT_score (30%) + hold_score (25%) + quality_score (25%) + activation_score (20%)
    
    每项归一化到 0-1 范围。
    """
    v = range_event.validation
    q = range_event.quality
    
    if v is None:
        return 0.0
    
    # RT_score: RT=0->0, RT=1->0.3, RT=2->0.6, RT>=3->1.0
    rt = v.round_trips
    if rt >= 3:
        rt_score = 1.0
    elif rt == 2:
        rt_score = 0.6
    elif rt == 1:
        rt_score = 0.3
    else:
        rt_score = 0.0
    
    # hold_score: 直接用 hold_rate
    hold_score = v.hold_rate
    
    # quality_score: 归一化到 0-1
    quality_score = (q.score / 100.0) if q else 0.0
    
    # activation_score: ratio归一化，cap at 10
    ratio = event.activation_ratio or 0
    activation_score = min(ratio / 10.0, 1.0)
    
    score = (rt_score * 0.30 +
             hold_score * 0.25 +
             quality_score * 0.25 +
             activation_score * 0.20)
    
    return round(score * 100, 1)  # 返回 0-100 分


def calculate_candidate_score(event: AwakenEvent, range_event: RangeEvent) -> float:
    """基于因子分析的 Candidate Score (只用发现时已有信息)。
    
    公式:
        Activation Quality  * 25%  (渐进式觉醒比爆发式好)
        Active Rate Proxy   * 25%  (trade_count_avg代理)
        VWAP Stability      * 20%  (低drift = 非趋势)
        Volume Balance      * 15%  (前后均衡)
        Range Structure     * 15%  (rotation + edge touches)
    """
    q = range_event.quality
    if q is None:
        return 0.0
    
    # 1. Activation Quality (25%)
    # ratio 2-10: best, 10-30: good, 30-100: weak, >100: bad
    ratio = event.activation_ratio or 0
    if 2 <= ratio <= 10:
        act_score = 1.0
    elif 10 < ratio <= 30:
        act_score = 0.7
    elif 30 < ratio <= 100:
        act_score = 0.3
    elif ratio > 100:
        act_score = 0.0
    else:  # ratio < 2 (too gradual or no prior volume)
        act_score = 0.5
    
    # 2. Active Rate Proxy: trade_count_avg (25%)
    tc = q.trade_count_avg
    if tc >= 8:
        active_score = 1.0
    elif tc >= 5:
        active_score = 0.7
    elif tc >= 3:
        active_score = 0.4
    else:
        active_score = 0.0
    
    # 3. VWAP Stability (20%)
    drift = q.vwap_drift
    if drift < 0.5:
        drift_score = 1.0
    elif drift < 1.0:
        drift_score = 0.7
    elif drift < 2.0:
        drift_score = 0.4
    else:
        drift_score = 0.0
    
    # 4. Volume Balance (15%)
    bal = q.volume_balance
    if 0.5 <= bal <= 2.0:
        bal_score = 1.0
    elif 0.3 <= bal <= 3.0:
        bal_score = 0.6
    else:
        bal_score = 0.0
    
    # 5. Range Structure: rotation + edge touches (15%)
    rot = q.rotation_count
    touches_min = min(q.edge_touch_high, q.edge_touch_low)
    if rot >= 3 and touches_min >= 2:
        struct_score = 1.0
    elif rot >= 2 or touches_min >= 2:
        struct_score = 0.6
    elif rot >= 1 or touches_min >= 1:
        struct_score = 0.3
    else:
        struct_score = 0.0
    
    score = (act_score * 0.25 +
             active_score * 0.25 +
             drift_score * 0.20 +
             bal_score * 0.15 +
             struct_score * 0.15)
    
    return round(score * 100, 1)


def build_results_table(events: List[AwakenEvent]) -> pd.DataFrame:
    """将全部事件展平为 DataFrame，每行一个 (event, horizon) 组合。"""
    rows = []
    for e in events:
        for r in e.ranges:
            v = r.validation
            q = r.quality
            opp_score = calculate_opportunity_score(e, r)
            
            row = {
                'symbol': e.symbol,
                'confirmed_time': e.confirmed_activity_time.strftime('%H:%M'),
                'quiet_minutes': e.quiet_minutes,
                'activation_ratio': e.activation_ratio,
                'active_sequence': e.active_sequence_length,
                'active_ratio_before': e.active_ratio_before,
                'prev_30min_vol': e.previous_30min_volume,
                'cur_5min_vol': e.current_5min_volume,
                'horizon': r.horizon_minutes,
                'va_low': r.value_area_low,
                'va_high': r.value_area_high,
                'range_width': r.range_width,
                'vol_in_va_pct': r.volume_in_va_pct,
                'active_bars': r.active_bars_in_window,
                'total_volume': r.total_volume_in_window,
                'range_duration': r.range_duration,
            }
            
            if q:
                row.update({
                    'q_reversion': q.mean_reversion_count,
                    'q_balance': q.volume_balance,
                    'q_drift': q.vwap_drift,
                    'q_max_bar_pct': q.max_single_bar_pct,
                    'q_trade_count': q.trade_count_avg,
                    'q_total_volume': q.total_volume,
                    'q_score': q.score,
                })
            
            if v:
                row.update({
                    'v_hold_rate': v.hold_rate,
                    'v_active_rate': v.active_rate,
                    'v_max_excursion': v.max_excursion,
                    'v_broke_at': v.broke_at_minute,
                    'v_entry_hits': v.entry_hits,
                    'v_exit_hits': v.exit_hits,
                    'v_round_trips': v.round_trips,
                    'v_pnl': v.theoretical_pnl,
                    'v_validated': v.validated,
                })
            
            row['opportunity_score'] = opp_score
            row['candidate_score'] = calculate_candidate_score(e, r)
            
            # 新质量字段
            if q:
                row['q_rotation'] = q.rotation_count
                row['q_edge_high'] = q.edge_touch_high
                row['q_edge_low'] = q.edge_touch_low
                
            rows.append(row)
    
    return pd.DataFrame(rows)


def print_ranking(df: pd.DataFrame, top_n: int = 30):
    """打印排名表。"""
    if df.empty:
        print("No results to rank.")
        return
    
    df = df.copy()
    df = df.fillna({
        'q_score': 0, 
        'v_round_trips': 0, 
        'v_hold_rate': 0, 
        'v_pnl': 0, 
        'v_validated': False
    })
    
    ranked = df.sort_values('candidate_score', ascending=False).head(top_n)
    
    print(f"\n{'=' * 70}")
    print(f"  Opportunity Ranking (Top {min(top_n, len(ranked))})")
    print(f"{'=' * 70}\n")
    
    print(f"{'#':<4}{'Symbol':<10}{'Time':<7}{'Hz':<4}{'VA':<18}"
          f"{'Q':<5}{'RT':<4}{'Hold':<6}{'PnL':<7}{'CandScr':<9}{'OppScr':<8}{'Valid'}")
    print("-" * 70)
    
    for rank, (_, row) in enumerate(ranked.iterrows(), 1):
        valid = 'Y' if row.get('v_validated', False) else 'N'
        rt = int(row.get('v_round_trips', 0))
        hold = f"{row.get('v_hold_rate', 0):.0%}"
        pnl = f"${row.get('v_pnl', 0):.1f}"
        q = int(row.get('q_score', 0))
        cand = row.get('candidate_score', 0)
        
        print(f"{rank:<4}{row['symbol']:<10}{row['confirmed_time']:<7}"
              f"{row['horizon']:<4}"
              f"${row['va_low']:.0f}-${row['va_high']:.0f}({row['range_width']:.1f})  "
              f"{q:<5}{rt:<4}{hold:<6}{pnl:<7}"
              f"{cand:<9}{row['opportunity_score']:<8}{valid}")


def print_feature_comparison(df: pd.DataFrame):
    """打印 validated=True vs False 的特征对比。"""
    if 'v_validated' not in df.columns:
        print("\nNo validation data for feature comparison.")
        return
    
    valid_df = df[df['v_validated'] == True]
    invalid_df = df[df['v_validated'] == False]
    
    print(f"\n{'=' * 70}")
    print(f"  Feature Comparison: Validated (n={len(valid_df)}) vs Not (n={len(invalid_df)})")
    print(f"{'=' * 70}\n")
    
    features = [
        ('quiet_minutes', 'Quiet Minutes'),
        ('activation_ratio', 'Activation Ratio'),
        ('active_sequence', 'Active Sequence'),
        ('range_width', 'Range Width ($)'),
        ('vol_in_va_pct', 'Vol in VA (%)'),
        ('q_score', 'Quality Score'),
        ('q_reversion', 'Mean Reversion'),
        ('q_balance', 'Volume Balance'),
        ('q_drift', 'VWAP Drift'),
        ('q_trade_count', 'Trade Count Avg'),
        ('q_rotation', 'Rotation Count'),
        ('q_edge_high', 'Edge Touch High'),
        ('q_edge_low', 'Edge Touch Low'),
        ('candidate_score', 'Candidate Score'),
        ('v_hold_rate', 'Hold Rate'),
        ('v_active_rate', 'Active Rate'),
    ]
    
    print(f"{'Feature':<22}{'Validated':<15}{'Not Valid':<15}{'Diff'}")
    print("-" * 60)
    
    for col, label in features:
        if col not in df.columns:
            continue
        v_mean = valid_df[col].mean() if len(valid_df) > 0 else 0
        nv_mean = invalid_df[col].mean() if len(invalid_df) > 0 else 0
        diff = v_mean - nv_mean
        
        print(f"{label:<22}{v_mean:<15.3f}{nv_mean:<15.3f}{diff:+.3f}")


def print_regulars(df: pd.DataFrame, top_n: int = 20):
    """打印多日扫描中反复出现的"常客"股票排名。"""
    if 'trade_date' not in df.columns or df.empty:
        return
    
    # 只看有验证通过的记录
    valid_df = df[df.get('v_validated', pd.Series(dtype=bool)) == True]
    
    if valid_df.empty:
        print("\n  No validated events for regular analysis.")
        return
    
    # 按 symbol 聚合
    agg = valid_df.groupby('symbol').agg(
        days=('trade_date', 'nunique'),
        total_rt=('v_round_trips', 'sum'),
        avg_rt=('v_round_trips', 'mean'),
        avg_score=('opportunity_score', 'mean'),
        avg_pnl=('v_pnl', 'mean'),
        avg_width=('range_width', 'mean'),
        total_events=('symbol', 'count'),
    ).reset_index()
    
    # 常客分 = 出现天数 * 平均RT
    agg['regular_score'] = agg['days'] * agg['avg_rt']
    agg = agg.sort_values('regular_score', ascending=False).head(top_n)
    
    print(f"\n{'=' * 70}")
    print(f"  Regular Candidates (appear across multiple days)")
    print(f"{'=' * 70}\n")
    
    print(f"{'#':<4}{'Symbol':<12}{'Days':<6}{'Events':<8}{'TotalRT':<9}"
          f"{'AvgRT':<7}{'AvgPnL':<8}{'AvgWidth':<9}{'RegScore'}")
    print("-" * 70)
    
    for rank, (_, row) in enumerate(agg.iterrows(), 1):
        print(f"{rank:<4}{row['symbol']:<12}"
              f"{int(row['days']):<6}{int(row['total_events']):<8}"
              f"{int(row['total_rt']):<9}{row['avg_rt']:<7.1f}"
              f"${row['avg_pnl']:<7.1f}${row['avg_width']:<8.1f}"
              f"{row['regular_score']:.1f}")


def save_results(df: pd.DataFrame, date: str, output_dir: str = '.'):
    """保存排名表(txt)和全量事件(csv)。"""
    if df.empty:
        print(f"\n  No results to save for {date}")
        return
        
    # 排名表 txt
    txt_path = os.path.join(output_dir, f"range_arb_v2_{date}.txt")
    ranked = df.sort_values('opportunity_score', ascending=False)
    
    with open(txt_path, 'w', encoding='utf-8') as f:
        f.write(f"Range Arb V2 Results - {date}\n")
        f.write(f"Events: {len(df)}\n")
        f.write(f"Validated: {df.get('v_validated', pd.Series(dtype=bool)).sum()}\n\n")
        
        for rank, (_, row) in enumerate(ranked.iterrows(), 1):
            valid = 'YES' if row.get('v_validated', False) else 'no'
            f.write(f"{rank}. {row['symbol']} {row['confirmed_time']} "
                    f"{row['horizon']}min "
                    f"VA=${row['va_low']:.1f}-${row['va_high']:.1f} "
                    f"Q={row.get('q_score', '-')} "
                    f"RT={row.get('v_round_trips', 0)} "
                    f"PnL=${row.get('v_pnl', 0):.1f} "
                    f"OppScore={row['opportunity_score']} "
                    f"[{valid}]\n")
    
    print(f"\n  Saved: {txt_path}")
    
    # 全量事件 csv
    csv_path = os.path.join(output_dir, f"range_arb_v2_{date}_events.csv")
    df.to_csv(csv_path, index=False)
    print(f"  Saved: {csv_path}")