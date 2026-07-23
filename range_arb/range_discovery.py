"""区间发现 - 多周期Volume Profile"""
import pandas as pd
from datetime import datetime, timedelta
from typing import List
from .models import AwakenEvent, RangeEvent
from .volume_profile import calculate_volume_profile


HORIZONS = [10, 15, 30, 45, 60]  # 检测窗口分钟数


def discover_ranges(
    event: AwakenEvent,
    bars: pd.DataFrame,
    horizons: List[int] = None,
    min_active_bars: int = 5,
) -> List[RangeEvent]:
    """对一个觉醒事件，计算多周期的Range。
    
    Args:
        event: 觉醒事件
        bars: 该symbol全部K线
        horizons: 检测窗口列表(分钟)
        min_active_bars: 窗口内最少有成交K线数
    
    Returns:
        RangeEvent列表(每个horizon一个，不满足条件的跳过)
    """
    if horizons is None:
        horizons = HORIZONS
    
    results = []
    start = event.confirmed_activity_time
    
    for horizon in horizons:
        end = start + timedelta(minutes=horizon)
        window = bars[(bars['bar_time'] >= start) & (bars['bar_time'] < end)]
        
        if window.empty:
            continue
        
        active_bars = window[window['volume'] > 0]
        if len(active_bars) < min_active_bars:
            continue
        
        # 计算 Volume Profile
        vp = calculate_volume_profile(window)
        if vp is None:
            continue
        
        # 计算 range_duration: VWAP连续落在VA内的最长分钟数
        range_duration = _calc_range_duration(active_bars, vp['va_low'], vp['va_high'])
        
        range_event = RangeEvent(
            horizon_minutes=horizon,
            value_area_low=vp['va_low'],
            value_area_high=vp['va_high'],
            range_width=round(vp['va_high'] - vp['va_low'], 2),
            volume_in_va_pct=vp['vol_in_va_pct'],
            active_bars_in_window=len(active_bars),
            total_volume_in_window=vp['total_volume'],
            range_duration=range_duration,
        )
        results.append(range_event)
    
    return results


def _calc_range_duration(active_bars: pd.DataFrame, va_low: float, va_high: float) -> int:
    """计算VWAP连续落在VA内的最长分钟数。"""
    if 'vwap' not in active_bars.columns:
        return 0
    
    vwaps = active_bars['vwap'].values
    max_streak = 0
    current_streak = 0
    
    for v in vwaps:
        if pd.notna(v) and va_low <= v <= va_high:
            current_streak += 1
            max_streak = max(max_streak, current_streak)
        else:
            current_streak = 0
    
    return max_streak