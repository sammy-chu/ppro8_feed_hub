"""区间质量评估"""
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
from typing import Optional
from .models import RangeEvent, QualityScore


def assess_quality(
    range_event: RangeEvent,
    bars: pd.DataFrame,
    range_start: datetime,
) -> Optional[QualityScore]:
    """评估区间检测窗口内的质量。
    
    Args:
        range_event: 区间事件
        bars: 该symbol全部K线
        range_start: 区间检测起始时间(confirmed_activity_time)
    
    Returns:
        QualityScore, None if insufficient data
    """
    # 取检测窗口内的K线
    window_end = range_start + timedelta(minutes=range_event.horizon_minutes)
    window = bars[(bars['bar_time'] >= range_start) & (bars['bar_time'] < window_end)]
    
    active = window[window['volume'] > 0].copy()
    if len(active) < 5:
        return None
    
    # 排除 spread capture 型（单tick做市商模式） 
    if 'trade_count' in active.columns: 
        avg_tc = active['trade_count'].mean() 
        if avg_tc < 3: 
            return None 
    
    va_low = range_event.value_area_low
    va_high = range_event.value_area_high
    width = range_event.range_width
    
    if width <= 0:
        return None
    
    # 1. mean_reversion_count: VWAP从VA边界回归中间50%的次数
    mean_reversion_count = _calc_mean_reversion(active, va_low, va_high, width)
    
    # 2. volume_balance: 前半volume / 后半volume
    volume_balance = _calc_volume_balance(active)
    
    # 3. vwap_drift: |首尾vwap差| / range_width
    vwap_drift = _calc_vwap_drift(active, width)
    
    # 4. max_single_bar_pct: 最大单根volume / 总volume
    total_vol = active['volume'].sum()
    max_single_bar_pct = float(active['volume'].max() / total_vol) if total_vol > 0 else 1.0
    
    # 5. trade_count_avg: 平均每根活跃K线的trade_count
    if 'trade_count' in active.columns:
        trade_count_avg = float(active['trade_count'].mean())
    else:
        trade_count_avg = 0.0
    
    # 综合评分 (每项20分)
    score = 0
    
    # mean_reversion: >=3 满分, >=1 部分分
    if mean_reversion_count >= 3:
        score += 20
    elif mean_reversion_count >= 1:
        score += 10
    
    # volume_balance: 0.5-2.0 之间满分
    if 0.5 <= volume_balance <= 2.0:
        score += 20
    elif 0.3 <= volume_balance <= 3.0:
        score += 10
    
    # vwap_drift: <=0.3 满分, <=0.5 部分分
    if vwap_drift <= 0.30:
        score += 20
    elif vwap_drift <= 0.50:
        score += 10
    
    # max_single_bar_pct: <=0.30 满分, <=0.50 部分分
    if max_single_bar_pct <= 0.30:
        score += 20
    elif max_single_bar_pct <= 0.50:
        score += 10
    
    # trade_count_avg: >=3 满分, >=1 部分分
    if trade_count_avg >= 3.0:
        score += 20
    elif trade_count_avg >= 1.0:
        score += 10
    
    # 新增: Rotation Count 和 Edge Touch
    rotation_count = _calc_rotation_count(active, va_low, va_high)
    edge_touch_high, edge_touch_low = _calc_edge_touches(active, va_low, va_high)
    
    return QualityScore(
        mean_reversion_count=mean_reversion_count,
        volume_balance=round(volume_balance, 3),
        vwap_drift=round(vwap_drift, 3),
        max_single_bar_pct=round(max_single_bar_pct, 3),
        trade_count_avg=round(trade_count_avg, 2),
        total_volume=int(total_vol),
        score=score,
        rotation_count=rotation_count,
        edge_touch_high=edge_touch_high,
        edge_touch_low=edge_touch_low,
    )


def _calc_mean_reversion(
    active: pd.DataFrame,
    va_low: float,
    va_high: float,
    width: float,
) -> int:
    """计算价格从VA边界回归中间50%区域的次数。
    
    逻辑:
    - 中间区域: va_low + width*0.25 ~ va_high - width*0.25
    - 边界区域: vwap在VA的上/下25%
    - 统计: 从边界区域进入中间区域的转换次数
    """
    if 'vwap' not in active.columns:
        return 0
    
    vwaps = active['vwap'].dropna().values
    if len(vwaps) < 3:
        return 0
    
    mid_low = va_low + width * 0.25
    mid_high = va_high - width * 0.25
    
    reversions = 0
    was_at_edge = False
    
    for v in vwaps:
        at_edge = (v <= mid_low) or (v >= mid_high)
        in_middle = mid_low < v < mid_high
        
        if was_at_edge and in_middle:
            reversions += 1
        
        was_at_edge = at_edge
    
    return reversions


def _calc_volume_balance(active: pd.DataFrame) -> float:
    """前半成交量 / 后半成交量。"""
    n = len(active)
    if n < 2:
        return 1.0
    
    mid = n // 2
    first_half_vol = active.iloc[:mid]['volume'].sum()
    second_half_vol = active.iloc[mid:]['volume'].sum()
    
    if second_half_vol == 0:
        return 10.0  # 后半无成交，极端不平衡
    
    return float(first_half_vol / second_half_vol)


def _calc_vwap_drift(active: pd.DataFrame, width: float) -> float:
    """|首尾vwap差| / range_width。"""
    if 'vwap' not in active.columns:
        return 0.0
    
    vwaps = active['vwap'].dropna()
    if len(vwaps) < 2:
        return 0.0
    
    first_vwap = vwaps.iloc[0]
    last_vwap = vwaps.iloc[-1]
    
    drift = abs(last_vwap - first_vwap) / width if width > 0 else 0.0
    return float(drift)


def _calc_rotation_count(active: pd.DataFrame, va_low: float, va_high: float) -> int:
    """计算价格穿越POC的完整旋转次数。
    
    旋转: 价格从上半区(>POC)进入下半区(<POC)或反之 = 1次穿越。
    2次穿越 = 1次完整旋转(一个来回)。
    """
    if 'vwap' not in active.columns:
        return 0
    
    vwaps = active['vwap'].dropna().values
    if len(vwaps) < 3:
        return 0
    
    poc = (va_low + va_high) / 2
    
    # 标记每个点在上半区(1)还是下半区(-1), 忽略恰好在POC上的
    zones = []
    for v in vwaps:
        if v > poc:
            zones.append(1)
        elif v < poc:
            zones.append(-1)
        # v == poc 不记录
    
    if len(zones) < 2:
        return 0
    
    # 统计穿越POC的次数
    crossings = 0
    for i in range(1, len(zones)):
        if zones[i] != zones[i-1]:
            crossings += 1
    
    # 2次穿越 = 1次完整旋转
    return crossings // 2


def _calc_edge_touches(
    active: pd.DataFrame,
    va_low: float,
    va_high: float,
    touch_pct: float = 0.15,
) -> tuple:
    """统计价格触及VA上下沿的次数(去重连续触及)。
    
    触及: VWAP进入VA边界 touch_pct*width 范围内。
    去重: 连续多根在同一边界区不重复计数。
    
    Returns:
        (high_touches, low_touches)
    """
    if 'vwap' not in active.columns:
        return 0, 0
    
    vwaps = active['vwap'].dropna().values
    width = va_high - va_low
    if width <= 0 or len(vwaps) < 2:
        return 0, 0
    
    touch_band = width * touch_pct
    high_zone = va_high - touch_band   # 价格 >= 此值 = 在上沿区
    low_zone = va_low + touch_band     # 价格 <= 此值 = 在下沿区
    
    high_touches = 0
    low_touches = 0
    was_at_high = False
    was_at_low = False
    
    for v in vwaps:
        at_high = v >= high_zone
        at_low = v <= low_zone
        
        # 进入上沿区(之前不在) = 一次新触及
        if at_high and not was_at_high:
            high_touches += 1
        # 进入下沿区(之前不在) = 一次新触及
        if at_low and not was_at_low:
            low_touches += 1
        
        was_at_high = at_high
        was_at_low = at_low
    
    return high_touches, low_touches