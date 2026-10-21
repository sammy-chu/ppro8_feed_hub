"""前向验证 - 区间维持性检测 + 状态机Round-Trip模拟"""
import pandas as pd
from datetime import datetime, timedelta
from typing import Optional
from .models import RangeEvent, ValidationResult

def validate_range(
    range_event: RangeEvent,
    bars: pd.DataFrame,
    range_start: datetime,
    validation_minutes: int = 30,
    tolerance_pct: float = 0.15,
    break_threshold_pct: float = 0.50,
) -> Optional[ValidationResult]:
    """验证区间在未来N分钟是否维持。

    Args:
        range_event: 要验证的区间
        bars: 该symbol全部K线
        range_start: 区间检测的起始时间(confirmed_activity_time)
        validation_minutes: 验证窗口分钟数
        tolerance_pct: 触及边界的容差(占width比例)
        break_threshold_pct: 突破判定阈值(超出width的比例)

    Returns:
        ValidationResult, None if insufficient data
    """
    # 验证窗口: 区间检测结束后的N分钟
    val_start = range_start + timedelta(minutes=range_event.horizon_minutes)
    val_end = val_start + timedelta(minutes=validation_minutes)

    window = bars[(bars['bar_time'] >= val_start) & (bars['bar_time'] < val_end)]

    if window.empty:
        return None

    total_bars = len(window)
    active_bars = window[window['volume'] > 0]

    if active_bars.empty:
        return None

    va_low = range_event.value_area_low
    va_high = range_event.value_area_high
    width = range_event.range_width
    tolerance = max(width * tolerance_pct, 0.10)  # 最少$0.10
    break_distance = width * break_threshold_pct

    # 基础指标
    # hold_rate: 有成交K线中，VWAP落在VA内的占比
    vwaps = active_bars['vwap'].dropna().values
    if len(vwaps) == 0:
        return None

    in_va = ((vwaps >= va_low) & (vwaps <= va_high)).sum()
    hold_rate = in_va / len(vwaps)

    # active_rate: 验证窗口中有成交K线占比
    active_rate = len(active_bars) / total_bars

    # max_excursion: VWAP超出VA的最大距离
    excursions_low = va_low - vwaps[vwaps < va_low] if (vwaps < va_low).any() else [0]
    excursions_high = vwaps[vwaps > va_high] - va_high if (vwaps > va_high).any() else [0]
    max_excursion = max(max(excursions_low), max(excursions_high))

    # broke_at_minute: 首次VWAP超出VA + break_distance的分钟
    broke_at_minute = None
    for i, (_, row) in enumerate(active_bars.iterrows()):
        v = row['vwap']
        if pd.notna(v) and (v < va_low - break_distance or v > va_high + break_distance):
            broke_at_minute = i + 1
            break

    # 状态机Round-Trip模拟
    round_trips, entry_hits, exit_hits = _simulate_round_trips(
        active_bars, va_low, va_high, tolerance
    )

    theoretical_pnl = round(round_trips * width, 2)

    # 综合判定
    validated = (hold_rate >= 0.50 and active_rate >= 0.40 and round_trips >= 2)

    return ValidationResult(
        validation_start=val_start,
        validation_end=val_end,
        hold_rate=round(hold_rate, 4),
        active_rate=round(active_rate, 4),
        max_excursion=round(max_excursion, 2),
        broke_at_minute=broke_at_minute,
        entry_hits=entry_hits,
        exit_hits=exit_hits,
        round_trips=round_trips,
        theoretical_pnl=theoretical_pnl,
        validated=validated,
    )

def _simulate_round_trips(
    bars: pd.DataFrame,
    va_low: float,
    va_high: float,
    tolerance: float,
) -> tuple:
    """状态机模拟round-trips。

    状态转换:
        WAIT_BUY: 等待价格进入买入区(VA下沿+tolerance内)
        HOLDING:  持有，等待价格进入卖出区(VA上沿-tolerance内)

    Returns:
        (round_trips, entry_hits, exit_hits)
    """
    state = 'WAIT_BUY'
    round_trips = 0
    entry_hits = 0
    exit_hits = 0

    buy_zone_upper = va_low + tolerance   # 价格 <= 此值视为进入买入区
    sell_zone_lower = va_high - tolerance  # 价格 >= 此值视为进入卖出区

    for _, row in bars.iterrows():
        price = row['vwap']
        if pd.isna(price):
            continue

        if state == 'WAIT_BUY':
            if price <= buy_zone_upper:
                state = 'HOLDING'
                entry_hits += 1
        elif state == 'HOLDING':
            if price >= sell_zone_lower:
                state = 'WAIT_BUY'
                exit_hits += 1
                round_trips += 1

    return round_trips, entry_hits, exit_hits