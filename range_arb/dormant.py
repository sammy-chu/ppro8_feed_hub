"""沉睡状态计算"""
import pandas as pd
from datetime import datetime, timedelta
from .models import DormantState


def calculate_dormant_state(
    bars: pd.DataFrame,
    timestamp: datetime,
    lookback: int = 30
) -> DormantState:
    """计算指定时刻的沉睡状态。
    
    Args:
        bars: 该symbol的全部K线(已按时间排序)
        timestamp: 要计算的时刻
        lookback: 回看分钟数
    
    Returns:
        DormantState
    """
    lookback_start = timestamp - timedelta(minutes=lookback)

    # lookback窗口内的K线
    window = bars[(bars['bar_time'] >= lookback_start) & (bars['bar_time'] < timestamp)]

    if window.empty:
        return DormantState(
            timestamp=timestamp,
            lookback_minutes=lookback,
            active_minutes=0,
            active_ratio=0.0,
            total_volume=0,
            quiet_minutes=lookback,
        )

    active_bars = window[window['volume'] > 0]
    active_minutes = len(active_bars)
    active_ratio = active_minutes / lookback if lookback > 0 else 0.0
    total_volume = int(window['volume'].sum())

    # quiet_minutes: 从timestamp向前，连续volume=0的分钟数
    # 取timestamp之前的K线，按时间倒序
    before = bars[bars['bar_time'] < timestamp].sort_values('bar_time', ascending=False)
    quiet_minutes = 0
    for _, row in before.iterrows():
        if row['volume'] == 0:
            quiet_minutes += 1
        else:
            break

    return DormantState(
        timestamp=timestamp,
        lookback_minutes=lookback,
        active_minutes=active_minutes,
        active_ratio=active_ratio,
        total_volume=total_volume,
        quiet_minutes=quiet_minutes,
    )