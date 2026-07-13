"""觉醒事件检测"""
import pandas as pd
from datetime import datetime, timedelta
from typing import List
from .models import AwakenEvent, DormantState
from .dormant import calculate_dormant_state


def detect_awakenings(
    symbol: str,
    bars: pd.DataFrame,
    scan_start: str = '13:00',
    scan_end: str = '16:00',
    lookback: int = 30,
    confirm_bars: int = 3,
    dedup_window: int = 15,
) -> List[AwakenEvent]:
    """检测觉醒事件。
    
    扫描逻辑:
    1. 逐分钟遍历 scan_start ~ scan_end
    2. 找到 first_activity: volume>0 且之前存在沉睡(quiet_minutes >= 5)
    3. 从 first_activity 起找 confirmed: 连续 confirm_bars 根 volume>0
    4. 计算各特征
    5. 10分钟内去重(保留activation_ratio最大的)
    
    Args:
        symbol: 股票代码
        bars: 该symbol全部K线(已排序)
        scan_start: 扫描开始时间
        scan_end: 扫描结束时间
        lookback: 沉睡判定回看分钟
        confirm_bars: 确认连续有成交的根数
        dedup_window: 去重窗口(分钟)
    """
    bars = bars.sort_values('bar_time').reset_index(drop=True)

    # 构建时间序列索引(方便按分钟访问)
    bars_indexed = bars.set_index('bar_time')

    # 确定扫描范围
    date = bars['bar_time'].iloc[0].date()
    scan_start_dt = datetime.combine(date, datetime.strptime(scan_start, '%H:%M').time())
    scan_end_dt = datetime.combine(date, datetime.strptime(scan_end, '%H:%M').time())

    events = []
    skip_until = None  # 去重: 跳过已处理的时间段

    t = scan_start_dt
    while t < scan_end_dt:
        if skip_until and t < skip_until:
            t += timedelta(minutes=1)
            continue

        # 当前分钟的bar
        current_bar = bars[bars['bar_time'] == t]
        if current_bar.empty or current_bar.iloc[0]['volume'] == 0:
            t += timedelta(minutes=1)
            continue

        # 有成交 - 检查之前是否沉睡
        dormant = calculate_dormant_state(bars, t, lookback=lookback)

        # 宽松条件: quiet_minutes >= 2 (之前至少2分钟无成交)
        if dormant.quiet_minutes < 2 or current_bar.iloc[0]['volume'] < 50:
            t += timedelta(minutes=1)
            continue

        # 这是一个 first_activity 候选
        first_activity_time = t
        first_active_volume = int(current_bar.iloc[0]['volume'])

        # 寻找 confirmed_activity_time: 从first_activity起连续confirm_bars根有成交
        confirmed_time = _find_confirmed(bars, first_activity_time, confirm_bars)
        if confirmed_time is None:
            t += timedelta(minutes=1)
            continue

        # 计算特征
        event = _build_event(
            symbol=symbol,
            bars=bars,
            first_activity_time=first_activity_time,
            confirmed_activity_time=confirmed_time,
            dormant=dormant,
            first_active_volume=first_active_volume,
            lookback=lookback,
        )

        if event.activation_ratio is not None and event.activation_ratio < 1.0:
            t += timedelta(minutes=1)
            continue

        events.append(event)

        # 跳过当前事件的active_sequence范围，避免重复检测
        skip_until = confirmed_time + timedelta(minutes=event.active_sequence_length)
        t = max(t + timedelta(minutes=1), skip_until)

    # 去重: dedup_window分钟内保留activation_ratio最大的
    events = _dedup_events(events, dedup_window)

    # 追加过滤: 保留 active_sequence_length >= 60 的长期觉醒事件
    # events = [e for e in events if e.active_sequence_length >= 60]

    # 保留最长的一个
    if events:
        events.sort(key=lambda e: e.active_sequence_length, reverse=True)
        events = [events[0]]

    return events


def _find_confirmed(bars: pd.DataFrame, start: datetime, confirm_bars: int) -> datetime:
    """从start开始，找连续confirm_bars根volume>0的起点。
    
    如果start本身开始就连续满足，返回start。
    否则在start后20分钟内搜索。
    """
    search_end = start + timedelta(minutes=20)
    window = bars[(bars['bar_time'] >= start) & (bars['bar_time'] <= search_end)]
    window = window.sort_values('bar_time')

    consecutive = 0
    candidate_start = None

    for _, row in window.iterrows():
        if row['volume'] > 0:
            if consecutive == 0:
                candidate_start = row['bar_time']
            consecutive += 1
            if consecutive >= confirm_bars:
                return candidate_start
        else:
            consecutive = 0
            candidate_start = None

    return None


def _calculate_active_sequence(bars: pd.DataFrame, start: datetime, min_active_ratio: float = 0.60, window_size: int = 10) -> int:
    """从start开始，找有成交K线占比≥min_active_ratio的最长连续窗口。
    
    方法：从start向后逐分钟扩展，每次检查最近window_size根的活跃占比。
    当最近window_size根的占比 < min_active_ratio 时终止。
    
    Args:
        bars: 全部K线
        start: 起始时间
        min_active_ratio: 最低活跃占比(默认60%)
        window_size: 检查窗口大小(默认10分钟)
    
    Returns:
        活跃序列总分钟数
    """
    after = bars[bars['bar_time'] >= start].sort_values('bar_time')
    
    if after.empty:
        return 0
    
    volumes = after['volume'].values
    length = 0
    
    # 增加一个整体宽容度，允许偶尔的低迷不至于立即打断整个超长sequence
    for i in range(len(volumes)):
        length = i + 1
        
        # 前window_size根还不够，无条件继续
        if length <= window_size:
            continue
        
        # 检查最近window_size根的活跃占比
        recent = volumes[max(0, i - window_size + 1):i + 1]
        active_count = (recent > 0).sum()
        ratio = active_count / len(recent)
        
        # 同时检查更大窗口(例如30分钟)的占比，如果大窗口占比很高，允许小窗口偶尔不达标
        large_window_size = 30
        if length > large_window_size:
            large_recent = volumes[max(0, i - large_window_size + 1):i + 1]
            large_active_count = (large_recent > 0).sum()
            large_ratio = large_active_count / len(large_recent)
            if large_ratio >= 0.5: # 大窗口有一半时间活跃，继续容忍
                continue

        if ratio < min_active_ratio:
            length = i  # 回退到上一根
            break
            
    return length


def _build_event(
    symbol: str,
    bars: pd.DataFrame,
    first_activity_time: datetime,
    confirmed_activity_time: datetime,
    dormant: DormantState,
    first_active_volume: int,
    lookback: int,
) -> AwakenEvent:
    """构建完整的 AwakenEvent。"""
    # previous_30min_volume
    prev_start = confirmed_activity_time - timedelta(minutes=lookback)
    prev_window = bars[
        (bars['bar_time'] >= prev_start) & (bars['bar_time'] < confirmed_activity_time)
    ]
    previous_30min_volume = int(prev_window['volume'].sum())

    # current_5min_volume
    cur_end = confirmed_activity_time + timedelta(minutes=5)
    cur_window = bars[
        (bars['bar_time'] >= confirmed_activity_time) & (bars['bar_time'] < cur_end)
    ]
    current_5min_volume = int(cur_window['volume'].sum())

    # activation_ratio
    if previous_30min_volume > 0:
        expected_5min = previous_30min_volume / 6
        activation_ratio = current_5min_volume / expected_5min
    else:
        activation_ratio = None

    # active_sequence_length
    active_sequence_length = _calculate_active_sequence(bars, confirmed_activity_time)

    return AwakenEvent(
        symbol=symbol,
        first_activity_time=first_activity_time,
        confirmed_activity_time=confirmed_activity_time,
        quiet_minutes=dormant.quiet_minutes,
        previous_30min_volume=previous_30min_volume,
        current_5min_volume=current_5min_volume,
        activation_ratio=activation_ratio,
        active_sequence_length=active_sequence_length,
        first_active_volume=first_active_volume,
        active_ratio_before=dormant.active_ratio,
    )


def _dedup_events(events: List[AwakenEvent], window_minutes: int) -> List[AwakenEvent]:
    """去重: window_minutes分钟内保留activation_ratio最大的事件。"""
    if not events:
        return events

    events.sort(key=lambda e: e.confirmed_activity_time)
    result = [events[0]]

    for event in events[1:]:
        last = result[-1]
        diff = (event.confirmed_activity_time - last.confirmed_activity_time).total_seconds() / 60

        if diff < window_minutes:
            # 保留activation_ratio更大的
            last_ratio = last.activation_ratio or 0
            curr_ratio = event.activation_ratio or 0
            if curr_ratio > last_ratio:
                result[-1] = event
        else:
            result.append(event)

    return result