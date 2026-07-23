"""数据模型定义"""
from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional, List

@dataclass
class QualityScore:
    """区间质量评估"""
    mean_reversion_count: int     # 价格从VA边界回归中间50%的次数
    volume_balance: float          # 前半volume / 后半volume (1.0=完美)
    vwap_drift: float              # |首尾vwap差| / range_width (0=无趋势)
    max_single_bar_pct: float      # 最大单根volume / 总volume
    trade_count_avg: float         # 平均每分钟trade_count
    total_volume: int              # 窗口内总成交量
    score: int                     # 综合分 0-100
    rotation_count: int = 0         # 新增: 价格穿越POC的完整旋转次数
    edge_touch_high: int = 0        # 新增: 触及VA上沿的次数
    edge_touch_low: int = 0         # 新增: 触及VA下沿的次数


@dataclass
class ValidationResult:
    """前向验证结果"""
    validation_start: datetime      # 验证窗口起始
    validation_end: datetime        # 验证窗口结束
    hold_rate: float                # VWAP在VA内的K线占比
    active_rate: float              # 有成交K线占比
    max_excursion: float            # VWAP超出VA的最大距离
    broke_at_minute: Optional[int]  # 首次突破的分钟(None=未突破)
    entry_hits: int                 # 触及VA下沿的次数(买入机会)
    exit_hits: int                  # 触及VA上沿的次数(卖出机会)
    round_trips: int                # 状态机完成的完整来回数
    theoretical_pnl: float          # round_trips * range_width
    validated: bool                 # 综合判定是否通过


@dataclass
class RangeEvent:
    """一个区间检测结果"""
    horizon_minutes: int          # 检测窗口: 15/30/45/60
    value_area_low: float         # VA下沿
    value_area_high: float        # VA上沿
    range_width: float            # VA宽度
    volume_in_va_pct: float       # VA内成交量占总成交量的比例
    active_bars_in_window: int    # 窗口内有成交的K线数
    total_volume_in_window: int   # 窗口内总成交量
    range_duration: int           # VWAP连续落在VA内的最长分钟数
    quality: Optional['QualityScore'] = None       # Phase 4
    validation: Optional['ValidationResult'] = None  # Phase 3


@dataclass
class DormantState:
    """某一时刻的沉睡状态快照"""
    timestamp: datetime
    lookback_minutes: int
    active_minutes: int       # lookback内有成交的分钟数
    active_ratio: float       # active_minutes / lookback_minutes
    total_volume: int         # lookback内总成交量
    quiet_minutes: int        # 从当前向前连续volume=0的分钟数


@dataclass
class AwakenEvent:
    """一个觉醒事件"""
    symbol: str
    first_activity_time: datetime       # 沉睡后第一根volume>0
    confirmed_activity_time: datetime   # 连续3根有成交的起点
    quiet_minutes: int                  # 觉醒前连续无成交分钟数
    previous_30min_volume: int          # 前30分钟总量
    current_5min_volume: int            # confirmed起5分钟总量
    activation_ratio: Optional[float]   # current_5min / (prev_30min/6), None if prev=0
    active_sequence_length: int         # 从confirmed起连续有成交的分钟数
    first_active_volume: int            # first_activity那分钟的volume
    active_ratio_before: float          # 前30分钟有成交占比
    ranges: List['RangeEvent'] = field(default_factory=list)  # Phase 2 新增
