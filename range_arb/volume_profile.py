"""Volume Profile 计算"""
import numpy as np
import pandas as pd
from typing import Optional


def calculate_volume_profile(
    bars: pd.DataFrame,
    n_bins: int = 20,
    va_pct: float = 0.70,
) -> Optional[dict]:
    """计算 Volume Profile 并提取 Value Area。
    
    MVP实现: 用每根K线的vwap作为代表价格，volume作为权重构建直方图。
    Value Area: 包含 va_pct (默认70%) 总成交量的最窄连续bin集合。
    
    Args:
        bars: K线数据(只传入有成交的bars)
        n_bins: 价格分桶数
        va_pct: Value Area 包含的成交量比例
    
    Returns:
        dict with keys: va_low, va_high, vol_in_va_pct, poc_price, profile
        None if insufficient data
    """
    # 过滤有成交的K线
    real_bars = bars[bars['volume'] > 0].copy()
    
    if len(real_bars) < 3:
        return None
    
    # 确定代表价格: 优先用vwap，缺失则用 (high+low)/2
    if 'vwap' in real_bars.columns and real_bars['vwap'].notna().any():
        prices = real_bars['vwap'].fillna((real_bars['high'] + real_bars['low']) / 2).values
    else:
        prices = ((real_bars['high'] + real_bars['low']) / 2).values
    
    volumes = real_bars['volume'].values.astype(float)
    
    # 构建加权直方图
    price_min = prices.min()
    price_max = prices.max()
    
    if price_max - price_min < 0.01:
        # 价格几乎不动，无法构建有意义的profile
        return None
    
    # 稍微扩展边界避免边缘问题
    margin = (price_max - price_min) * 0.05
    bin_edges = np.linspace(price_min - margin, price_max + margin, n_bins + 1)
    
    # 每根bar的volume分配到对应bin
    hist = np.zeros(n_bins)
    for price, vol in zip(prices, volumes):
        bin_idx = np.searchsorted(bin_edges[1:], price)  # 找到price所在bin
        bin_idx = min(bin_idx, n_bins - 1)
        hist[bin_idx] += vol
    
    total_vol = hist.sum()
    if total_vol == 0:
        return None
    
    # POC (Point of Control): 成交量最大的bin
    poc_idx = np.argmax(hist)
    poc_price = (bin_edges[poc_idx] + bin_edges[poc_idx + 1]) / 2
    
    # Value Area: 从POC向两侧扩展，直到累计 >= va_pct * total_vol
    target_vol = total_vol * va_pct
    va_indices = [poc_idx]
    accumulated = hist[poc_idx]
    
    left = poc_idx - 1
    right = poc_idx + 1
    
    while accumulated < target_vol and (left >= 0 or right < n_bins):
        # 比较左右两侧，选择volume更大的一侧扩展
        left_vol = hist[left] if left >= 0 else -1
        right_vol = hist[right] if right < n_bins else -1
        
        if left_vol >= right_vol:
            accumulated += left_vol
            va_indices.append(left)
            left -= 1
        else:
            accumulated += right_vol
            va_indices.append(right)
            right += 1
    
    # VA边界
    va_low_idx = min(va_indices)
    va_high_idx = max(va_indices)
    va_low = bin_edges[va_low_idx]
    va_high = bin_edges[va_high_idx + 1]
    
    va_width = va_high - va_low
    # 用区间中点价格计算相对宽度阈值: 0.15%
    mid_price = (va_high + va_low) / 2
    min_width = mid_price * 0.0015  # 0.15%
    if va_width < min_width:
        return None
    
    vol_in_va = sum(hist[i] for i in va_indices)
    vol_in_va_pct = vol_in_va / total_vol
    
    return {
        'va_low': round(va_low, 2),
        'va_high': round(va_high, 2),
        'vol_in_va_pct': round(vol_in_va_pct, 4),
        'poc_price': round(poc_price, 2),
        'total_volume': int(total_vol),
        'bin_edges': bin_edges,
        'histogram': hist,
    }