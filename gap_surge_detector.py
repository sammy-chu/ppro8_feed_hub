""" 
gap_surge_detector.py — 跳空大涨检测回测框架 
基于 TOS 逐笔成交数据，模拟实时流，测试各策略的精确预警时间。 

4种检测策略（独立运行，比较最早预警时间）: 
  S1: PriceMomentum  — N秒内价格移动超过阈值 
  S2: VolumeSurge    — 滚动N秒成交量 >> 历史均量 
  S3: BuySweep       — 买方扫单：短时间内连续上涨 + 买量远大于卖量 
  S4: VwapBreakout   — 价格突破日内VWAP且伴随放量 

用法: 
  python gap_surge_detector.py --tos TOS-LRCX-BL-2026-07-15.csv --kline minute_bars_LRCX.BL_2026-07-15.csv 
  python gap_surge_detector.py --tos TOS-LRCX-BL-2026-07-15.csv --kline minute_bars_LRCX.BL_2026-07-15.csv --event-time 13:00:00 
""" 

import os 
import argparse 
import datetime 
from collections import deque 
from typing import Optional 

import pandas as pd 

# ══════════════════════════════════════════════════════════════ 
# 1. 参数 
# ══════════════════════════════════════════════════════════════ 

parser = argparse.ArgumentParser(description='跳空大涨检测回测框架') 
parser.add_argument('--tos',    type=str, required=True, help='TOS逐笔CSV文件路径') 
parser.add_argument('--kline',  type=str, default=None,  help='分钟K线CSV（可选）') 
parser.add_argument('--event-time', type=str, default=None, help='已知事件时间 HH:MM:SS') 
parser.add_argument('--warmup-mins', type=int, default=30, help='预热分钟数，预热期不触发（默认30）') 

# S1: 价格动量 
parser.add_argument('--s1-window',    type=int,   default=10,  help='S1 时间窗口(秒)') 
parser.add_argument('--s1-min-move',  type=float, default=0.8, help='S1 最小价格移动$') 
parser.add_argument('--s1-min-trades',type=int,   default=5,   help='S1 窗口内最少成交笔数') 

# S2: 成交量爆发 
parser.add_argument('--s2-window',        type=int,   default=30, help='S2 统计窗口(秒)') 
parser.add_argument('--s2-multiplier',    type=float, default=8,  help='S2 成交量倍数阈值') 
parser.add_argument('--s2-baseline-mins', type=int,   default=20, help='S2 基准均量计算分钟数') 

# S3: 买方扫单 
parser.add_argument('--s3-window',    type=int,   default=15,  help='S3 时间窗口(秒)') 
parser.add_argument('--s3-min-move',  type=float, default=0.5, help='S3 最小价格移动$') 
parser.add_argument('--s3-buy-ratio', type=float, default=2.5, help='S3 买量/卖量最小倍数') 
parser.add_argument('--s3-min-trades',type=int,   default=8,   help='S3 最少成交笔数') 

# S4: VWAP突破 
parser.add_argument('--s4-vwap-dev',       type=float, default=0.3, help='S4 VWAP偏离%%') 
parser.add_argument('--s4-vol-multiplier', type=float, default=5.0, help='S4 成交量倍数') 
parser.add_argument('--s4-window',         type=int,   default=60,  help='S4 统计窗口(秒)') 

# S5: 双重过滤（低流动性品种专用）
# 条件A：滚动量 >= max(基准均量 × multiplier, min_abs_vol)
# 条件B：当前价 >= 过去 lookback 分钟最高价 + margin
parser.add_argument('--s5-lookback',      type=int,   default=60,   help='S5 价格高点回望分钟数（默认60）')
parser.add_argument('--s5-margin',        type=float, default=0.5,  help='S5 突破历史高点所需最小幅度$（默认0.5）')
parser.add_argument('--s5-vol-window',    type=int,   default=30,   help='S5 成交量统计窗口秒（默认30）')
parser.add_argument('--s5-multiplier',    type=float, default=10.0, help='S5 成交量相对基准倍数（默认10x）')
parser.add_argument('--s5-min-abs-vol',   type=int,   default=500,  help='S5 窗口内最小绝对成交量（默认500手）')
parser.add_argument('--s5-baseline-mins', type=int,   default=20,   help='S5 基准均量计算分钟数（默认20）')

# 调试
parser.add_argument('--debug-direction',   action='store_true',     help='打印前30行的tick方向分布') 

args = parser.parse_args() 


# ══════════════════════════════════════════════════════════════ 
# 2. 数据加载 
# ══════════════════════════════════════════════════════════════ 

def load_tos(path: str) -> pd.DataFrame: 
    print(f"  加载TOS: {path}") 
    df = pd.read_csv(path) 
    df.columns = [c.strip().lower() for c in df.columns] 

    # 解析时间戳
    # local_time 格式有时损坏（毫秒显示为 -1f），优先用 trade_time（HH:MM:SS.mmm）
    # trade_time 只有时间无日期，用今天日期补全
    ts_ok = pd.Series([pd.NaT] * len(df))
    if 'local_time' in df.columns:
        ts_try = pd.to_datetime(df['local_time'], dayfirst=True, errors='coerce')
        if ts_try.notna().mean() >= 0.9:   # 90%以上解析成功才用
            ts_ok = ts_try
    if ts_ok.isna().mean() > 0.5:          # fallback: trade_time + 今日日期
        ts_ok = _parse_time_only(df['trade_time'])
    df['ts'] = ts_ok

    df['price'] = pd.to_numeric(df['price'], errors='coerce')
    df['size']  = pd.to_numeric(df['size'],  errors='coerce').fillna(0).astype(int)

    # tick 列才是真实的 U/D 方向，side 列通常为空
    if 'tick' in df.columns:
        df['side'] = df['tick'].fillna('').str.strip().str.upper()
    elif 'side' in df.columns:
        df['side'] = df['side'].fillna('').str.strip().str.upper()
    else:
        df['side'] = ''

    # 方向分布摘要
    dir_counts = df['side'].value_counts(dropna=False)
    u_cnt = dir_counts.get('U', 0)
    d_cnt = dir_counts.get('D', 0)
    empty_cnt = dir_counts.get('', 0)
    print(f"    方向分布: U={u_cnt} D={d_cnt} 空={empty_cnt}") 

    df = df.dropna(subset=['ts', 'price']).sort_values('ts').reset_index(drop=True) 
    print(f"    {len(df)} 笔  {df['ts'].min().strftime('%H:%M:%S')} ~ {df['ts'].max().strftime('%H:%M:%S')}") 
    return df 


def _parse_time_only(series: pd.Series) -> pd.Series: 
    """把 HH:MM:SS.mmm 格式的时间列补上今天的日期。""" 
    today = datetime.date.today().strftime('%Y-%m-%d') 
    return pd.to_datetime(today + ' ' + series.astype(str).str.strip(), errors='coerce') 


def load_kline(path: str) -> Optional[pd.DataFrame]: 
    if not path or not os.path.exists(path): 
        return None 
    print(f"  加载K线: {path}") 
    df = pd.read_csv(path) 
    df.columns = [c.strip().lower() for c in df.columns] 
    df['bar_time'] = pd.to_datetime(df['bar_time'], dayfirst=True, errors='coerce') 
    for col in ['open', 'close', 'volume', 'vwap']: 
        if col in df.columns: 
            df[col] = pd.to_numeric(df[col], errors='coerce') 
    df['volume'] = df['volume'].fillna(0) 
    df = df.dropna(subset=['bar_time']).sort_values('bar_time').reset_index(drop=True) 
    print(f"    {len(df)} 根K线") 
    return df 


# ══════════════════════════════════════════════════════════════ 
# 3. 策略 
# ══════════════════════════════════════════════════════════════ 

class AlertState: 
    def __init__(self, name: str): 
        self.name = name 
        self.alerted = False 
        self.alert_time: Optional[datetime.datetime] = None 
        self.alert_price: float = 0.0 
        self.alert_detail: str = '' 

    def trigger(self, ts, price, detail): 
        if not self.alerted: 
            self.alerted = True 
            self.alert_time = ts 
            self.alert_price = price 
            self.alert_detail = detail 
            print(f"  ⚡ [{self.name:18s}] " 
                  f"{ts.strftime('%H:%M:%S.%f')[:-3]}  " 
                  f"价格={price:.2f}  {detail}") 


class S1_PriceMomentum: 
    """N秒内价格上涨 >= min_move，且当前价在窗口顶部。""" 
    def __init__(self): 
        self.buf: deque = deque() 
        self.state = AlertState('S1-价格动量') 

    def feed(self, ts, price, size, side, active): 
        self.buf.append((ts, price, size)) 
        cutoff = ts - datetime.timedelta(seconds=args.s1_window) 
        while self.buf and self.buf[0][0] < cutoff: 
            self.buf.popleft() 

        if not active or self.state.alerted or len(self.buf) < args.s1_min_trades: 
            return 

        prices = [x[1] for x in self.buf] 
        hi, lo = max(prices), min(prices) 
        move = hi - lo 

        if move >= args.s1_min_move and (price - lo) >= 0.7 * move: 
            self.state.trigger(ts, price, 
                f"窗口{args.s1_window}s涨幅={move:.2f} 笔数={len(self.buf)}") 


class S2_VolumeSurge: 
    """滚动窗口成交量超过历史均速的N倍。""" 
    def __init__(self): 
        self.win_buf: deque = deque() 
        self.base_buf: deque = deque() 
        self.state = AlertState('S2-成交量爆发') 

    def feed(self, ts, price, size, side, active): 
        self.win_buf.append((ts, size)) 
        self.base_buf.append((ts, size)) 

        # 清理窗口 
        cutoff_win  = ts - datetime.timedelta(seconds=args.s2_window) 
        cutoff_base = ts - datetime.timedelta(minutes=args.s2_baseline_mins) 
        while self.win_buf  and self.win_buf[0][0]  < cutoff_win:  self.win_buf.popleft() 
        while self.base_buf and self.base_buf[0][0] < cutoff_base: self.base_buf.popleft() 

        if not active or self.state.alerted: 
            return 

        # 基准均速（每秒成交量） 
        if len(self.base_buf) < 2: 
            return 
        base_total = sum(x[1] for x in self.base_buf) 
        base_dur = (self.base_buf[-1][0] - self.base_buf[0][0]).total_seconds() 
        if base_dur <= 0: 
            return 
        base_per_sec = base_total / base_dur 

        win_vol = sum(x[1] for x in self.win_buf) 
        expected = base_per_sec * args.s2_window 
        if expected <= 0: 
            return 

        ratio = win_vol / expected 
        if ratio >= args.s2_multiplier: 
            self.state.trigger(ts, price, 
                f"窗口{args.s2_window}s量={win_vol} 基准={expected:.1f} {ratio:.1f}x") 


class S3_BuySweep: 
    """买方扫单：价格上涨 + 买量远大于卖量 + 价格单调上涨。""" 
    def __init__(self): 
        self.buf: deque = deque() 
        self.state = AlertState('S3-买方扫单') 

    def feed(self, ts, price, size, side, active): 
        self.buf.append((ts, price, size, side)) 
        cutoff = ts - datetime.timedelta(seconds=args.s3_window) 
        while self.buf and self.buf[0][0] < cutoff: 
            self.buf.popleft() 

        if not active or self.state.alerted or len(self.buf) < args.s3_min_trades: 
            return 

        prices = [x[1] for x in self.buf] 
        sizes  = [x[2] for x in self.buf] 
        sides  = [x[3] for x in self.buf] 

        price_move = prices[-1] - prices[0] 
        if price_move < args.s3_min_move: 
            return 

        buy_vol  = sum(s for s, d in zip(sizes, sides) if d == 'U') 
        sell_vol = sum(s for s, d in zip(sizes, sides) if d == 'D') 
        ratio = buy_vol / sell_vol if sell_vol > 0 else 99.0 

        if ratio < args.s3_buy_ratio: 
            return 

        # 价格单调性：至少60%的tick不低于前一tick 
        monotone = sum(1 for i in range(1, len(prices)) if prices[i] >= prices[i-1]) 
        mono_pct = monotone / (len(prices) - 1) if len(prices) > 1 else 0 

        if mono_pct >= 0.60: 
            self.state.trigger(ts, price, 
                f"窗口{args.s3_window}s涨幅={price_move:.2f} " 
                f"买/卖={buy_vol}/{sell_vol}({ratio:.1f}x) " 
                f"单调={mono_pct:.0%} 笔={len(self.buf)}") 


class S4_VwapBreakout: 
    """价格偏离累计VWAP >= dev% 且窗口成交量爆发。""" 
    def __init__(self): 
        self.cum_pv  = 0.0  # price * volume 累计 
        self.cum_vol = 0 
        self.win_buf: deque  = deque() 
        self.base_buf: deque = deque() 
        self.state = AlertState('S4-VWAP突破') 

    def feed(self, ts, price, size, side, active): 
        self.cum_pv  += price * size 
        self.cum_vol += size 
        self.win_buf.append((ts, size)) 
        self.base_buf.append((ts, size)) 

        cutoff_win  = ts - datetime.timedelta(seconds=args.s4_window) 
        cutoff_base = ts - datetime.timedelta(minutes=20) 
        while self.win_buf  and self.win_buf[0][0]  < cutoff_win:  self.win_buf.popleft() 
        while self.base_buf and self.base_buf[0][0] < cutoff_base: self.base_buf.popleft() 

        if not active or self.state.alerted or self.cum_vol == 0: 
            return 

        day_vwap = self.cum_pv / self.cum_vol 
        dev_pct  = (price - day_vwap) / day_vwap * 100 

        if len(self.base_buf) < 2: 
            return 
        base_total = sum(x[1] for x in self.base_buf) 
        base_dur = (self.base_buf[-1][0] - self.base_buf[0][0]).total_seconds() 
        if base_dur <= 0: 
            return 
        base_per_sec = base_total / base_dur 
        win_vol = sum(x[1] for x in self.win_buf) 
        expected = base_per_sec * args.s4_window 
        if expected <= 0: 
            return 

        vol_ratio = win_vol / expected 
        if dev_pct >= args.s4_vwap_dev and vol_ratio >= args.s4_vol_multiplier: 
            self.state.trigger(ts, price, 
                f"VWAP={day_vwap:.2f} 偏离={dev_pct:.2f}% " 
                f"窗口量={win_vol} {vol_ratio:.1f}x") 


class S5_DualFilter:
    """双重过滤策略（低流动性品种专用）。
    必须同时满足：
      条件A — 滚动 vol_window 秒内成交量 >= max(基准均量×multiplier, min_abs_vol)
      条件B — 当前价 >= 过去 lookback 分钟最高价 + margin
    两条件缺一不可，彻底消除低流动性误报。
    """
    def __init__(self):
        self.win_buf:  deque = deque()   # (ts, size) 量窗口
        self.base_buf: deque = deque()   # (ts, size) 基准窗口
        self.high_buf: deque = deque()   # (ts, price) 历史高点窗口
        self.state = AlertState('S5-双重过滤')

    def feed(self, ts, price, size, side, active):
        # 记录 prior_high（当前 tick 入 buf 之前的最高价）
        cutoff_high = ts - datetime.timedelta(minutes=args.s5_lookback)
        while self.high_buf and self.high_buf[0][0] < cutoff_high:
            self.high_buf.popleft()
        prior_high = max((x[1] for x in self.high_buf), default=0.0)
        self.high_buf.append((ts, price))

        self.win_buf.append((ts, size))
        self.base_buf.append((ts, size))
        cutoff_win  = ts - datetime.timedelta(seconds=args.s5_vol_window)
        cutoff_base = ts - datetime.timedelta(minutes=args.s5_baseline_mins)
        while self.win_buf  and self.win_buf[0][0]  < cutoff_win:  self.win_buf.popleft()
        while self.base_buf and self.base_buf[0][0] < cutoff_base: self.base_buf.popleft()

        if not active or self.state.alerted:
            return

        # 条件B：价格突破历史高点 + margin
        if prior_high <= 0 or price < prior_high + args.s5_margin:
            return

        # 条件A-1：绝对量下限
        win_vol = sum(x[1] for x in self.win_buf)
        if win_vol < args.s5_min_abs_vol:
            return

        # 条件A-2：相对基准倍数
        if len(self.base_buf) >= 2:
            base_dur = (self.base_buf[-1][0] - self.base_buf[0][0]).total_seconds()
            if base_dur > 0:
                base_per_sec = sum(x[1] for x in self.base_buf) / base_dur
                expected = base_per_sec * args.s5_vol_window
                if expected > 0 and (win_vol / expected) < args.s5_multiplier:
                    return

        self.state.trigger(ts, price,
            f"突破={prior_high:.2f}+{args.s5_margin}={prior_high+args.s5_margin:.2f} "
            f"窗口{args.s5_vol_window}s量={win_vol}(≥{args.s5_min_abs_vol}) "
            f"≥{args.s5_multiplier}x") 


# ══════════════════════════════════════════════════════════════ 
# 4. 回测引擎 
# ══════════════════════════════════════════════════════════════ 

def run_backtest(tos_df: pd.DataFrame) -> dict: 
    strategies = [ 
        S1_PriceMomentum(), 
        S2_VolumeSurge(), 
        S3_BuySweep(), 
        S4_VwapBreakout(), 
        S5_DualFilter(), 
    ] 

    first_ts  = tos_df['ts'].iloc[0] 
    warmup_end = first_ts + datetime.timedelta(minutes=args.warmup_mins) 
    print(f"\n  预热期: {first_ts.strftime('%H:%M:%S')} ~ " 
          f"{warmup_end.strftime('%H:%M:%S')} ({args.warmup_mins}min)") 

    total     = len(tos_df) 
    milestone = max(1, total // 10) 

    print(f"  开始回测，共 {total} 笔逐笔...\n") 

    for idx, row in enumerate(tos_df.itertuples(index=False)): 
        ts    = row.ts 
        price = row.price 
        size  = row.size 
        side  = row.side 
        active = ts >= warmup_end   # 预热期外才允许触发 

        for strat in strategies: 
            strat.feed(ts, price, size, side, active) 

        if (idx + 1) % milestone == 0: 
            n_alerted = sum(1 for s in strategies if s.state.alerted) 
            print(f"  [{(idx+1)/total*100:5.1f}%] {ts.strftime('%H:%M:%S')}  " 
                  f"price={price:.2f}  已预警={n_alerted}/{len(strategies)}") 

    return {s.state.name: s.state for s in strategies} 


# ══════════════════════════════════════════════════════════════ 
# 5. 报告 
# ══════════════════════════════════════════════════════════════ 

def print_report(states: dict, tos_df: pd.DataFrame): 
    SEP = '=' * 72 
    print(f"\n{SEP}") 
    print("  跳空大涨检测回测报告") 
    print(SEP) 

    # 全天高点 
    max_price    = tos_df['price'].max() 
    max_price_ts = tos_df.loc[tos_df['price'].idxmax(), 'ts'] 
    print(f"\n  全天最高价: {max_price:.2f} @ {max_price_ts.strftime('%H:%M:%S.%f')[:-3]}") 

    # 事件时间 
    event_ts = None 
    if args.event_time: 
        base_date = tos_df['ts'].iloc[0].strftime('%Y-%m-%d') 
        event_ts = pd.to_datetime(f"{base_date} {args.event_time}") 
        # 找事件时刻前后价格 
        near = tos_df[abs((tos_df['ts'] - event_ts).dt.total_seconds()) <= 5] 
        event_price = near['price'].iloc[0] if not near.empty else None 
        print(f"  事件时间:   {event_ts.strftime('%H:%M:%S')}  " 
              f"价格≈{event_price:.2f}" if event_price else "") 

    # 策略结果表 
    print(f"\n  {'策略':<20} {'预警时间':^18} {'价格':^8} " 
          f"{'领先事件':^12} {'距高点':^12}  详情") 
    print(f"  {'-'*20} {'-'*18} {'-'*8} {'-'*12} {'-'*12}  {'-'*35}") 

    earliest_state = None 
    for name, state in sorted(states.items()): 
        if not state.alerted: 
            print(f"  {name:<20} {'── 未触发 ──':^18}") 
            continue 

        lead_str = '' 
        if event_ts is not None: 
            lead_secs = (event_ts - state.alert_time).total_seconds() 
            lead_str = (f"+{lead_secs:.1f}s" if lead_secs > 0 else f"-{abs(lead_secs):.1f}s") 

        dist      = max_price - state.alert_price 
        dist_pct  = dist / state.alert_price * 100 
        dist_str  = f"+{dist:.2f}({dist_pct:.1f}%)" 

        print(f"  {name:<20} " 
              f"{state.alert_time.strftime('%H:%M:%S.%f')[:-3]:^18} " 
              f"{state.alert_price:^8.2f} " 
              f"{lead_str:^12} " 
              f"{dist_str:^14}  " 
              f"{state.alert_detail[:50]}") 

        if earliest_state is None or state.alert_time < earliest_state.alert_time: 
            earliest_state = state 

    # 最早策略 
    if earliest_state: 
        print(f"\n  ✅ 最早预警: [{earliest_state.name}]  " 
              f"{earliest_state.alert_time.strftime('%H:%M:%S.%f')[:-3]}  " 
              f"@ {earliest_state.alert_price:.2f}") 
        if event_ts: 
            lead = (event_ts - earliest_state.alert_time).total_seconds() 
            sign = "提前" if lead > 0 else "滞后" 
            print(f"     比事件时间{sign} {abs(lead):.1f} 秒") 

    # 事件前后价格桶（每10秒） 
    if event_ts is not None: 
        print(f"\n  ── 事件前后逐10秒价格桶 " 
              f"({(event_ts - datetime.timedelta(seconds=30)).strftime('%H:%M:%S')} " 
              f"~ {(event_ts + datetime.timedelta(seconds=90)).strftime('%H:%M:%S')}) ──") 

        window = tos_df[ 
            (tos_df['ts'] >= event_ts - datetime.timedelta(seconds=30)) & 
            (tos_df['ts'] <= event_ts + datetime.timedelta(seconds=90)) 
        ].copy() 

        if not window.empty: 
            window['bucket'] = window['ts'].dt.floor('10s') 
            buy_vol = window[window['side'] == 'U'].groupby('bucket')['size'].sum() 
            sel_vol = window[window['side'] == 'D'].groupby('bucket')['size'].sum() 
            grp = window.groupby('bucket').agg( 
                笔数 =('price', 'count'), 
                最低 =('price', 'min'), 
                最高 =('price', 'max'), 
                收盘 =('price', 'last'), 
                总量 =('size',  'sum'), 
            ) 
            grp['买量'] = buy_vol 
            grp['卖量'] = sel_vol 
            grp = grp.fillna(0) 

            print(f"  {'时刻':^12} {'笔':^5} {'最低':^8} {'最高':^8} {'收盘':^8} " 
                  f"{'总量':^6} {'买量':^6} {'卖量':^6}") 
            for bucket, r in grp.iterrows(): 
                # 标注预警时刻 
                markers = [] 
                for name, state in states.items(): 
                    if state.alerted: 
                        diff = abs((state.alert_time - bucket).total_seconds()) 
                        if diff < 10: 
                            markers.append(f"⚡{state.name[:2]}") 
                if abs((bucket - event_ts).total_seconds()) < 10: 
                    markers.append('←事件') 
                mark = ' '.join(markers) 

                print(f"  {bucket.strftime('%H:%M:%S'):^12} " 
                      f"{int(r['笔数']):^5} " 
                      f"{r['最低']:^8.2f} " 
                      f"{r['最高']:^8.2f} " 
                      f"{r['收盘']:^8.2f} " 
                      f"{int(r['总量']):^6} " 
                      f"{int(r['买量']):^6} " 
                      f"{int(r['卖量']):^6}  {mark}") 

    # 参数汇总 
    print(f"\n  ── 策略参数 ──") 
    print(f"  S1 价格动量:  窗口={args.s1_window}s  最小移动=${args.s1_min_move}  最少笔={args.s1_min_trades}") 
    print(f"  S2 成交量爆发: 窗口={args.s2_window}s  倍数={args.s2_multiplier}x  基准={args.s2_baseline_mins}min") 
    print(f"  S3 买方扫单:  窗口={args.s3_window}s  最小移动=${args.s3_min_move}  买/卖≥{args.s3_buy_ratio}x  笔={args.s3_min_trades}") 
    print(f"  S4 VWAP突破:  偏离≥{args.s4_vwap_dev}%  成交量≥{args.s4_vol_multiplier}x  窗口={args.s4_window}s") 
    print(f"  S5 双重过滤:  突破高点+${args.s5_margin}(回望{args.s5_lookback}min)  " 
          f"量窗口={args.s5_vol_window}s  ≥{args.s5_multiplier}x且≥{args.s5_min_abs_vol}手  基准={args.s5_baseline_mins}min") 
    print(f"  预热: {args.warmup_mins}min\n") 
    print(SEP) 


# ══════════════════════════════════════════════════════════════ 
# 6. 主流程 
# ══════════════════════════════════════════════════════════════ 

def main(): 
    print('=' * 72) 
    print('  跳空大涨检测回测框架') 
    print(f'  TOS  : {args.tos}') 
    print(f'  K线  : {args.kline or "未指定"}') 
    if args.event_time: 
        print(f'  事件 : {args.event_time}') 
    print('=' * 72 + '\n') 

    tos_df   = load_tos(args.tos) 
    kline_df = load_kline(args.kline)   # 目前保留给扩展用，S4已用实时VWAP 

    if tos_df.empty: 
        print('TOS数据为空，退出') 
        return 

    states = run_backtest(tos_df) 
    print_report(states, tos_df) 


if __name__ == '__main__': 
    try: 
        main() 
    except KeyboardInterrupt: 
        print('\n中断') 
    except Exception: 
        import traceback 
        traceback.print_exc() 
