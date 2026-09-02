# -*- coding: utf-8 -*-
"""
基准算法回测: mean(现状) vs median(方案A), 同步对比窗口参数 lookback/min_baseline

用法:
    python backtest_baseline.py CEMZY.TR_2026-08-25_bars.csv [range_mult]

逻辑复刻 kline_pin_alert_tr._detect_one 的完整过滤链, 仅切换基准计算方式与窗口参数:
    orig: lookback=180  min_baseline=1  avg_range = mean(prev_ranges)
    new : lookback=300  min_baseline=3  avg_range = median(prev_ranges)
其余条件保持一致: range_mult>=2.0, body_ratio<0.55, shadow_ratio>=0.45。
"""
import sys
import csv
from datetime import datetime, timedelta, timezone

BAR_SECS = 60
RANGE_MULT = 2.0
BODY_RATIO = 0.55
SHADOW_RATIO = 0.45
SH = timezone(timedelta(hours=8))  # 展示用: 上海时区

STRATEGIES = {
    'orig(mean,lb=180,mb=1)': dict(lookback=180, min_baseline=1, use_median=False),
    'new(median,lb=300,mb=3)': dict(lookback=300, min_baseline=3, use_median=True),
}

KEY_TIMES = ['15:15', '15:16', '15:28', '15:29']


def load_bars(csv_path):
    bars = []
    with open(csv_path, 'r', encoding='utf-8-sig') as f:
        for row in csv.DictReader(f):
            ts = int(row['time']) / 1000.0
            bars.append({
                'ts': ts,
                'open': float(row['open']),
                'high': float(row['high']),
                'low': float(row['low']),
                'close': float(row['close']),
                'volume': int(float(row['volume'])),
            })
    return bars


def detect_one(bars, st, range_mult_thr):
    if len(bars) < 2:
        return None
    cur = bars[-1]
    o, h, l, c = cur['open'], cur['high'], cur['low'], cur['close']
    rng = h - l
    if rng <= 0:
        return None

    prev_ranges = [b['high'] - b['low'] for b in bars[:-1]
                   if (b['high'] - b['low']) > 0]
    if len(prev_ranges) < st['min_baseline']:
        return None

    if st['use_median']:
        ps = sorted(prev_ranges)
        n = len(ps)
        avg_range = ps[n // 2] if n % 2 else (ps[n // 2 - 1] + ps[n // 2]) / 2.0
    else:
        avg_range = sum(prev_ranges) / len(prev_ranges)
    if avg_range <= 0:
        return None

    range_mult = rng / avg_range
    if range_mult < range_mult_thr:
        return None

    body = abs(c - o)
    upper = h - max(o, c)
    lower = min(o, c) - l
    upper_ratio = upper / rng
    lower_ratio = lower / rng
    body_ratio = body / rng

    if body_ratio >= BODY_RATIO:
        return None
    if lower_ratio >= SHADOW_RATIO:
        pin = 'hammer'
    elif upper_ratio >= SHADOW_RATIO:
        pin = 'shooting_star'
    else:
        return None

    prev_close = bars[-2]['close']
    long_shadow = lower if pin == 'hammer' else upper
    shadow_pct = round(long_shadow / prev_close * 100, 4) if prev_close > 0 else None
    return {'pin_type': pin, 'range_mult': range_mult, 'body_ratio': body_ratio,
            'upper_ratio': upper_ratio, 'lower_ratio': lower_ratio,
            'prev_close': prev_close, 'shadow_pct': shadow_pct}


def sh_time(ts):
    return datetime.fromtimestamp(ts, SH).strftime('%H:%M')


def main():
    if len(sys.argv) < 2:
        print(__doc__)
        sys.exit(1)
    range_mult = float(sys.argv[2]) if len(sys.argv) > 2 else RANGE_MULT
    print('range_mult = %.1f' % range_mult)
    bars = load_bars(sys.argv[1])
    print('加载K线: %d 根  (%s ~ %s, 上海时区)' % (
        len(bars), sh_time(bars[0]['ts']), sh_time(bars[-1]['ts'])))

    hits = {name: {} for name in STRATEGIES}
    for name, st in STRATEGIES.items():
        window = st['lookback'] + BAR_SECS
        for i, cur in enumerate(bars):
            win = [b for b in bars[:i + 1] if b['ts'] >= cur['ts'] - window]
            hit = detect_one(win, st, range_mult)
            if hit:
                hits[name][cur['ts']] = hit

    o_name, n_name = list(STRATEGIES)
    o_hits, n_hits = hits[o_name], hits[n_name]

    # ── 汇总 ──
    print('\n=== 命中汇总 ===')
    print('%-24s 命中 %d 根' % (o_name, len(o_hits)))
    print('%-24s 命中 %d 根' % (n_name, len(n_hits)))
    only_new = sorted(set(n_hits) - set(o_hits))
    lost = sorted(set(o_hits) - set(n_hits))
    print('新增命中: %d 根  丢失命中: %d 根' % (len(only_new), len(lost)))

    # ── 关键时刻核对 ──
    print('\n=== 关键时刻核对 (上海时区) ===')
    print('%-6s %-18s %-18s' % ('时间', o_name, n_name))
    key_ts = {b['ts'] for b in bars if sh_time(b['ts']) in KEY_TIMES}
    for ts in sorted(key_ts):
        o = o_hits.get(ts)
        n = n_hits.get(ts)
        print('%-6s %-18s %-18s' % (
            sh_time(ts),
            ('%s(%.1fx)' % (o['pin_type'], o['range_mult'])) if o else '-',
            ('%s(%.1fx)' % (n['pin_type'], n['range_mult'])) if n else '-'))

    # ── 新增命中明细 ──
    print('\n=== 新增命中明细 (仅新方案) ===')
    if only_new:
        for ts in only_new:
            h = n_hits[ts]
            print('%-6s %s  mult=%.1fx' % (sh_time(ts), h['pin_type'], h['range_mult']))
    else:
        print('(无)')

    # ── 丢失命中明细 ──
    print('\n=== 丢失命中明细 (原方案有、新方案无) ===')
    if lost:
        for ts in lost:
            h = o_hits[ts]
            print('%-6s %s  mult=%.1fx' % (sh_time(ts), h['pin_type'], h['range_mult']))
    else:
        print('(无)')

    # ── 全天完整对比 ──
    print('\n=== 全天命中对比 ===')
    print('%-6s %-14s %-14s' % ('时间', o_name.split('(')[0], n_name.split('(')[0]))
    for ts in sorted(set(o_hits) | set(n_hits)):
        o = o_hits.get(ts)
        n = n_hits.get(ts)
        print('%-6s %-14s %-14s' % (
            sh_time(ts), o['pin_type'] if o else '-', n['pin_type'] if n else '-'))


if __name__ == '__main__':
    main()
