"""Heuristic VWAP regimes from five-second TOS observations, persisted in checkpoint."""
import json
import math

FIELDS = ('price_z', 'slope_s', 'above_pct', 'below_pct', 'within_1sigma_pct',
          'crossings_5m', 'regime_samples', 'regime_span_secs', 'market_state',
          'state_duration_secs', 'candidate_state', 'candidate_since',
          'regime_ts', 'regime_reason', 'crossings_window', 'regime_window_secs',
          'regime_min_samples', 'regime_max_gap_secs', 'regime_stale_secs')


def reset(state):
    for key in (*FIELDS, 'regime_history'):
        if key not in ('regime_window_secs', 'regime_min_samples', 'regime_max_gap_secs', 'regime_stale_secs'):
            state.pop(key, None)


def classify(z, slope, above, below, within, crossings):
    if slope >= .03 and above >= 80 and z >= .3:
        return 'bullish'
    if slope <= -.03 and below >= 80 and z <= -.3:
        return 'bearish'
    if abs(slope) <= .02 and 35 <= above <= 65 and crossings >= 3 and within >= 60:
        return 'balance'
    return 'transition'


def describe(state):
    """Separate an unclassified configuration from an actual confirmation timer."""
    names = dict(bullish='向上失衡', bearish='向下失衡', balance='平衡')
    market = state.get('market_state')
    candidate = state.get('candidate_state')
    if market == 'insufficient' or not market:
        return '数据不足', state.get('regime_reason', '采样不足')
    if market in names:
        return names[market], '条件持续已达60秒（初始阈值，未经回测）'
    if candidate in names:
        seconds = float(state.get('state_duration_secs') or 0)
        return f'{names[candidate]}·确认中', f'条件持续 {seconds:.0f}/60 秒'
    z = float(state.get('price_z') or 0)
    slope = float(state.get('slope_s') or 0)
    above = float(state.get('above_pct') or 0)
    below = float(state.get('below_pct') or 0)
    if above >= 80 and z >= .3:
        return ('偏多整理' if slope >= 0 else '多空分歧',
                f'上方占比 {above:.1f}%，S={slope:.5f}，未达向上失衡 S≥0.03')
    if below >= 80 and z <= -.3:
        return ('偏空整理' if slope <= 0 else '多空分歧',
                f'下方占比 {below:.1f}%，S={slope:.5f}，未达向下失衡 S≤−0.03')
    missing = []
    if abs(slope) > .02:
        missing.append('斜率未走平')
    if not 35 <= above <= 65:
        missing.append(f'上方占比{above:.1f}%未在35%–65%')
    if float(state.get('crossings_5m') or 0) < 3:
        missing.append('穿越不足3次')
    if float(state.get('within_1sigma_pct') or 0) < 60:
        missing.append('±1σ内占比不足60%')
    return '双向整理', '未确认为平衡：' + '；'.join(missing or ['条件组合未满足'])


def update(state, ts, price, tick_size=.01):
    """Sample actual trades only; never forward fill quiet or disconnected periods."""
    if 'regime_ts' in state and int(ts // 5) <= int(float(state['regime_ts']) // 5):
        return
    history = json.loads(state.get('regime_history', '[]'))
    if history and int(ts // 5) <= int(history[-1][0] // 5):
        return
    vwap = float(state['vwap'])
    sigma = float(state.get('sigma', 0))
    slope = float(state['vwap_slope']) if 'vwap_slope' in state else None
    buffer = max(.1 * sigma, tick_size)
    side = 1 if price > vwap + buffer else -1 if price < vwap - buffer else 0
    point = [ts, side, int(sigma > 0 and abs(price-vwap) <= sigma)]
    history.append(point)
    window = float(state.get('regime_window_secs', 900))
    minimum = int(state.get('regime_min_samples', 24))
    gap_limit = float(state.get('regime_max_gap_secs', 120))
    history = [p for p in history if p[0] >= ts - window]
    state['regime_history'] = json.dumps(history, separators=(',', ':'))
    count = len(history)
    span = ts - history[0][0]
    above = sum(p[1] == 1 for p in history) * 100 / count
    below = sum(p[1] == -1 for p in history) * 100 / count
    within = sum(p[2] for p in history) * 100 / count
    crossings, last_side = 0, 0
    for _, observed_side, _ in history:
        if observed_side:
            crossings += int(bool(last_side and last_side != observed_side))
            last_side = observed_side
    state.update(regime_ts=str(ts), above_pct=str(above), below_pct=str(below),
                 within_1sigma_pct=str(within), crossings_5m=str(crossings),
                 crossings_window=str(crossings),
                 regime_samples=str(count), regime_span_secs=str(span))
    state.pop('price_z', None)
    state.pop('slope_s', None)
    usable = sigma > 0 and slope is not None and math.isfinite(sigma) and math.isfinite(slope)
    if usable:
        state['price_z'] = str((price-vwap)/sigma)
        state['slope_s'] = str(slope/sigma)
    max_gap = max((b[0]-a[0] for a, b in zip(history, history[1:])), default=0)
    ready = usable and count >= minimum and span >= window * .8 and max_gap <= gap_limit
    if not ready:
        state.update(market_state='insufficient', state_duration_secs='0',
                     candidate_state='insufficient', candidate_since=str(ts),
                     regime_reason=f'观察{window/60:g}分钟，需至少{minimum}点、跨度{window*.8:g}秒、空档≤{gap_limit:g}秒且σ>0')
        return
    candidate = classify(float(state['price_z']), float(state['slope_s']),
                         above, below, within, crossings)
    if state.get('candidate_state') != candidate:
        state.update(candidate_state=candidate, candidate_since=str(ts))
    duration = ts - float(state['candidate_since'])
    state['state_duration_secs'] = str(duration)
    state['market_state'] = candidate if duration >= 60 else 'transition'
    state['regime_reason'] = '条件持续不足60秒' if duration < 60 else '初始阈值分类，未经回测校准'
