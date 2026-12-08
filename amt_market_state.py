"""Causal, closed-five-minute-bar auction rules; experimental parameters."""
from dataclasses import asdict, dataclass
from copy import deepcopy
from enum import Enum
import math


class AuctionEvent(str, Enum):
    BALANCE = 'balance'
    IMBALANCE_UP = 'imbalance_up'
    IMBALANCE_DOWN = 'imbalance_down'
    ACCEPTANCE_UP = 'acceptance_up'
    ACCEPTANCE_DOWN = 'acceptance_down'
    REJECTION_UP = 'rejection_up'
    REJECTION_DOWN = 'rejection_down'
    FAILED_BREAKOUT_UP = 'failed_breakout_up'
    FAILED_BREAKOUT_DOWN = 'failed_breakout_down'
    EXHAUSTION_UP = 'exhaustion_up'
    EXHAUSTION_DOWN = 'exhaustion_down'


@dataclass(frozen=True)
class Parameters:
    balance_bars: int = 12
    overlap_min: float = .60
    ema_period: int = 21
    slope_bars: int = 3
    slope_atr_max: float = .10
    er_max: float = .30
    atr_period: int = 14
    touch_atr: float = .20
    touches_min: int = 2
    failed_expansions_min: int = 2
    breakout_atr: float = .20
    acceptance_closes: int = 2
    reentry_atr: float = .10
    return_bars: int = 3
    confirmation_bars: int = 6
    expiry_bars: int = 12

    def __post_init__(self):
        counts = ('balance_bars','ema_period','slope_bars','atr_period','touches_min',
                  'failed_expansions_min','acceptance_closes','return_bars','confirmation_bars','expiry_bars')
        for key, value in asdict(self).items():
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
                raise ValueError(f'invalid parameter: {key}')
            if key in counts and (not isinstance(value, int) or value < 1):
                raise ValueError(f'{key} must be a positive integer')
            if key not in counts and value < 0:
                raise ValueError(f'{key} must be nonnegative')
        if self.balance_bars < 3 or self.ema_period < 2 or self.atr_period < 2 or self.acceptance_closes < 2:
            raise ValueError('insufficient lookback/confirmation periods')
        if max(self.overlap_min, self.er_max) > 1 or self.return_bars > self.expiry_bars:
            raise ValueError('invalid ratio or expiry')
        if self.minimum_bars > 256:
            raise ValueError('lookback exceeds retained 256 bars')

    @property
    def minimum_bars(self):
        return max(self.balance_bars+1, self.ema_period+self.slope_bars, self.atr_period+1)


def metrics(bars, p):
    if len(bars) < p.minimum_bars:
        return None
    closes = [b['close'] for b in bars]
    tr = [max(b['high']-b['low'], abs(b['high']-a['close']), abs(b['low']-a['close']))
          for a, b in zip(bars, bars[1:])]
    atr = sum(tr[-p.atr_period:])/p.atr_period
    if atr <= 0:
        return None
    ema = sum(closes[:p.ema_period])/p.ema_period
    emas = [ema]
    for close in closes[p.ema_period:]:
        ema += 2/(p.ema_period+1)*(close-ema)
        emas.append(ema)
    slope = (emas[-1]-emas[-1-p.slope_bars])/p.slope_bars/atr
    path = closes[-p.balance_bars-1:]
    distance = sum(abs(b-a) for a, b in zip(path, path[1:]))
    er = abs(path[-1]-path[0])/distance if distance else 0.0
    window = bars[-p.balance_bars:]
    overlaps = []
    for a, b in zip(window, window[1:]):
        union = max(a['high'], b['high'])-min(a['low'], b['low'])
        overlaps.append(max(0, min(a['high'], b['high'])-max(a['low'], b['low']))/union if union else 1.0)
    high, low = max(b['high'] for b in window), min(b['low'] for b in window)
    tolerance = p.touch_atr*atr
    def separated(indices):
        selected = []
        for i in indices:
            if not selected or i-selected[-1] >= 2:
                selected.append(i)
        return len(selected)
    high_tests = separated([i for i,b in enumerate(window) if high-b['high'] <= tolerance])
    low_tests = separated([i for i,b in enumerate(window) if b['low']-low <= tolerance])
    failed = 0
    for i in range(3, len(window)):
        before, b = window[i-3:i], window[i]
        hi, lo = max(x['high'] for x in before), min(x['low'] for x in before)
        failed += int((b['high'] >= hi-tolerance and b['close'] < hi-tolerance)
                      or (b['low'] <= lo+tolerance and b['close'] > lo+tolerance))
    checks = dict(overlap=sum(overlaps)/len(overlaps) >= p.overlap_min,
                  slope=abs(slope) <= p.slope_atr_max, er=er < p.er_max,
                  retests=min(high_tests,low_tests) >= p.touches_min,
                  failed_expansions=failed >= p.failed_expansions_min)
    return dict(atr=atr, ema21=ema, slope_atr=slope, er=er, overlap=sum(overlaps)/len(overlaps),
                high=high, low=low, high_tests=high_tests, low_tests=low_tests,
                failed_expansions=failed, checks=checks, balanced=all(checks.values()))


class AuctionMachine:
    def __init__(self, state=None, parameters=None):
        self.p = parameters or Parameters()
        self.s = state if state is not None else dict(bars=[], phase='warming', reference=None,
            attempt=None, last_event=None, recent_events=[], metrics=None, last_boundary=None)
        previous = self.s.get('parameters')
        if previous is not None and previous != asdict(self.p):
            raise ValueError('auction parameters changed; use a separate prefix for this experiment')
        self.s['parameters'] = asdict(self.p)

    def emit(self, kind, bar, evidence):
        event = dict(type=kind, observed_at=bar['end'], bar_end=bar['end'],
                     reference=dict(self.s['reference']) if self.s['reference'] else None,
                     evidence=evidence, rule_version=1, experimental=True)
        event['parameters'] = asdict(self.p)
        attempt = self.s.get('attempt')
        if attempt:
            import hashlib
            signature=hashlib.sha256(str(sorted(asdict(self.p).items())).encode()).hexdigest()[:12]
            event['auction_key']=f"{self.s['reference']['frozen_at']}:{attempt['at']}:{attempt['direction']}:{signature}"
        self.s['last_event'] = event
        self.s['recent_events'] = (self.s['recent_events']+[event])[-30:]
        return event

    def reset(self, boundary, reason):
        self.s.update(bars=[], phase='warming', reference=None, attempt=None,
                      metrics=None, last_boundary=boundary, reset_reason=reason, references=[])

    def on_bar(self, bar):
        if self.s['last_boundary'] is not None and bar['end'] <= self.s['last_boundary']:
            return []
        events = self._on_bar(bar)
        history = self.s.setdefault('references', [])
        history.append(dict(end=bar['end'], reference=deepcopy(self.s['reference'])))
        del history[:-256]
        return events

    def _on_bar(self, bar):
        end = bar['end']
        last = self.s['last_boundary']
        if last is not None and end <= last:
            return []
        if last is not None and end-last != 300:
            self.reset(last, 'missing_5m_bar')
        self.s['last_boundary'] = end
        bars = self.s['bars']
        bars.append(dict(bar))
        del bars[:-256]
        m = metrics(bars, self.p)
        self.s['metrics'] = m
        if m is None:
            self.s['phase'] = 'warming'
            return []
        events, attempt, ref = [], self.s['attempt'], self.s['reference']
        b, prev = bars[-1], bars[-2]
        # References are built from earlier completed bars and remain frozen
        # throughout an attempt; never use this bar's newly moving boundary.
        if attempt:
            d = attempt['direction']
            boundary = ref['high'] if d == 'up' else ref['low']
            sign = 1 if d == 'up' else -1
            age = (end-attempt['at'])//300
            inside = ref['low'] <= b['close'] <= ref['high']
            outside = sign*(b['close']-boundary) > 0
            attempt['closes'] = attempt['closes']+1 if outside else 0
            if not attempt.get('returned') and inside:
                attempt.update(returned=end, return_age=age, return_bar=dict(b), retest=False)
                if age <= self.p.return_bars:
                    events.append(self.emit('failed_breakout_'+d, b, dict(return_bars=age)))
                    self.s['phase'] = 'failed_breakout_'+d
                else:
                    self.s['phase'] = 'unclassified'
            elif attempt.get('returned'):
                rb = attempt['return_bar']
                # Require a later failed retest, then a later opposite break.
                failed_retest = b['high'] >= boundary-self.p.touch_atr*attempt['atr'] and b['close'] <= boundary if d=='up' else b['low'] <= boundary+self.p.touch_atr*attempt['atr'] and b['close'] >= boundary
                if not attempt['retest'] and failed_retest:
                    attempt['retest'] = end
                structure_break = b['close'] < rb['low'] if d=='up' else b['close'] > rb['high']
                if attempt['return_age'] <= self.p.return_bars and attempt['retest'] and end > attempt['retest'] and structure_break:
                    events.append(self.emit('rejection_'+d, b, dict(return_bars=attempt['return_age'], retest_at=attempt['retest'], structure_break=True)))
                    self.s['phase'] = 'rejection_'+d
                    self.s['attempt'] = None
                    self.s['reference'] = None
                elif end-attempt['returned'] > self.p.confirmation_bars*300:
                    self.s.update(attempt=None, reference=None, phase='unclassified')
            else:
                if sign*(b['close']-boundary) >= self.p.breakout_atr*attempt['atr']:
                    if not attempt.get('qualified'):
                        events.append(self.emit('imbalance_'+d,b,dict(breakout_atr=sign*(b['close']-boundary)/attempt['atr'])))
                        self.s['phase'] = 'imbalance_'+d
                    attempt['qualified'] = True
                depth = max(0, boundary-b['low']) if d=='up' else max(0, b['high']-boundary)
                attempt['max_reentry'] = max(attempt['max_reentry'], depth)
                pullback = b['close'] < prev['close'] if d=='up' else b['close'] > prev['close']
                if pullback:
                    extreme = b['low'] if d=='up' else b['high']
                    attempt['pullback'] = extreme if attempt.get('pullback') is None else (min if d=='up' else max)(attempt['pullback'], extreme)
                    attempt['pullback_at'] = end
                higher_low = attempt.get('pullback') is not None and (attempt['pullback'] > attempt['structure_anchor'] if d=='up' else attempt['pullback'] < attempt['structure_anchor'])
                impulse = sign*(b['close']-prev['close'])
                previous_impulse = sign*(prev['close']-bars[-3]['close'])
                momentum = impulse > 0 and impulse > previous_impulse and (b['close'] > prev['high'] if d=='up' else b['close'] < prev['low'])
                if attempt.get('qualified') and not attempt.get('accepted') and attempt['closes'] >= self.p.acceptance_closes and attempt['max_reentry'] <= self.p.reentry_atr*attempt['atr'] and higher_low and momentum and end > attempt['pullback_at']:
                    events.append(self.emit('acceptance_'+d, b, dict(closes=attempt['closes'], max_reentry_atr=attempt['max_reentry']/attempt['atr'], higher_low_or_lower_high=True, momentum_resumed=True)))
                    attempt['accepted'] = end
                    self.s['phase'] = 'acceptance_'+d
                if age >= self.p.expiry_bars:
                    self.s.update(attempt=None, reference=None, phase='unclassified')
            return events
        if ref:
            for d, crossed in [('up', b['high']>ref['high']), ('down',b['low']<ref['low'])]:
                if not crossed:
                    continue
                # Two-sided outside bar is ambiguous, don't choose a direction.
                if b['high']>ref['high'] and b['low']<ref['low']:
                    self.s['phase']='ambiguous'
                    return []
                sign = 1 if d=='up' else -1
                boundary = ref['high'] if d=='up' else ref['low']
                strong = sign*(b['close']-boundary) >= self.p.breakout_atr*m['atr']
                self.s['attempt'] = dict(direction=d, at=end, atr=m['atr'], closes=int(sign*(b['close']-boundary)>0),
                    structure_anchor=min(x['low'] for x in bars[-4:-1]) if d=='up' else max(x['high'] for x in bars[-4:-1]),
                    max_reentry=0., pullback=None, pullback_at=None, returned=None, retest=False, qualified=strong)
                if ref['low'] <= b['close'] <= ref['high']:
                    self.s['attempt'].update(returned=end, return_age=0, return_bar=dict(b))
                    events.append(self.emit('failed_breakout_'+d,b,dict(return_bars=0)))
                    self.s['phase']='failed_breakout_'+d
                elif strong:
                    events.append(self.emit('imbalance_'+d,b,dict(breakout_atr=sign*(b['close']-boundary)/m['atr'])))
                    self.s['phase']='imbalance_'+d
                else:
                    self.s['phase']='breakout_candidate_'+d
                return events
        if m['balanced']:
            self.s['reference'] = dict(high=m['high'],low=m['low'],frozen_at=end)
            if self.s['phase'] != 'balance':
                self.s['balance_started'] = end
                events.append(self.emit('balance', b, m))
            self.s.update(phase='balance', reference=dict(high=m['high'],low=m['low'],frozen_at=end))
        else:
            self.s.update(phase='unclassified', reference=None)
        return events

    def snapshot(self):
        return deepcopy(dict(phase=self.s['phase'], bar_seconds=300, closed_bars=len(self.s['bars']),
                    required_bars=self.p.minimum_bars, last_bar_end=self.s['last_boundary'],
                    metrics=self.s['metrics'], reference=self.s['reference'], attempt=self.s['attempt'],
                    balance_started=self.s.get('balance_started'),
                    last_event=self.s['last_event'], recent_events=self.s['recent_events'],
                    parameters=asdict(self.p), experimental=True,
                    unsupported_events=['exhaustion_up','exhaustion_down']))
