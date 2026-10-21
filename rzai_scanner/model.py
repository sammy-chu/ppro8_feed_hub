from dataclasses import dataclass
from decimal import Decimal
from bisect import bisect_left, bisect_right
from itertools import islice
from detection_common.clusters import find_same_price_size_clusters


@dataclass
class Config:
    stage1_ttl: float = 300
    stage2_ttl: float = 900
    cooldown: float = 300


class Detector:
    name = 'rzai'
    history_seconds = 3900

    def __init__(self, config=None):
        self.config = config or Config()
        self.history_seconds = 3900+self.config.stage1_ttl+5

    def expire(self, state, now):
        episode = state.get('episode')
        if episode and episode['status'] == 'ACTIVE' and now > episode['expires_at']:
            episode['status'] = 'EXPIRED'
            state['cooldown_until'] = now+self.config.cooldown
            return [self.event(episode, 'EXPIRED', now, {'reason': 'stage TTL elapsed'})]
        return []

    @staticmethod
    def event(episode, kind, now, evidence):
        return dict(key=f"{episode['episode_id']}:{kind}", kind=kind,
                    episode_id=episode['episode_id'], event_time=now,
                    first_trade_id=episode['first_trade_id'], evidence=evidence)

    def process(self, state, tick, ticks):
        now = tick.event_time
        events = self.expire(state, now)
        if now < state.get('cooldown_until', 0):
            return events
        episode = state.get('episode')
        def volume(lo, hi, include_hi=False):
            return sum(t.size for t in ticks if lo <= t.event_time and
                       (t.event_time <= hi if include_hi else t.event_time < hi))
        if not episode or episode['status'] != 'ACTIVE':
            # Startup/backfill must actually cover the quiet window; do not assume missing history is zero.
            if now-state['observed_since'] < 1800:
                return events
            quiet = volume(now-1800, now-5)
            recent = volume(now-5, now, True)
            if quiet > 500 or recent < 300:
                return events
            first = next(t for t in ticks if t.event_time >= now-5)
            episode = dict(episode_id=f'{tick.trade_date}:{first.trade_id}',
                           first_trade_id=first.trade_id, status='ACTIVE', stage='STAGE_1_PASS',
                           start_time=first.event_time, passed={'WAKEUP': now},
                           evidence={'WAKEUP': dict(quiet_volume=quiet, current_volume=recent,
                                                   evidence_event_time=now)},
                           expires_at=now+self.config.stage1_ttl)
            state['episode'] = episode
            events.append(self.event(episode, 'WAKEUP', now, episode['evidence']['WAKEUP']))
        passed = episode['passed']
        def accept(kind, evidence):
            passed[kind] = now
            episode['evidence'][kind] = evidence
            rank = max({'WAKEUP': 1, 'PRICE_JUMP': 2, 'FIXED_LOT': 3,
                        'VOLUME_BURST': 4}[name] for name in passed)
            episode['stage'] = f'STAGE_{rank}_PASS'
            events.append(self.event(episode, kind, now, evidence))
        just_passed_jump = False
        if 'PRICE_JUMP' not in passed:
            window = [t for t in ticks if t.event_time >= now-60]
            if len(window) >= 2:
                gain = Decimal(tick.price)/Decimal(window[0].price)-1
                jump = max(Decimal(b.price)/Decimal(a.price)-1 for a,b in zip(window, window[1:]))
                if gain >= Decimal('.01') and jump >= Decimal('.005'):
                    accept('PRICE_JUMP', dict(gain=str(gain), max_up_jump=str(jump),
                                              evidence_event_time=now))
                    episode['expires_at'] = now+self.config.stage2_ttl
                    just_passed_jump = True
        if 'PRICE_JUMP' not in passed:
            return events
        if 'FIXED_LOT' not in passed:
            # Backscan the current episode, including the wakeup's first tick.
            window = ([t for t in ticks if t.event_time >= episode['start_time']]
                      if just_passed_jump else list(islice(ticks,max(0,len(ticks)-10),None)))
            clusters = find_same_price_size_clusters(window, window_ms=5, min_count=5,
                          min_size=50, max_gap_count=1, window_ticks=10)
            evidence = clusters[0].evidence() if clusters else None
            if evidence is None:
                # Unspecified prefix limits: conservatively use the same 5ms / 10-tick envelope.
                for i, first in enumerate(window):
                    if first.size > 5:
                        continue
                    following = [t for t in window[i+1:i+10]
                                 if (t.event_time-first.event_time)*1000 <= 5.0001]
                    groups = {}
                    for t in following:
                        if t.size > 5:
                            groups.setdefault(t.size, []).append(t)
                    match = next((v for v in groups.values() if len(v) >= 3), None)
                    if match:
                        evidence = dict(pattern='SMALL_PREFIX', prefix=first.dump(),
                                        raw_ticks=[t.dump() for t in match],
                                        evidence_event_time=match[-1].event_time)
                        break
            if evidence:
                evidence.setdefault('evidence_event_time', evidence.get('last_time'))
                accept('FIXED_LOT', evidence)
        if 'VOLUME_BURST' not in passed:
            times = [t.event_time for t in ticks]
            totals = [0]
            for t in ticks:
                totals.append(totals[-1]+t.size)
            candidates = ([t.event_time for t in ticks if t.event_time >= episode['start_time']]
                          if just_passed_jump else [now])
            for end in candidates:
                if end-state['observed_since'] < 3900 or end-3900 < now-self.history_seconds:
                    continue
                split = bisect_left(times,end-300)
                current = totals[bisect_right(times,end)]-totals[split]
                historical = totals[split]-totals[bisect_left(times,end-3900)]
                mean = historical/12
                if mean > 0 and current >= mean*10:
                    accept('VOLUME_BURST', dict(current_volume=current, historical_mean=mean,
                           ratio=current/mean, evidence_event_time=end))
                    break
        if all(k in passed for k in ('WAKEUP','PRICE_JUMP','FIXED_LOT','VOLUME_BURST')):
            episode['status'], episode['stage'] = 'FINAL', 'FINAL'
            state['cooldown_until'] = now+self.config.cooldown
            events.append(self.event(episode, 'FINAL', now, dict(episode)))
        return events
