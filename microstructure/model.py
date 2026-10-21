from dataclasses import dataclass
from decimal import Decimal

from detection_common.clusters import find_same_price_size_clusters


@dataclass
class Config:
    profile: str = 'absorption'
    window_ms: float = 3000
    min_count: int = 5
    min_size: int = 1
    confirm_count: int = 6


class Detector:
    name = 'microstructure'
    config_version = 'v1'

    def __init__(self, config=None):
        self.config = config or Config()
        self.name += '_' + self.config.profile
        self.history_seconds = self.config.window_ms / 1000

    def make_store(self, state_file=None, db=None):
        from microstructure.storage import MicrostructureStore
        return MicrostructureStore(self.name, state_file, db)

    def _event(self, event_type, event_time, anchor, evidence, reason, extra_key=''):
        key = f'{anchor}:{event_type}' + (f':{extra_key}' if extra_key else '')
        return dict(key=key, kind=event_type, event_type=event_type,
                    event_time=event_time, first_trade_id=anchor,
                    reason=reason, evidence=evidence)

    def expire(self, state, now):
        last = state.get('cluster')
        if last and last['status'] in ('ACTIVE', 'CONFIRMED') and now - last['last_time'] > self.history_seconds:
            last['status'] = 'EXPIRED'
            return [self._event('CLUSTER_EXPIRED', now, last['first_trade_id'], dict(last),
                                f'超过跟踪窗口 {self.history_seconds}s 未更新')]
        return []

    def _invalidate(self, state, tick):
        last = state.get('cluster')
        if last and last['status'] in ('ACTIVE', 'CONFIRMED') \
                and Decimal(last['price']) == Decimal(tick.price) \
                and last['size'] == tick.size and not tick.inside_spread():
            last['status'] = 'INVALIDATED'
            return [self._event('CLUSTER_INVALIDATED', tick.event_time, last['first_trade_id'],
                                dict(last), '同价同量成交落在 L1 价差之外')]
        return []

    def process(self, state, tick, ticks):
        ticks = list(ticks)
        events = self.expire(state, tick.event_time)
        clusters = find_same_price_size_clusters(
            ticks, window_ms=self.config.window_ms,
            min_count=self.config.min_count, min_size=self.config.min_size,
            max_gap_count=1, window_ticks=10 if self.config.profile == 'split' else None,
            member_filter=lambda t: t.inside_spread())
        # Earlier members remain noise if they lack valid quote evidence: never filter/reindex ticks first.
        valid = [c for c in clusters if c.members[-1].trade_id == tick.trade_id
                 and all(t.inside_spread() for t in c.members)]
        if not valid:
            events.extend(self._invalidate(state, tick))
            return events
        cluster = min(valid, key=lambda c: c.first_index)
        evidence = cluster.evidence()
        evidence['config_version'] = self.config_version
        anchor = evidence['first_trade_id']
        previous = state.get('cluster')
        # A sliding suffix of the current cluster must not become a new discovery.
        is_extension = (previous is not None
                        and previous['status'] in ('ACTIVE', 'CONFIRMED')
                        and previous['price'] == evidence['price']
                        and previous['size'] == evidence['size']
                        and evidence['first_time'] <= previous['last_time'])
        if is_extension:
            evidence['first_trade_id'] = previous['first_trade_id']
            evidence['first_time'] = previous['first_time']
            anchor = previous['first_trade_id']

        if not is_extension:
            status = 'ACTIVE'
            events.append(self._event('CLUSTER_DETECTED', tick.event_time, anchor, evidence,
                                      f'首次发现同价同量簇, count={evidence["count"]}'))
            if evidence['count'] >= self.config.confirm_count:
                status = 'CONFIRMED'
                events.append(self._event('CLUSTER_CONFIRMED', tick.event_time, anchor, evidence,
                                          f'达到确认阈值 confirm_count={self.config.confirm_count}'))
        elif previous['status'] == 'CONFIRMED':
            status = 'CONFIRMED'
            events.append(self._event('CLUSTER_EXTENDED', tick.event_time, anchor, evidence,
                                      f'同簇扩展至 count={evidence["count"]}', extra_key=tick.trade_id))
        elif evidence['count'] >= self.config.confirm_count:
            status = 'CONFIRMED'
            events.append(self._event('CLUSTER_CONFIRMED', tick.event_time, anchor, evidence,
                                      f'达到确认阈值 confirm_count={self.config.confirm_count}'))
        else:
            status = 'ACTIVE'
            events.append(self._event('CLUSTER_EXTENDED', tick.event_time, anchor, evidence,
                                      f'同簇扩展至 count={evidence["count"]}', extra_key=tick.trade_id))

        evidence['status'] = status
        state['cluster'] = evidence
        return events
