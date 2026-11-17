"""Fair, bounded batches for active refresh, discovery and TR opening scans."""
from datetime import datetime, timezone, timedelta
import time

from hub_subscriptions import subscription_allowed


class VolumePolling:
    def __init__(self, symbols, tr_start='14:50', interval=30, clock=time.monotonic, wall=None):
        if interval <= 0:
            raise ValueError('Volume polling interval must be positive')
        self.symbols = list(symbols)
        self.order = {s:i for i,s in enumerate(symbols)}
        self.start, self.interval, self.clock = tr_start, interval, clock
        self.wall = wall or (lambda:datetime.now(timezone(timedelta(hours=8))))
        self.last = {}
        self.tr_day = None
        self.tr_until = 0

    def next_batch(self, registered, volumes, limit=10):
        now, date = self.clock(), self.wall()
        date = date.astimezone(timezone(timedelta(hours=8)))
        opened = subscription_allowed('CHECK.TR', self.start, date)
        if opened and self.tr_day != date.date():
            self.tr_day, self.tr_until = date.date(), now + 900
        warm = opened and now < self.tr_until
        candidates = [s for s in self.symbols if s in registered
                      and subscription_allowed(s, self.start, date)
                      and now-self.last.get(s, float('-inf')) >= self.interval]
        tr = [s for s in candidates if warm and s.endswith('.TR')]
        tr_set = set(tr)
        active = [s for s in candidates if volumes.get(s,0)>0 and s not in tr_set]
        active_set = set(active)
        ordinary = [s for s in candidates if s not in active_set and s not in tr_set]
        key = lambda s:(self.last.get(s,float('-inf')), -volumes.get(s,0), self.order[s])
        for group in (tr,active,ordinary):
            group.sort(key=key)
        result = []
        # Always reserve discovery capacity; opening TR temporarily gets half the budget.
        quotas = (5,3,2) if warm else (0,8,2)
        for group, quota in zip((tr,active,ordinary),quotas):
            result.extend(group[:quota])
        for group in (tr,active,ordinary):
            for symbol in group:
                if len(result)>=limit:
                    break
                if symbol not in result:
                    result.append(symbol)
        result = result[:limit]
        for symbol in result:
            self.last[symbol] = now
        return result
