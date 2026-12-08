"""Fair, bounded batches for active refresh, discovery and TR opening scans."""
from datetime import datetime, timezone, timedelta
import time

from hub_subscriptions import subscription_allowed


class VolumePolling:
    def __init__(self, symbols, tr_start='14:50', interval=30, clock=time.monotonic, wall=None, historical_volumes=None):
        if interval <= 0:
            raise ValueError('Volume polling interval must be positive')
        self.symbols = list(symbols)
        self.order = {s:i for i,s in enumerate(symbols)}
        self.start, self.interval, self.clock = tr_start, interval, clock
        self.wall = wall or (lambda:datetime.now(timezone(timedelta(hours=8))))
        self.last = {}
        self.history = historical_volumes or {}
        self.completed = set()
        self.failures = {}
        self.retry_at = {}
        self.day = None
        self.phase = 'startup'
        self.targets = {}
        for market in sorted({s.rsplit('.', 1)[-1] for s in self.symbols}):
            ordered = sorted((s for s in self.symbols if s.endswith('.'+market) and self.history.get(s,0)>0),
                             key=lambda s:(-self.history[s],self.order[s]))
            self.targets[market] = ordered[:1000]

    def next_batch(self, registered, volumes, limit=10):
        now, date = self.clock(), self.wall()
        date = date.astimezone(timezone(timedelta(hours=8)))
        if self.day != date.date():
            self.day = date.date()
            self.completed.clear()
            self.last.clear()
            self.failures.clear()
            self.retry_at.clear()
        opened = subscription_allowed('CHECK.TR', self.start, date)
        # Fixed Beijing deadline: restarting after the deadline must not rearm it.
        warm = (opened
                and date >= date.replace(hour=14, minute=56, second=0, microsecond=0)
                and date < date.replace(hour=15, minute=30, second=0, microsecond=0))
        candidates = [s for s in self.symbols if s in registered
                      and subscription_allowed(s, self.start, date)
                      and now-self.last.get(s, float('-inf')) >= self.interval
                      and now >= self.retry_at.get(s,0)]
        tr = [s for s in candidates if warm and s.endswith('.TR')]
        tr_set = set(tr)
        discovery = [s for s in candidates if s not in tr_set and s not in self.completed and self.history.get(s,0)>0]
        discovery_set = set(discovery)
        active = [s for s in candidates if volumes.get(s,0)>0 and s not in tr_set and s not in discovery_set]
        active_set = set(active)
        ordinary = [s for s in candidates if s not in active_set and s not in tr_set and s not in discovery_set]
        historical_key = lambda s:(s in self.completed, -self.history.get(s,0), self.order[s])
        refresh_key = lambda s:(self.last.get(s,float('-inf')), -volumes.get(s,0), self.order[s])
        tr.sort(key=lambda s:historical_key(s) if s not in self.completed else (True,self.last.get(s,0),self.order[s]))
        discovery.sort(key=historical_key)
        active.sort(key=refresh_key)
        ordinary.sort(key=refresh_key)
        targets = [s for market,group in self.targets.items() if market!='TR' or opened for s in group]
        startup = bool(targets) and any(s not in self.completed and not self.failures.get(s) for s in targets)
        self.phase = 'tr_opening' if warm else 'startup' if startup else 'steady'
        result = []
        # Always reserve discovery capacity; opening TR temporarily gets half the budget.
        groups = (tr,discovery,active,ordinary)
        quotas = (5,1,3,1) if warm else (0,6,3,1) if startup else (0,2,6,2) if self.history else (0,0,8,2)
        for group, quota in zip(groups,quotas):
            result.extend(group[:quota])
        for group in groups:
            for symbol in group:
                if len(result)>=limit:
                    break
                if symbol not in result:
                    result.append(symbol)
        result = result[:limit]
        for symbol in result:
            self.last[symbol] = now
        return result


    def outcome(self, symbol, success):
        if success:
            self.completed.add(symbol)
            self.failures.pop(symbol,None)
            self.retry_at.pop(symbol,None)
        else:
            count = self.failures.get(symbol,0)+1
            self.failures[symbol] = count
            self.retry_at[symbol] = self.clock() + (60,120,300,600)[min(count-1,3)]

    def progress(self, registered):
        markets = {}
        for market in sorted({s.rsplit('.', 1)[-1] for s in self.symbols}):
            symbols = [s for s in self.symbols if s.endswith('.'+market)]
            ranks = self.targets[market]
            markets[market] = dict(total=len(symbols), registered=sum(s in registered for s in symbols),
                queried=sum(s in self.completed for s in symbols),
                backoff=sum(self.retry_at.get(s,0)>self.clock() for s in symbols),
                top={str(n):dict(total=len(ranks[:n]), completed=sum(s in self.completed for s in ranks[:n])) for n in (100,500,1000)})
        return dict(phase=self.phase, markets=markets)
