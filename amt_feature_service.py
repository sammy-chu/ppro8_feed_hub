"""Single-symbol, observation-time AMT recorder. See docs/amt_feature_service.md."""
import argparse
from collections import defaultdict
from datetime import datetime, timedelta
from decimal import Decimal, ROUND_HALF_UP
import json
import math
import os
import signal
import time
from copy import deepcopy
from zoneinfo import ZoneInfo
from amt_market_state import AuctionMachine, Parameters
from amt_research.models import freeze, EVENT_TYPES


def stream_id(value):
    return tuple(map(int, value.split('-')))


def next_stream_id(value):
    """Inclusive lower bound compatible with Redis before 6.2."""
    milliseconds, sequence = stream_id(value)
    if sequence == 2**64 - 1:
        return f'{milliseconds + 1}-0'
    return f'{milliseconds}-{sequence + 1}'


def pending_count(client, key, cursor, upper='+'):
    """Count remaining IDs with bounded XRANGE pages on older Redis servers."""
    total = 0
    while True:
        entries = client.xrange(key, min=next_stream_id(cursor), max=upper, count=1000)
        total += len(entries)
        if len(entries) < 1000:
            return total
        cursor = entries[-1][0]


def event_time(raw, received, zone):
    """Time-only market stamps use the nearest market-local calendar day."""
    local = datetime.fromtimestamp(received, ZoneInfo(zone))
    try:
        parsed = datetime.fromisoformat(raw)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=ZoneInfo(zone))
        return parsed.timestamp()
    except ValueError:
        clock = datetime.strptime(raw, '%H:%M:%S.%f' if '.' in raw else '%H:%M:%S').time()
        candidates = [datetime.combine(local.date() + timedelta(days=d), clock,
                                      ZoneInfo(zone)).timestamp() for d in (-1, 0, 1)]
        return min(candidates, key=lambda t: abs(t - received))


class Engine:
    def __init__(self, symbol, tick_size, zone, state=None, auction_parameters=None):
        self.symbol, self.tick, self.zone = symbol, str(tick_size), zone
        self.s = state or dict(cursor='0-0', trades=[], started=None, gap_at=None,
                               invalid=0, seen=0, late=0, last_minute=None,
                               reference=None, breakout=None, consecutive=0, previous_profile=None)
        self.events = []
        self.auction = AuctionMachine(self.s.get('auction'), auction_parameters)
        self.s['auction'] = self.auction.s

    def gap(self, now):
        self.s['gap_at'] = now
        self.events.append(dict(type='stream_gap', observed_at=now))
        self.auction.reset(int(now//300)*300, 'stream_gap')

    def ingest(self, eid, fields, now):
        if stream_id(eid) <= stream_id(self.s['cursor']):
            return
        self.s['cursor'] = eid
        self.s['seen'] += 1
        try:
            p, v, r = float(fields['price']), float(fields['size']), float(fields['ts'])
            e = event_time(fields['market_time'], r, self.zone)
            if not all(math.isfinite(x) for x in (p, v, r, e)) or min(p, v, r) <= 0 or r > now + 5 or e > r + 5:
                raise ValueError('invalid trade')
        except (KeyError, ValueError, TypeError, OverflowError):
            self.s['invalid'] += 1
            return
        self.s['started'] = self.s['started'] if self.s['started'] is not None else now
        self.s['late'] += int(r - e > 3)
        try:
            bid, ask = float(fields.get('bid', 0)), float(fields.get('ask', 0))
            quote = math.isfinite(bid) and math.isfinite(ask) and 0 < bid <= ask
        except (ValueError, TypeError):
            quote = False
        self.s['trades'].append(dict(id=eid, p=p, v=v, r=r, e=e, q=quote))

    def profile(self, trades):
        volumes = defaultdict(float)
        tick = Decimal(self.tick)
        for t in trades:
            level = int((Decimal(str(t['p'])) / tick).quantize(Decimal('1'), rounding=ROUND_HALF_UP))
            volumes[level] += t['v']
        if not volumes:
            return None
        levels = sorted(volumes)
        poc = max(levels, key=lambda k: (volumes[k], -k))
        lo = hi = levels.index(poc)
        covered, target = volumes[poc], sum(volumes.values()) * .7
        while covered < target:
            left = volumes[levels[lo-1]] if lo else -1
            right = volumes[levels[hi+1]] if hi+1 < len(levels) else -1
            if left >= right:
                lo -= 1
                covered += volumes[levels[lo]]
            else:
                hi += 1
                covered += volumes[levels[hi]]
        val, vah = float(tick * levels[lo]), float(tick * levels[hi])
        return dict(poc=float(tick*poc), val=val, vah=vah, width=vah-val, center=(val+vah)/2)

    def snapshot(self, now, backlog=0):
        # Knowledge cutoff is explicit: later-received trades never enter past observations.
        trades = sorted((t for t in self.s['trades'] if now-3600 < t['e'] <= now and t['r'] <= now),
                        key=lambda t: (t['e'], stream_id(t['id'])))
        result = dict(symbol=self.symbol, observed_at=now, provisional=True, cursor=self.s['cursor'])
        result['tick_size'] = self.tick
        result['last_price'] = trades[-1]['p'] if trades else None
        result['market_state'] = self.auction.snapshot()
        for seconds in (10, 60):
            w = [t for t in trades if t['e'] > now-seconds]
            vol = sum(t['v'] for t in w)
            result[f'activity_{seconds}s'] = dict(volume=vol, count=len(w), mean_size=vol/len(w) if w else None)
            if seconds == 60:
                vwap = sum(t['p']*t['v'] for t in w)/vol if vol else None
                result['price_60s'] = dict(change=w[-1]['p']-w[0]['p'] if w else None,
                    range=max(t['p'] for t in w)-min(t['p'] for t in w) if w else None,
                    vwap=vwap, deviation=w[-1]['p']-vwap if w else None)
        result['profile_60m'] = self.profile(trades)
        baseline = sum(t['v'] for t in trades if now-1860 < t['e'] <= now-60)/30
        baseline_known = self.s['started'] is not None and self.s['started'] <= now-1860 and (self.s['gap_at'] or 0) <= now-1860
        result['relative_volume_60s'] = result['activity_60s']['volume']/baseline if baseline_known and baseline>0 else None
        previous = self.s['previous_profile']
        profile = result['profile_60m']
        result['migration'] = dict(poc=profile['poc']-previous['poc'], center=profile['center']-previous['center']) if profile and previous else None
        tpo = defaultdict(set)
        for t in trades:
            tpo[int(t['e']//1800)*1800].add(int((Decimal(str(t['p']))/Decimal(self.tick)).quantize(Decimal('1'), rounding=ROUND_HALF_UP)))
        result['tpo'] = {str(k): sorted(v) for k, v in tpo.items()}
        ref = self.s['reference']
        recent = [t for t in trades if t['e'] > now-60]
        outside = [t for t in recent if ref and not ref['val'] <= t['p'] <= ref['vah']]
        volume = sum(t['v'] for t in recent)
        result['acceptance'] = dict(reference=ref, outside_volume_fraction=sum(t['v'] for t in outside)/volume if ref and volume else None,
                                    consecutive_closes=self.s['consecutive'], breakout=self.s['breakout'])
        last = max((t['r'] for t in self.s['trades'] if t['r'] <= now), default=None)
        warm_from = max(self.s['started'] if self.s['started'] is not None else now, self.s['gap_at'] or 0)
        result['quality'] = dict(ready=now-warm_from >= 3600 and backlog == 0 and last is not None and now-last <= 60,
            warming_seconds=max(0, 3600-(now-warm_from)), data_age=now-last if last is not None else None,
            backlog=backlog, gap_at=self.s['gap_at'], invalid=self.s['invalid'],
            late_ratio=self.s['late']/self.s['seen'] if self.s['seen'] else None,
            quote_valid_ratio=sum(t['q'] for t in trades)/len(trades) if trades else None)
        return result

    def close_minute(self, boundary):
        event_start = len(self.events)
        if boundary % 300 == 0:
            floor = boundary-300
            ticks = sorted((t for t in self.s['trades'] if floor < t['e'] <= boundary and t['r'] <= boundary),
                           key=lambda t: (t['e'], stream_id(t['id'])))
            known_from = max(self.s['started'] if self.s['started'] is not None else boundary,
                             self.s['gap_at'] or 0)
            if ticks and known_from <= floor:
                bar = dict(end=boundary, open=ticks[0]['p'], high=max(t['p'] for t in ticks),
                           low=min(t['p'] for t in ticks), close=ticks[-1]['p'],
                           volume=sum(t['v'] for t in ticks), trades=len(ticks))
                self.events.extend(deepcopy(self.auction.on_bar(bar)))
            else:
                self.auction.reset(boundary, 'empty_or_partial_5m_bar')
        recent = [t for t in self.s['trades'] if boundary-60 < t['e'] <= boundary and t['r'] <= boundary]
        ref = self.s['reference']
        if recent and ref:
            close = max(recent, key=lambda t: (t['e'], stream_id(t['id'])))['p']
            outside = not ref['val'] <= close <= ref['vah']
            self.s['consecutive'] = self.s['consecutive']+1 if outside else 0
            if outside and self.s['breakout'] is None:
                self.s['breakout'] = dict(at=boundary, direction='up' if close > ref['vah'] else 'down')
                self.events.append(dict(type='breakout', observed_at=boundary, reference=ref))
            elif not outside and self.s['breakout']:
                self.events.append(dict(type='return', observed_at=boundary, elapsed=boundary-self.s['breakout']['at']))
                self.s['breakout'] = None
        snap = self.snapshot(boundary)
        snap['provisional'] = False
        profile = snap['profile_60m']
        if profile:
            old = self.s['previous_profile']
            if old and old['poc'] != profile['poc']:
                old_ticks = [t for t in self.s['trades'] if boundary-3660 < t['e'] <= boundary-60 and t['r'] <= boundary-60]
                current_ticks = [t for t in self.s['trades'] if boundary-3600 < t['e'] <= boundary and t['r'] <= boundary]
                old_ids = {t['id'] for t in old_ticks}
                current_ids = {t['id'] for t in current_ticks}
                incoming = [t for t in current_ticks if t['id'] not in old_ids]
                retained = [t for t in old_ticks if t['id'] in current_ids]
                entry_only, expiry_only = self.profile(old_ticks+incoming), self.profile(retained)
                source = 'unknown'
                if self.s['last_minute'] == boundary-60 and self.profile(old_ticks) == old:
                    entry_changed = bool(entry_only and entry_only['poc'] != old['poc'])
                    expiry_changed = bool(expiry_only and expiry_only['poc'] != old['poc'])
                    source = 'incoming_only' if entry_changed and not expiry_changed and entry_only['poc']==profile['poc'] else 'expiry_only' if expiry_changed and not entry_changed and expiry_only['poc']==profile['poc'] else 'mixed'
                self.events.append(dict(type='poc_migration', observed_at=boundary, before=old['poc'], after=profile['poc'],
                                        migration_source=source, entry_only_profile=entry_only, expiry_only_profile=expiry_only))
            self.s['previous_profile'] = profile
            # Freeze until return; refresh only while no breakout is active.
            if self.s['breakout'] is None:
                self.s['reference'] = dict(profile, frozen_at=boundary)
        self.s['last_minute'] = boundary
        auction_ref = self.auction.s['reference']
        if auction_ref and auction_ref['frozen_at'] == boundary:
            self.s['auction_reference_profile'] = dict(frozen_at=boundary, profile=deepcopy(profile))
        if not self.events[event_start:] and boundary % 300 == 0 and snap['quality']['ready'] and self.auction.s['phase']=='unclassified':
            import hashlib
            if hashlib.sha256(f'{self.symbol}:{boundary}'.encode()).digest()[0] % 10 == 0:
                self.events.append(dict(type='research_control',observed_at=boundary, sampling='deterministic_5m_grid_10pct'))
        confirmed_at = time.time()
        for event in self.events[event_start:]:
            if event['type'] in EVENT_TYPES:
                event_snap = deepcopy(snap)
                event_ref = event.get('reference') or {}
                if 'high' in event_ref:
                    lo,hi=event_ref['low'],event_ref['high']
                    bars=[b for b in self.auction.s['bars'] if event_ref['frozen_at']<b['end']<=boundary]
                    volume=sum(t['v'] for t in recent)
                    event_snap['research_auction']=dict(
                        outside_volume_fraction=sum(t['v'] for t in recent if not lo<=t['p']<=hi)/volume if volume else None,
                        outside_close_ratio=sum(not lo<=b['close']<=hi for b in bars)/len(bars) if bars else None,
                        balance_started=self.auction.s.get('balance_started'),
                        breakout_distance_over_range=(snap['last_price']-hi if event['type'].endswith('_up') else lo-snap['last_price'])/(hi-lo) if hi>lo and snap['last_price'] is not None else None)
                ref_profile = self.s.get('auction_reference_profile')
                frozen_at = (event.get('reference') or {}).get('frozen_at')
                reference_profile = ref_profile['profile'] if ref_profile and ref_profile['frozen_at']==frozen_at else None
                event['research'] = freeze(event,event_snap,confirmed_at,reference_profile)
        return snap


def run(args):
    import redis
    import psycopg2
    r = redis.Redis.from_url(args.redis_url, decode_responses=True)
    db = psycopg2.connect(os.environ['AMT_DATABASE_URL'])
    key = f'{args.prefix}:tos:{args.symbol}'
    identity = f'{args.prefix}:{args.symbol}'
    with db.cursor() as c:
        c.execute('SELECT pg_try_advisory_lock(hashtext(%s))', (identity,))
        if not c.fetchone()[0]:
            raise RuntimeError('another AMT service owns this symbol')
        c.execute('CREATE TABLE IF NOT EXISTS amt_checkpoint (name text PRIMARY KEY, state jsonb NOT NULL)')
        c.execute('CREATE TABLE IF NOT EXISTS amt_minutes (name text, boundary bigint, features jsonb NOT NULL, PRIMARY KEY(name,boundary))')
        c.execute('CREATE TABLE IF NOT EXISTS amt_events (id bigserial PRIMARY KEY, name text, event jsonb NOT NULL)')
        c.execute('SELECT state FROM amt_checkpoint WHERE name=%s', (identity,))
        row = c.fetchone()
    db.commit()
    config = dict(tick=args.tick_size, zone=args.market_timezone, version=1)
    if row and row[0]['config'] != config:
        raise ValueError('checkpoint configuration mismatch')
    engine = Engine(args.symbol, args.tick_size, args.market_timezone, row[0]['engine'] if row else None)
    stopped = False
    def stop(*_):
        nonlocal stopped
        stopped = True
    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    while not stopped:
        now = time.time()
        # A cursor entry disappearing is conservative evidence of possible trimming.
        first = r.xrange(key, count=1)
        if not first and engine.s['cursor'] != '0-0' and not engine.s.get('source_missing'):
            engine.gap(now)
            engine.s['source_missing'] = True
        if first and engine.s.get('source_missing'):
            engine.gap(now)
            engine.s['source_missing'] = False
        tail = r.xrevrange(key, count=1)
        if tail and stream_id(tail[0][0]) < stream_id(engine.s['cursor']):
            # Stream was recreated with lower IDs: discard incompatible rolling state.
            engine.gap(now)
            engine.s.update(cursor='0-0', trades=[], reference=None, breakout=None,
                            consecutive=0, previous_profile=None)
        if first and engine.s['cursor'] != '0-0' and stream_id(first[0][0]) > stream_id(engine.s['cursor']):
            engine.gap(now)
        entries = r.xrange(key, min=next_stream_id(engine.s['cursor']), count=args.batch_size)
        for eid, fields in entries:
            engine.ingest(eid, fields, now)
        backlog = pending_count(r, key, engine.s['cursor'], tail[0][0]) if tail else 0
        boundary = int(now//60)*60
        minutes = []
        last = engine.s['last_minute']
        if last is None:
            engine.s['last_minute'] = boundary
        elif not backlog:
            for b in range(last+60, boundary+1, 60):
                minutes.append((b, engine.close_minute(b)))
        latest = engine.snapshot(now, backlog)
        retention = min(now, engine.s['last_minute'])-3600
        engine.s['trades'] = [t for t in engine.s['trades'] if t['e'] > retention]
        with db.cursor() as c:
            for b, snap in minutes:
                c.execute('INSERT INTO amt_minutes VALUES (%s,%s,%s) ON CONFLICT DO NOTHING', (identity,b,json.dumps(snap)))
            for event in engine.events:
                c.execute('INSERT INTO amt_events(name,event) VALUES (%s,%s)', (identity,json.dumps(event)))
            c.execute('INSERT INTO amt_checkpoint VALUES (%s,%s) ON CONFLICT(name) DO UPDATE SET state=excluded.state',
                      (identity,json.dumps(dict(config=config, engine=engine.s))))
        db.commit()
        engine.events.clear()
        r.set(f'{args.prefix}:amt:latest:{args.symbol}', json.dumps(latest), ex=10)
        if not backlog:
            time.sleep(1)
    db.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--symbol', required=True)
    parser.add_argument('--tick-size', required=True, type=str)
    parser.add_argument('--market-timezone', required=True)
    parser.add_argument('--redis-url', default=os.getenv('REDIS_URL', 'redis://localhost:6379/0'))
    parser.add_argument('--prefix', default='ppro8')
    parser.add_argument('--batch-size', type=int, default=5000)
    args = parser.parse_args()
    if not Decimal(args.tick_size).is_finite() or Decimal(args.tick_size) <= 0 or args.batch_size <= 0:
        parser.error('tick-size and batch-size must be positive')
    ZoneInfo(args.market_timezone)
    run(args)
