"""Bounded, thread-safe telemetry for logical volume queries (not HTTP attempts)."""
from collections import Counter, deque
import math
import threading
import time
import xml.etree.ElementTree as ET


class QueryFailure(ValueError):
    def __init__(self, reason, detail):
        super().__init__(detail)
        self.reason = reason


def parse_volume_snapshot(text):
    try:
        root = ET.fromstring(text.strip())
    except (ET.ParseError, AttributeError) as exc:
        raise QueryFailure('parse_error', str(exc)) from exc
    if any((n.text or '').strip().lower() == 'false' for n in root.iter('Success')):
        raise QueryFailure('api_rejected', ET.tostring(root, encoding='unicode')[:240])
    node = root if root.tag == 'Level1Data' else root.find('.//Level1Data')
    if node is None:
        raise QueryFailure('missing_data', 'Missing Level1Data')
    try:
        volume = float(node.get('Volume', ''))
        if not math.isfinite(volume) or volume < 0 or not volume.is_integer():
            raise ValueError('Invalid volume')
    except (TypeError, ValueError, OverflowError) as exc:
        raise QueryFailure('invalid_volume', str(node.get('Volume'))) from exc
    stamp = time.time()
    from datetime import datetime, timezone, timedelta
    result = {'volume': int(volume), 'ts': stamp, 'snapshot_date': datetime.fromtimestamp(stamp, timezone(timedelta(hours=8))).date().isoformat(), 'market_time': node.get('MarketTime', '')}
    for key, field in [('open','OpenPrice'),('high','HighPrice'),('low','LowPrice'),('last','LastPrice'),('close','ClosePrice'),('first','FirstPrice')]:
        try:
            value = float(node.get(field, ''))
            if math.isfinite(value) and value != 0:
                result[key] = value
        except (ValueError, TypeError):
            pass
    return result


class VolumeQueryStats:
    def __init__(self, clock=time.time):
        self.clock = clock
        self.started_at = clock()
        self.lock = threading.Lock()
        self.events = deque(maxlen=50000)
        self.failures = deque(maxlen=100)
        self.totals = Counter()
        self.symbol_status = {}

    def record(self, symbol, reason, elapsed_ms=0, detail='', fetched=False):
        now = self.clock()
        event = dict(at=now, symbol=symbol, market=symbol.rsplit('.',1)[-1],
                     reason=reason, elapsed_ms=round(elapsed_ms,2),
                     fetched=fetched or reason=='updated', detail=str(detail)[:240])
        with self.lock:
            previous = self.symbol_status.get(symbol, {})
            self.symbol_status[symbol] = dict(last_attempt_at=now, status=reason,
                detail=str(detail)[:240], last_success_at=now if reason=='updated' else previous.get('last_success_at'))
            self.totals[reason] += 1
            self.events.append(event)
            if reason not in ('updated','deferred'):
                self.failures.append(event)

    def snapshot(self):
        now = self.clock()
        with self.lock:
            while self.events and self.events[0]['at'] < now-300:
                self.events.popleft()
            events, failures, totals = list(self.events), list(self.failures), dict(self.totals)
            symbol_status = dict(self.symbol_status)
        windows = {}
        for seconds in (60,300):
            groups = {}
            for market in sorted({'ALL', 'BL', 'TR'} | {e['market'] for e in events}):
                rows = [e for e in events if e['at']>=now-seconds and (market=='ALL' or e['market']==market)]
                queries = [e for e in rows if e['reason']!='deferred']
                counts = Counter(e['reason'] for e in rows)
                n = len(queries)
                latency = sorted(e['elapsed_ms'] for e in queries)
                span = max(1,min(seconds,now-self.started_at))
                groups[market] = dict(queries=n, updated=counts['updated'], deferred=counts['deferred'],
                    fetched=sum(e['fetched'] for e in queries),
                    fetch_success_rate=sum(e['fetched'] for e in queries)/n if n else None,
                    update_success_rate=counts['updated']/n if n else None,
                    updates_per_second=round(counts['updated']/span,2),
                    p50_ms=latency[(n-1)//2] if n else None,
                    p95_ms=latency[max(0,math.ceil(n*.95)-1)] if n else None,
                    errors={k:v for k,v in counts.items() if k not in ('updated','deferred')})
            windows[str(seconds)] = groups
        return dict(updated_at=now, started_at=self.started_at, totals=totals,
                    windows=windows, symbol_status=symbol_status, recent_failures=list(reversed(failures)),
                    window_truncated=len(events)==50000)
