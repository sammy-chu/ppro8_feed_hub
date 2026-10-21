"""Record one symbol's TOS Stream to daily JSONL; Hub records raw L2 separately."""
import argparse
import datetime as dt
import json
import os
from pathlib import Path
import time

import redis

LOCAL = dt.timezone(dt.timedelta(hours=8))


def recover(path):
    """Keep complete records only; the durable file itself is the cursor."""
    last_id = None
    if path.exists():
        with path.open('r+b') as f:
            end = 0
            while line := f.readline():
                try:
                    record = json.loads(line)
                    if not line.endswith(b'\n'):
                        break
                    last_id = record.get('stream_id')
                    end = f.tell()
                except (ValueError, KeyError):
                    break
            f.truncate(end)
            f.flush()
            os.fsync(f.fileno())
    return last_id


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--symbol', required=True)
    p.add_argument('--date', default=dt.datetime.now(LOCAL).date().isoformat())
    p.add_argument('--output', default='market_archive')
    p.add_argument('--redis-host', default='127.0.0.1')
    p.add_argument('--redis-port', type=int, default=6379)
    p.add_argument('--redis-db', type=int, default=0)
    p.add_argument('--key-prefix', default='ppro8')
    p.add_argument('--duration', type=float, default=0, help='Seconds; 0 runs until end of selected Shanghai date')
    p.add_argument('--interval', type=float, default=0.5, help='TOS polling interval in seconds')
    a = p.parse_args()
    if a.interval <= 0:
        p.error('--interval must be positive')
    symbol = a.symbol.upper()
    if any(c not in 'ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._+-' for c in symbol):
        p.error('Unsupported symbol filename')
    day = dt.date.fromisoformat(a.date)
    start = dt.datetime.combine(day, dt.time(), LOCAL)
    end = start + dt.timedelta(days=1)
    root = Path(a.output).resolve() / day.isoformat() / symbol
    root.mkdir(parents=True, exist_ok=True)
    r = redis.Redis(host=a.redis_host, port=a.redis_port, db=a.redis_db,
                    password=os.getenv('REDIS_PASSWORD'), decode_responses=True,
                    socket_connect_timeout=5, socket_timeout=10)
    r.ping()
    paths = {f'{a.key_prefix}:{kind}:{symbol}': root / f'{kind}.jsonl'
             for kind in ('tos',)}
    for key in paths:
        if r.type(key) != 'stream':
            raise RuntimeError(f'Required event stream missing: {key}; Hash snapshots are not events')
    cursors = {key: recover(path) or f'{int(start.timestamp()*1000)-1}-0'
               for key, path in paths.items()}
    info = {'symbol': symbol, 'date': a.date, 'date_timezone': 'UTC+08:00',
            'started_at': dt.datetime.now(dt.timezone.utc).isoformat(),
            'coverage': 'TOS retained events and new arrivals only. Raw L2 is recorded separately by Feed Hub.',
            'poll_interval_seconds': a.interval,
            'streams': {key: {'first_available': r.xrange(key, count=1),
                              'initial_cursor': cursors[key]} for key in paths}}
    manifest = root / f'session_{time.time_ns()}.json'
    manifest.write_text(json.dumps(info, ensure_ascii=False, indent=2), encoding='utf-8')
    handles = {key: path.open('ab') for key, path in paths.items()}
    counts = dict.fromkeys(paths, 0)
    began = time.monotonic()
    last_report = 0
    print(json.dumps({'pid': os.getpid(), 'output': str(root), 'cursors': cursors}), flush=True)
    try:
        while dt.datetime.now(LOCAL) < end and (not a.duration or time.monotonic()-began < a.duration):
            try:
                batches = r.xread(cursors, count=1000)
            except (redis.exceptions.ConnectionError, redis.exceptions.TimeoutError) as exc:
                print(f'Redis disconnected; retaining cursors: {exc}', flush=True)
                time.sleep(2)
                continue
            for key, events in batches:
                f = handles[key]
                next_id = cursors[key]
                for event_id, fields in events:
                    event_ms = int(event_id.split('-')[0])
                    if event_ms >= int(end.timestamp()*1000):
                        continue
                    record = {'schema_version': 1, 'symbol': symbol,
                              'type': 'l2' if ':book:' in key else 'tos',
                              'redis_key': key, 'stream_id': event_id,
                              'recorded_at': dt.datetime.now(dt.timezone.utc).isoformat(),
                              'data': fields}
                    f.write((json.dumps(record, ensure_ascii=False, separators=(',', ':'))+'\n').encode('utf-8'))
                    counts[key] += 1
                    next_id = event_id
                f.flush()
                os.fsync(f.fileno())
                cursors[key] = next_id
            if time.monotonic()-last_report >= 10:
                print(json.dumps({'counts_this_session': counts, 'cursors': cursors}), flush=True)
                last_report = time.monotonic()
            time.sleep(a.interval)
    except KeyboardInterrupt:
        pass
    finally:
        for f in handles.values():
            f.close()
        info.update(stopped_at=dt.datetime.now(dt.timezone.utc).isoformat(), counts_this_session=counts,
                    last_ids=cursors)
        manifest.write_text(json.dumps(info, ensure_ascii=False, indent=2), encoding='utf-8')
        print(json.dumps({'stopped': True, 'counts_this_session': counts}), flush=True)


if __name__ == '__main__':
    main()
