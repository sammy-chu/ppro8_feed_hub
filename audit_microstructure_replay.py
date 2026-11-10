"""Compare reception-latest and market-time L1 evidence in an exported replay."""
import argparse
from collections import Counter, deque
import csv
import json
from pathlib import Path

from detection_common.clusters import find_same_price_size_clusters
from detection_common.quote_history import QuoteHistory
from detection_common.ticks import normalize
from microstructure.model import Config, Detector


def quote_status(tick):
    if tick.quote_source == 'missing':
        return 'missing_or_future'
    return 'inside' if tick.inside_spread() else 'outside'


def load_ticks(folder, timezone):
    manifest = json.loads((folder / 'manifest.json').read_text(encoding='utf-8'))
    histories, latest = {}, {}
    result = {'latest': [], 'historical': []}
    for chunk in manifest['chunks']:
        data = json.loads((folder / chunk['file']).read_text(encoding='utf-8'))
        for event in data['ordered_events']:
            session = event['session_id']
            history = histories.setdefault(session, QuoteHistory(timezone))
            current = latest.setdefault(session, {})
            received = int(event['received_ns']) / 1e9
            if event['feed'] == 'l1':
                updates = {side: event[side] for side in ('bid', 'ask') if side in event}
                history.update(manifest['symbol'], event.get('market_time'), received, **updates)
                for side, price in updates.items():
                    current[side] = price
                    current[side + '_market_time'] = event.get('market_time', '')
            elif event['feed'] == 'tos':
                for mode, quotes in [('latest', current), ('historical', history.asof(
                        manifest['symbol'], event.get('market_time'), received))]:
                    fields = dict(event, **quotes, ts=received)
                    # Export event_seq is not a Redis trade_id; retain session to avoid collisions.
                    result[mode].append(normalize(manifest['symbol'], f"{session}:{event['event_seq']}",
                                                  fields, timezone))
    for ticks in result.values():
        ticks.sort(key=lambda t: (t.event_time, t.ingest_time, t.trade_id))
    return manifest, result


def replay(ticks, profile):
    window = 50 if profile == 'split' else 3000
    detector = Detector(Config(profile, window))
    state, history, events = {}, deque(), []
    for tick in ticks:
        while history and history[0].event_time < tick.event_time - detector.history_seconds:
            history.popleft()
        history.append(tick)
        events.extend(detector.process(state, tick, history))
    if ticks:
        events.extend(detector.expire(state, ticks[-1].event_time + detector.history_seconds + .001))
    candidates = find_same_price_size_clusters(ticks, window_ms=window, min_count=5,
                                               min_size=1, max_gap_count=1,
                                               window_ticks=10 if profile == 'split' else None)
    return dict(counts=dict(Counter(e['event_type'] for e in events)), events=events,
                unfiltered_candidates=[dict(c.evidence(), quote_statuses=dict(Counter(
                    quote_status(t) for t in c.members))) for c in candidates])


def audit(folder, output, timezone='Asia/Shanghai'):
    manifest, modes = load_ticks(folder, timezone)
    report = dict(symbol=manifest['symbol'], date=manifest['date'], timezone=timezone,
                  source_counts=manifest['counts'], modes={})
    for mode, ticks in modes.items():
        report['modes'][mode] = dict(ticks=len(ticks), quotes=dict(Counter(map(quote_status, ticks))),
                                   profiles={p: replay(ticks, p) for p in ('split', 'absorption')})
    output.mkdir(parents=True, exist_ok=True)
    (output / 'audit.json').write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding='utf-8')
    with (output / 'ticks.csv').open('w', encoding='utf-8', newline='') as stream:
        columns = ['symbol', 'trade_id', 'price', 'size', 'ts', 'event_time', 'bid', 'ask',
                   'bid_market_time', 'ask_market_time']
        writer = csv.DictWriter(stream, fieldnames=columns)
        writer.writeheader()
        for tick in modes['historical']:
            writer.writerow(dict(symbol=tick.symbol, trade_id=tick.trade_id, price=tick.price,
                                 size=tick.size, ts=tick.ingest_time, event_time=tick.event_time,
                                 bid=tick.bid, ask=tick.ask, bid_market_time=tick.bid_time,
                                 ask_market_time=tick.ask_time))
    (output / 'symbols.txt').write_text(manifest['symbol'] + '\n', encoding='utf-8')
    for mode, data in report['modes'].items():
        print(mode, 'quotes=', data['quotes'])
        for profile, data in data['profiles'].items():
            print(' ', profile, data['counts'])
    return report


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('export_dir', type=Path)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--tz', default='Asia/Shanghai')
    args = parser.parse_args()
    audit(args.export_dir, args.output, args.tz)
