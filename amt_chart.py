"""Read recorded state only; do not reconstruct boundaries using future bars."""
from copy import deepcopy


def chart_payload(symbol, checkpoint):
    engine = checkpoint.get('engine', {}) if checkpoint else {}
    auction = engine.get('auction') or {}
    bars = deepcopy(auction.get('bars', []))
    events = deepcopy(auction.get('recent_events', []))
    segments = []
    history = auction.get('references', [])
    for i, item in enumerate(history):
        ref = item.get('reference')
        if ref:
            segments.append(dict(start=item['end'], end=history[i+1]['end'] if i+1<len(history) else item['end'], **ref))
    # Older checkpoints recorded event references, but not every reference change.
    for event in events:
        ref = event.get('reference')
        if ref and (not history or event['bar_end'] < history[0]['end']):
            segments.append(dict(start=ref['frozen_at'], end=event['bar_end'], **ref))
    ref = auction.get('reference')
    if ref and bars and not history:
        segments.append(dict(start=ref['frozen_at'], end=bars[-1]['end'], **ref))
    return dict(symbol=symbol, bars=bars, events=events, reference_segments=segments,
                reference=deepcopy(ref), phase=auction.get('phase'),
                checkpoint_cursor=engine.get('cursor'), reference_history_complete=bool(history and bars and history[0]['end']<=bars[0]['end']),
                source='postgresql_checkpoint', provisional=False)
