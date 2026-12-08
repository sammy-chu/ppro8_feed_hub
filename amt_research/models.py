import hashlib
import json
from datetime import datetime
from zoneinfo import ZoneInfo

HORIZONS = (60, 180, 300, 600, 900, 1800, 3600)
VERSION = 'm4.1'
EVENT_TYPES = {'balance','imbalance_up','imbalance_down','acceptance_up','acceptance_down',
               'failed_breakout_up','failed_breakout_down','rejection_up','rejection_down','poc_migration','research_control'}


def direction(event):
    kind=event['type']
    if kind=='poc_migration':
        return (event['after']>event['before'])-(event['after']<event['before'])
    sign=1 if kind.endswith('_up') else -1 if kind.endswith('_down') else 0
    return -sign if kind.startswith(('failed_breakout','rejection')) else sign


def session(ts):
    dt=datetime.fromtimestamp(ts,ZoneInfo('America/New_York'))
    minute=dt.hour*60+dt.minute
    return ('premarket' if 240<=minute<570 else 'rth' if 570<=minute<960 else
            'afterhours' if 960<=minute<1200 else 'overnight'),str(dt.date())


def freeze(event, snapshot, confirmed_at, reference_profile=None):
    """Detach all features; never enrich a historical event from a later snapshot."""
    from copy import deepcopy
    features=deepcopy(snapshot)
    state=features.get('market_state',{})
    state.pop('recent_events',None)
    state.pop('last_event',None)
    price=features.get('last_price')
    ref=event.get('reference') or {}
    attempt=state.get('attempt') or {}
    signature=hashlib.sha256(json.dumps(state.get('parameters',{}),sort_keys=True).encode()).hexdigest()[:12]
    parent=event.get('auction_key') or (f"{ref.get('frozen_at')}:{attempt.get('at')}:{attempt.get('direction')}:{signature}" if attempt else None)
    return dict(version=VERSION,feature_version='amt-features-1',detector_version=f'auction-1:{signature}',
        event_time=event['observed_at'],confirmed_at=confirmed_at,event_price=price,
        feature_asof=snapshot['observed_at'],feature_snapshot=features,
        data_quality=deepcopy(snapshot.get('quality',{})),reference_profile=deepcopy(reference_profile),
        reference_range=deepcopy(ref) if 'high' in ref else None,parent_event_id=parent,
        source_cursor=snapshot['cursor'],direction=direction(event))
