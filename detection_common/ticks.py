from dataclasses import dataclass, asdict
from datetime import datetime, timedelta
from decimal import Decimal
import math
from zoneinfo import ZoneInfo


@dataclass(frozen=True)
class Tick:
    symbol: str
    trade_id: str
    event_time: float
    ingest_time: float
    price: str
    size: int
    trade_date: str
    bid: str = ''
    ask: str = ''
    side: str = ''
    side_source: str = 'unknown'
    time_source: str = 'market_time'
    quote_source: str = 'missing'
    bid_time: str = ''
    ask_time: str = ''

    def dump(self):
        return asdict(self)

    def inside_spread(self):
        if self.quote_source == 'missing' or not self.bid or not self.ask:
            return False
        return Decimal('0') < Decimal(self.bid) <= Decimal(self.price) <= Decimal(self.ask)


def normalize(symbol, trade_id, fields, tz='Asia/Shanghai', trade_date=None):
    price = Decimal(str(fields['price']))
    size = Decimal(str(fields['size']))
    ingest = float(fields.get('ingest_time') or fields.get('ts') or 0)
    if not price.is_finite() or price <= 0 or not size.is_finite() or size <= 0 or size != int(size):
        raise ValueError('Invalid price/size')
    if not math.isfinite(ingest) or ingest <= 0:
        raise ValueError('Missing valid ingest_time/ts')
    zone = ZoneInfo(tz)
    local = datetime.fromtimestamp(ingest, zone)
    day = trade_date or fields.get('trade_date') or local.date().isoformat()
    market = str(fields.get('market_time') or '').strip()
    if fields.get('event_time'):
        raw = str(fields['event_time'])
        try:
            event = float(raw)
        except ValueError:
            dt = datetime.fromisoformat(raw)
            event = (dt if dt.tzinfo else dt.replace(tzinfo=zone)).timestamp()
        source = 'event_time'
    elif market:
        dt = datetime.fromisoformat(f'{day}T{market}').replace(tzinfo=zone)
        if not trade_date and not fields.get('trade_date'):
            dt = min((dt-timedelta(days=1), dt, dt+timedelta(days=1)),
                     key=lambda value: abs(value.timestamp()-ingest))
        event, source = dt.timestamp(), 'market_time'
    else:
        raise ValueError('Missing market_time/event_time; receive time cannot prove millisecond clusters')
    if not math.isfinite(event):
        raise ValueError('Invalid event time')
    def quote(key):
        value = Decimal(str(fields.get(key) or 0))
        return str(value) if value.is_finite() and value > 0 else ''
    bid, ask = quote('bid'), quote('ask')
    bid_time = str(fields.get('bid_market_time') or fields.get('quote_time') or '')
    ask_time = str(fields.get('ask_market_time') or fields.get('quote_time') or '')
    quote_source = 'missing'
    if bid and ask and bid_time and ask_time:
        try:
            def quote_event(raw):
                if 'T' in raw or ' ' in raw:
                    dt = datetime.fromisoformat(raw)
                    return (dt if dt.tzinfo else dt.replace(tzinfo=zone)).timestamp()
                date = datetime.fromtimestamp(event,zone).date().isoformat()
                dt = datetime.fromisoformat(f'{date}T{raw}').replace(tzinfo=zone)
                return min((dt-timedelta(days=1),dt,dt+timedelta(days=1)),
                           key=lambda value:abs(value.timestamp()-event)).timestamp()
            # A quote from after the trade, or an old carried-forward quote, is insufficient evidence.
            if all(0 <= event-quote_event(raw) <= 3 for raw in (bid_time,ask_time)):
                quote_source = 'per_tick_l1_market_time'
        except ValueError:
            pass
    return Tick(symbol, str(trade_id), event, ingest, str(price), int(size),
                datetime.fromtimestamp(event, zone).date().isoformat(), bid, ask,
                str(fields.get('side') or ''), str(fields.get('side_source') or
                ('feed' if fields.get('side') else 'unknown')), source, quote_source,bid_time,ask_time)
