"""Bounded L1 evidence available at reception, selected by market time."""
from datetime import datetime, timedelta
import math
import threading
from zoneinfo import ZoneInfo


class QuoteHistory:
    def __init__(self, timezone='Asia/Shanghai', max_updates=256):
        self.zone = ZoneInfo(timezone)
        self.max_updates = max_updates
        self.sides = {}
        self.lock = threading.Lock()

    def event_time(self, market_time, received_time):
        if not market_time:
            raise ValueError('Missing MarketTime')
        local = datetime.fromtimestamp(received_time, self.zone)
        dt = datetime.fromisoformat(f'{local.date()}T{market_time}').replace(tzinfo=self.zone)
        return min((dt - timedelta(days=1), dt, dt + timedelta(days=1)),
                   key=lambda value: abs(value.timestamp() - received_time)).timestamp()

    def update(self, symbol, market_time, received_time, *, bid=None, ask=None):
        try:
            event = self.event_time(market_time, received_time)
        except (ValueError, TypeError, OverflowError):
            return
        with self.lock:
            for side, price in (('bid', bid), ('ask', ask)):
                if price is None or not math.isfinite(float(price)) or float(price) <= 0:
                    continue
                key = (symbol, side)
                # Publish immutable histories so TOS readers never see a partial update.
                rows = self.sides.get(key, ()) + ((event, received_time, price, market_time),)
                self.sides[key] = rows[-self.max_updates:]

    def asof(self, symbol, market_time, received_time):
        try:
            event = self.event_time(market_time, received_time)
        except (ValueError, TypeError, OverflowError):
            return {}
        result = {}
        # Read both sides under the update lock, then search the immutable snapshots.
        with self.lock:
            histories = [(side, self.sides.get((symbol, side), ())) for side in ('bid', 'ask')]
        for side, rows in histories:
            best = None
            for row in reversed(rows):
                if row[0] <= event and row[1] <= received_time and (best is None or row[:2] > best[:2]):
                    best = row
            if best is not None:
                result[side], result[side + '_market_time'] = best[2:]
        return result
