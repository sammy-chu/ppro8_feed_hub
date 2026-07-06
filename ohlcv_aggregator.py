from dataclasses import dataclass
from datetime import datetime, timezone

@dataclass
class Bar1m:
    symbol: str
    bucket: datetime
    open_price: float = 0.0
    high_price: float = 0.0
    low_price: float = float('inf')
    close_price: float = 0.0
    volume: int = 0
    trade_count: int = 0
    total_pv: float = 0.0

    @property
    def vwap(self) -> float:
        return self.total_pv / self.volume if self.volume > 0 else self.close_price

class OHLCVAggregator:
    def __init__(self):
        self._current_bars: dict[str, Bar1m] = {}

    def on_trade(self, symbol: str, price: float, size: int, ts: float) -> Bar1m | None:
        dt = datetime.fromtimestamp(ts, tz=timezone.utc)
        bucket = dt.replace(second=0, microsecond=0)
        bar = self._current_bars.get(symbol)

        if bar is None or bar.bucket != bucket:
            completed = bar if bar is not None and bar.bucket != bucket else None
            bar = Bar1m(symbol=symbol, bucket=bucket, open_price=price, high_price=price, low_price=price, close_price=price)
            self._current_bars[symbol] = bar
            if completed: return completed

        bar.high_price = max(bar.high_price, price)
        bar.low_price = min(bar.low_price, price)
        bar.close_price = price
        bar.volume += size
        bar.trade_count += 1
        bar.total_pv += price * size
        return None
