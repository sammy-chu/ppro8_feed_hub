"""In-memory sliding-window state for per-symbol tick momentum."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field

from .tick import Tick


@dataclass(frozen=True, slots=True)
class WindowMetrics:
    symbol: str
    window_sec: int
    last_price: float
    first_price: float
    pct_change: float
    price_velocity: float
    tick_count: int
    tick_rate: float
    volume: int
    volume_rate: float
    buy_ratio: float
    sell_ratio: float
    vwap: float


@dataclass
class WindowState:
    window_sec: int
    ticks: deque[Tick] = field(default_factory=deque)
    volume: int = 0
    buy_volume: int = 0
    sell_volume: int = 0
    turnover: float = 0.0

    def add_tick(self, tick: Tick) -> None:
        self.ticks.append(tick)
        self.volume += tick.size
        self.turnover += tick.price * tick.size
        if tick.side == "BUY":
            self.buy_volume += tick.size
        elif tick.side == "SELL":
            self.sell_volume += tick.size
        self.evict_expired(tick.ts)

    def evict_expired(self, now_ts: float) -> None:
        cutoff = now_ts - self.window_sec
        while self.ticks and self.ticks[0].ts < cutoff:
            old = self.ticks.popleft()
            self.volume -= old.size
            self.turnover -= old.price * old.size
            if old.side == "BUY":
                self.buy_volume -= old.size
            elif old.side == "SELL":
                self.sell_volume -= old.size

    def metrics(self, symbol: str) -> WindowMetrics | None:
        if not self.ticks:
            return None

        first = self.ticks[0]
        last = self.ticks[-1]
        if first.price <= 0:
            return None

        tick_count = len(self.ticks)
        pct_change = ((last.price - first.price) / first.price) * 100.0
        price_velocity = pct_change / self.window_sec
        tick_rate = tick_count / self.window_sec
        volume_rate = self.volume / self.window_sec
        buy_ratio = self.buy_volume / self.volume if self.volume > 0 else 0.0
        sell_ratio = self.sell_volume / self.volume if self.volume > 0 else 0.0
        vwap = self.turnover / self.volume if self.volume > 0 else last.price

        return WindowMetrics(
            symbol=symbol,
            window_sec=self.window_sec,
            last_price=last.price,
            first_price=first.price,
            pct_change=pct_change,
            price_velocity=price_velocity,
            tick_count=tick_count,
            tick_rate=tick_rate,
            volume=self.volume,
            volume_rate=volume_rate,
            buy_ratio=buy_ratio,
            sell_ratio=sell_ratio,
            vwap=vwap,
        )


@dataclass
class SymbolState:
    symbol: str
    windows: dict[int, WindowState]
    last_stream_id: str = "$"
    last_tick: Tick | None = None
    last_signal_by_window: dict[int, str] = field(default_factory=dict)

    @classmethod
    def create(cls, symbol: str, windows: tuple[int, ...]) -> "SymbolState":
        return cls(
            symbol=symbol,
            windows={window: WindowState(window) for window in windows},
            last_signal_by_window={window: "NONE" for window in windows},
        )

    def update(self, tick: Tick) -> list[WindowMetrics]:
        self.last_tick = tick
        self.last_stream_id = tick.stream_id
        results: list[WindowMetrics] = []
        for window in self.windows.values():
            window.add_tick(tick)
            metrics = window.metrics(self.symbol)
            if metrics is not None:
                results.append(metrics)
        return results

