"""Redis reader for ppro8_feed_hub.py TOS streams."""

from __future__ import annotations

import time
from collections.abc import Iterable

try:
    import redis
except ImportError as exc:  # pragma: no cover
    raise SystemExit("Missing dependency: pip install redis") from exc

from .config import ScannerConfig
from .state import SymbolState
from .tick import Tick, parse_tick


class RedisReader:
    def __init__(self, config: ScannerConfig):
        self.config = config
        self.redis = redis.Redis(
            host=config.redis_host,
            port=config.redis_port,
            db=config.redis_db,
            password=config.redis_password,
            decode_responses=True,
            socket_timeout=2.0,
            socket_connect_timeout=2.0,
        )

    @property
    def symbols_key(self) -> str:
        return f"{self.config.key_prefix}:hub:symbols"

    @property
    def heartbeat_key(self) -> str:
        return f"{self.config.key_prefix}:hub:heartbeat"

    def stream_key(self, symbol: str) -> str:
        return f"{self.config.key_prefix}:tos:{symbol}"

    def read_symbols(self) -> set[str]:
        raw_symbols = self.redis.smembers(self.symbols_key)
        return {str(symbol).strip().upper() for symbol in raw_symbols if str(symbol).strip()}

    def latest_stream_ids(self, symbols: Iterable[str]) -> dict[str, str]:
        symbol_list = list(symbols)
        if not symbol_list:
            return {}

        pipe = self.redis.pipeline(transaction=False)
        for symbol in symbol_list:
            pipe.xrevrange(self.stream_key(symbol), max="+", min="-", count=1)

        latest: dict[str, str] = {}
        for symbol, entries in zip(symbol_list, pipe.execute(), strict=False):
            if entries:
                latest[symbol] = entries[0][0]
            else:
                latest[symbol] = "0-0"
        return latest

    def heartbeat_age_sec(self) -> float | None:
        value = self.redis.get(self.heartbeat_key)
        if value is None:
            return None
        try:
            return max(0.0, time.time() - float(value))
        except ValueError:
            return None

    def is_hub_alive(self) -> bool:
        age = self.heartbeat_age_sec()
        return age is not None and age <= self.config.heartbeat_timeout_sec

    def read_ticks(self, states: dict[str, SymbolState]) -> list[Tick]:
        ticks: list[Tick] = []
        symbols = sorted(states)
        for batch in _chunks(symbols, self.config.xread_batch_size):
            streams = {
                self.stream_key(symbol): states[symbol].last_stream_id
                for symbol in batch
            }
            if not streams:
                continue

            try:
                response = self.redis.xread(
                    streams=streams,
                    count=self.config.xread_count,
                )
            except redis.ResponseError as exc:
                print(f"[WARN] Redis XREAD failed: {exc}")
                continue
            except redis.RedisError as exc:
                print(f"[WARN] Redis connection error: {exc}")
                time.sleep(1.0)
                continue

            for key, entries in response:
                symbol = key.rsplit(":", 1)[-1].upper()
                state = states.get(symbol)
                if state is None:
                    continue
                for stream_id, fields in entries:
                    state.last_stream_id = stream_id
                    tick = parse_tick(symbol, stream_id, fields)
                    if tick is not None:
                        ticks.append(tick)
        return ticks


def _chunks(items: list[str], size: int) -> Iterable[list[str]]:
    for index in range(0, len(items), size):
        yield items[index:index + size]
