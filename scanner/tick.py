"""Tick parsing helpers for ppro8:tos:{symbol} Redis Stream records."""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Mapping


BUY_VALUES = {"BUY", "B", "ASK", "A", "UP", "1", "+"}
SELL_VALUES = {"SELL", "S", "BID", "DOWN", "-1", "-"}


@dataclass(frozen=True, slots=True)
class Tick:
    symbol: str
    stream_id: str
    ts: float
    price: float
    size: int
    side: str = "UNKNOWN"
    market_time: str | None = None
    condition: str | None = None
    tick: str | None = None
    mmid: str | None = None


def _get(fields: Mapping[str, object], name: str, default: object = None) -> object:
    if name in fields:
        return fields[name]
    raw_name = name.encode()
    return fields.get(raw_name, default)


def _to_float(value: object, default: float = 0.0) -> float:
    try:
        if value is None or value == "":
            return default
        return float(value)
    except (TypeError, ValueError):
        return default


def _to_int(value: object, default: int = 0) -> int:
    try:
        if value is None or value == "":
            return default
        return int(float(value))
    except (TypeError, ValueError):
        return default


def normalize_side(value: object) -> str:
    side = str(value or "").strip().upper()
    if side in BUY_VALUES:
        return "BUY"
    if side in SELL_VALUES:
        return "SELL"
    return "UNKNOWN"


def parse_tick(symbol: str, stream_id: str, fields: Mapping[str, object]) -> Tick | None:
    price = _to_float(_get(fields, "price"))
    size = _to_int(_get(fields, "size"))
    if price <= 0 or size <= 0:
        return None

    ts = _to_float(_get(fields, "ts"), default=time.time())
    if ts <= 0:
        ts = time.time()

    return Tick(
        symbol=symbol,
        stream_id=stream_id,
        ts=ts,
        price=price,
        size=size,
        side=normalize_side(_get(fields, "side")),
        market_time=str(_get(fields, "market_time", "") or "") or None,
        condition=str(_get(fields, "condition", "") or "") or None,
        tick=str(_get(fields, "tick", "") or "") or None,
        mmid=str(_get(fields, "mmid", "") or "") or None,
    )

