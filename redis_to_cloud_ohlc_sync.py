#!/usr/bin/env python3
"""
Sync live OHLC snapshots from local Redis to Aliyun RDS.

Data source:
  ppro8_feed_hub.py -> Redis keys:
    - ppro8:hub:symbols
    - ppro8:hub:heartbeat
    - ppro8:lv1:{symbol}

Cloud writes:
  - market_data.ohlc_snapshot
  - market_data.last_price

Required dependencies:
  pip install redis psycopg2-binary
"""

from __future__ import annotations

import argparse
import datetime as dt
import os
import signal
import sys
import time
from typing import Any

try:
    import redis
except ImportError:
    print("Missing dependency: pip install redis", file=sys.stderr)
    sys.exit(1)

try:
    import psycopg2
    import psycopg2.extras
except ImportError:
    print("Missing dependency: pip install psycopg2-binary", file=sys.stderr)
    sys.exit(1)


DEFAULT_SCHEMA = "market_data"
running = True

# Edit this section before running. Environment variables with the same names
# still override these values.
REDIS_CONFIG = {
    "host": "127.0.0.1",
    "port": 6379,
    "db": 0,
    "password": "",
    "key_prefix": "ppro8",
}

CLOUD_DB_CONFIG = {
    # Use the writable RDS endpoint. Avoid the "ro" endpoint for this writer.
    "host": "pgm-2ze57r03k2ws6rp8.pg.rds.aliyuncs.com",
    "port": 5432,
    "dbname": "ppro8_market_data",
    "user": "kapp_user",
    "password": "G7#kP2$qL9@",
}


def env(name: str, default: str | None = None) -> str | None:
    value = os.getenv(name)
    if value is None or value == "":
        return default
    return value


def qname(schema: str, table: str) -> str:
    return f'"{schema}"."{table}"'


def get_redis_config() -> dict[str, Any]:
    return {
        "host": env("REDIS_HOST", str(REDIS_CONFIG["host"])),
        "port": int(env("REDIS_PORT", str(REDIS_CONFIG["port"])) or "6379"),
        "db": int(env("REDIS_DB", str(REDIS_CONFIG["db"])) or "0"),
        "password": env("REDIS_PASSWORD", str(REDIS_CONFIG.get("password") or "")) or None,
        "decode_responses": True,
    }


def get_cloud_config() -> dict[str, Any]:
    return {
        "host": env("CLOUD_DB_HOST", str(CLOUD_DB_CONFIG["host"])),
        "port": int(env("CLOUD_DB_PORT", str(CLOUD_DB_CONFIG["port"])) or "5432"),
        "dbname": env("CLOUD_DB_NAME", str(CLOUD_DB_CONFIG["dbname"])),
        "user": env("CLOUD_DB_USER", str(CLOUD_DB_CONFIG["user"])),
        "password": env("CLOUD_DB_PASSWORD", str(CLOUD_DB_CONFIG["password"])),
        "connect_timeout": int(env("CLOUD_DB_CONNECT_TIMEOUT", "10") or "10"),
        "options": f"-c search_path={env('DB_SCHEMA', DEFAULT_SCHEMA)}",
    }


def connect_cloud():
    conn = psycopg2.connect(**get_cloud_config())
    conn.autocommit = False
    return conn


def ensure_cloud_tables(conn, schema: str) -> None:
    with conn.cursor() as cur:
        cur.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
        cur.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {qname(schema, 'ohlc_snapshot')} (
                symbol VARCHAR(30) PRIMARY KEY,
                open_price NUMERIC(20, 8),
                high_price NUMERIC(20, 8),
                low_price NUMERIC(20, 8),
                last_price NUMERIC(20, 8),
                prev_close NUMERIC(20, 8),
                volume BIGINT,
                change_pct NUMERIC(10, 4),
                change_amt NUMERIC(20, 8),
                tick VARCHAR(5) DEFAULT '',
                currency VARCHAR(10) DEFAULT '',
                instrument_state VARCHAR(50) DEFAULT '',
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                trade_date DATE NOT NULL DEFAULT CURRENT_DATE
            )
            """
        )
        cur.execute(
            f"""
            CREATE UNIQUE INDEX IF NOT EXISTS idx_ohlc_snapshot_symbol_unique
            ON {qname(schema, 'ohlc_snapshot')} (symbol)
            """
        )
        cur.execute(
            f"""
            CREATE INDEX IF NOT EXISTS idx_ohlc_snapshot_updated_at
            ON {qname(schema, 'ohlc_snapshot')} (updated_at DESC)
            """
        )
        cur.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {qname(schema, 'last_price')} (
                symbol TEXT PRIMARY KEY,
                price NUMERIC(12, 4),
                received_at TIMESTAMPTZ,
                updated_at TIMESTAMPTZ DEFAULT NOW()
            )
            """
        )
    conn.commit()


def to_float(value: Any) -> float | None:
    try:
        if value in (None, "", "0"):
            return None
        return float(value)
    except (TypeError, ValueError):
        return None


def to_int(value: Any) -> int | None:
    try:
        if value in (None, ""):
            return None
        return int(float(value))
    except (TypeError, ValueError):
        return None


def parse_lv1(symbol: str, raw: dict[str, str], stale_secs: float) -> dict[str, Any] | None:
    if not raw:
        return None

    try:
        ts = float(raw.get("ts", 0) or 0)
    except (TypeError, ValueError):
        ts = 0

    if ts <= 0 or time.time() - ts > stale_secs:
        return None

    open_price = to_float(raw.get("open"))
    high_price = to_float(raw.get("high"))
    low_price = to_float(raw.get("low"))
    last_price = to_float(raw.get("last"))
    prev_close = to_float(raw.get("close"))
    volume = to_int(raw.get("volume"))

    change_amt = None
    change_pct = None
    if last_price is not None and prev_close and prev_close > 0:
        change_amt = last_price - prev_close
        change_pct = change_amt / prev_close * 100

    if not volume or volume <= 0:
        return None

    return {
        "symbol": symbol,
        "open_price": open_price,
        "high_price": high_price,
        "low_price": low_price,
        "last_price": last_price,
        "prev_close": prev_close,
        "volume": volume,
        "change_pct": change_pct,
        "change_amt": change_amt,
        "tick": "",
        "currency": "",
        "instrument_state": "",
        "updated_at": dt.datetime.now(dt.timezone.utc),
        "trade_date": dt.date.today(),
    }


def read_symbols(r: redis.Redis, key_prefix: str, symbol_file: str | None) -> list[str]:
    symbols = sorted(r.smembers(f"{key_prefix}:hub:symbols"))
    if symbols:
        return symbols

    if not symbol_file:
        return []

    result: list[str] = []
    with open(symbol_file, "r", encoding="utf-8") as fh:
        for line in fh:
            sym = line.strip().split(",")[0].strip()
            if sym and not sym.startswith("#"):
                result.append(sym)
    return sorted(set(result))


def fetch_snapshots(r: redis.Redis, symbols: list[str], key_prefix: str, stale_secs: float) -> list[dict[str, Any]]:
    if not symbols:
        return []

    pipe = r.pipeline(transaction=False)
    for symbol in symbols:
        pipe.hgetall(f"{key_prefix}:lv1:{symbol}")
    raws = pipe.execute()

    rows = []
    for symbol, raw in zip(symbols, raws):
        row = parse_lv1(symbol, raw, stale_secs)
        if row:
            rows.append(row)
    return rows


def upsert_ohlc(conn, schema: str, rows: list[dict[str, Any]], page_size: int) -> int:
    if not rows:
        return 0

    values = [
        (
            r["symbol"], r["open_price"], r["high_price"], r["low_price"],
            r["last_price"], r["prev_close"], r["volume"], r["change_pct"],
            r["change_amt"], r["tick"], r["currency"], r["instrument_state"],
            r["updated_at"], r["trade_date"],
        )
        for r in rows
    ]
    with conn.cursor() as cur:
        psycopg2.extras.execute_values(
            cur,
            f"""
            INSERT INTO {qname(schema, 'ohlc_snapshot')} (
                symbol, open_price, high_price, low_price, last_price,
                prev_close, volume, change_pct, change_amt, tick, currency,
                instrument_state, updated_at, trade_date
            ) VALUES %s
            ON CONFLICT (symbol) DO UPDATE SET
                open_price = EXCLUDED.open_price,
                high_price = EXCLUDED.high_price,
                low_price = EXCLUDED.low_price,
                last_price = EXCLUDED.last_price,
                prev_close = EXCLUDED.prev_close,
                volume = EXCLUDED.volume,
                change_pct = EXCLUDED.change_pct,
                change_amt = EXCLUDED.change_amt,
                tick = EXCLUDED.tick,
                currency = EXCLUDED.currency,
                instrument_state = EXCLUDED.instrument_state,
                updated_at = EXCLUDED.updated_at,
                trade_date = EXCLUDED.trade_date
            """,
            values,
            page_size=page_size,
        )
    return len(values)


def upsert_last_price(conn, schema: str, rows: list[dict[str, Any]], page_size: int) -> int:
    values = [
        (r["symbol"], r["last_price"], r["updated_at"], r["updated_at"])
        for r in rows
        if r["last_price"] is not None and r["last_price"] > 0
    ]
    if not values:
        return 0

    with conn.cursor() as cur:
        psycopg2.extras.execute_values(
            cur,
            f"""
            INSERT INTO {qname(schema, 'last_price')} (
                symbol, price, received_at, updated_at
            ) VALUES %s
            ON CONFLICT (symbol) DO UPDATE SET
                price = EXCLUDED.price,
                received_at = EXCLUDED.received_at,
                updated_at = EXCLUDED.updated_at
            """,
            values,
            page_size=page_size,
        )
    return len(values)


def check_hub_alive(r: redis.Redis, key_prefix: str, stale_secs: float) -> bool:
    try:
        heartbeat = r.get(f"{key_prefix}:hub:heartbeat")
        return heartbeat is not None and time.time() - float(heartbeat) < stale_secs
    except Exception:
        return False


def sync_once(r: redis.Redis, conn, args) -> dict[str, int | bool]:
    symbols = read_symbols(r, args.key_prefix, args.file)
    rows = fetch_snapshots(r, symbols, args.key_prefix, args.stale_secs)
    ohlc_count = upsert_ohlc(conn, args.schema, rows, args.batch_size)
    last_price_count = upsert_last_price(conn, args.schema, rows, args.batch_size)
    conn.commit()
    return {
        "hub_alive": check_hub_alive(r, args.key_prefix, args.stale_secs),
        "symbols": len(symbols),
        "valid_snapshots": len(rows),
        "ohlc_snapshot": ohlc_count,
        "last_price": last_price_count,
    }


def handle_signal(_signum, _frame) -> None:
    global running
    running = False


def main() -> int:
    parser = argparse.ArgumentParser(description="Sync local Redis OHLC snapshots to Aliyun RDS")
    parser.add_argument("--file", default=None, help="fallback symbol file if Redis symbol set is empty")
    parser.add_argument("--interval", type=float, default=5.0)
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--schema", default=env("DB_SCHEMA", DEFAULT_SCHEMA))
    parser.add_argument("--key-prefix", default=env("REDIS_KEY_PREFIX", str(REDIS_CONFIG["key_prefix"])))
    parser.add_argument("--stale-secs", type=float, default=120.0)
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--no-ensure-cloud", action="store_true")
    args = parser.parse_args()

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    redis_config = get_redis_config()
    r = redis.Redis(**redis_config)

    print(f"[start] redis={redis_config['host']}:{redis_config['port']}/{redis_config['db']} prefix={args.key_prefix}")
    cloud = get_cloud_config()
    print(f"[start] cloud={cloud['host']}:{cloud['port']}/{cloud['dbname']} schema={args.schema}")

    while running:
        started = time.monotonic()
        try:
            r.ping()
            with connect_cloud() as conn:
                if not args.no_ensure_cloud:
                    ensure_cloud_tables(conn, args.schema)
                counts = sync_once(r, conn, args)

            elapsed = time.monotonic() - started
            now = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            print(
                f"[{now}] hub_alive={counts['hub_alive']} "
                f"symbols={counts['symbols']} valid={counts['valid_snapshots']} "
                f"ohlc={counts['ohlc_snapshot']} last_price={counts['last_price']} "
                f"elapsed={elapsed:.2f}s"
            )
        except Exception as exc:
            now = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            print(f"[{now}] sync failed: {exc}", file=sys.stderr)

        if args.once:
            break

        slept = 0.0
        while running and slept < args.interval:
            step = min(0.5, args.interval - slept)
            time.sleep(step)
            slept += step

    print("[stop] redis_to_cloud_ohlc_sync stopped")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
