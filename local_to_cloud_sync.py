#!/usr/bin/env python3
"""
Sync lightweight Ranking data from the local PostgreSQL database to Aliyun RDS.

This program is intentionally separate from ohlc_writer_hub.py so a cloud
network/RDS failure cannot slow down or break the local market data writer.

Tables synced:
  - market_data.ohlc_snapshot
  - market_data.last_price
  - market_data.daily_summary

Required dependency:
  pip install psycopg2-binary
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
    import psycopg2
    import psycopg2.extras
except ImportError:
    print("Missing dependency: pip install psycopg2-binary", file=sys.stderr)
    sys.exit(1)


DEFAULT_SCHEMA = "market_data"
running = True

# Edit this section if you prefer keeping database settings in this file.
# Environment variables still override these values, so you can switch between
# hardcoded local settings and one-off shell settings without editing again.
LOCAL_DB_CONFIG = {
    "host": "127.0.0.1",
    "port": 5432,
    "dbname": "ppro8_market_data",
    "user": "postgres",
    "password": "postgres",
}

CLOUD_DB_CONFIG = {
    # Use the writable RDS endpoint. Avoid the "ro" endpoint for this sync.
    "host": "pgm-2ze57r03k2ws6rp8ro.pg.rds.aliyuncs.com",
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


def db_config(prefix: str, defaults: dict[str, Any], *, require_host: bool = False) -> dict[str, Any]:
    host = env(f"{prefix}_DB_HOST", str(defaults.get("host", "")))
    if require_host and not host:
        raise RuntimeError(f"{prefix}_DB_HOST is required")

    return {
        "host": host or "127.0.0.1",
        "port": int(env(f"{prefix}_DB_PORT", str(defaults.get("port", 5432))) or "5432"),
        "dbname": env(f"{prefix}_DB_NAME", str(defaults.get("dbname", "ppro8_market_data"))),
        "user": env(f"{prefix}_DB_USER", str(defaults.get("user", "postgres"))),
        "password": env(f"{prefix}_DB_PASSWORD", str(defaults.get("password", ""))),
        "connect_timeout": int(env(f"{prefix}_DB_CONNECT_TIMEOUT", "10") or "10"),
        "options": f"-c search_path={env('DB_SCHEMA', DEFAULT_SCHEMA)}",
    }


def connect(config: dict[str, Any], *, readonly: bool = False):
    conn = psycopg2.connect(**config)
    conn.autocommit = False
    if readonly:
        conn.set_session(readonly=True)
    return conn


def qname(schema: str, table: str) -> str:
    return f'"{schema}"."{table}"'


def table_exists(conn, schema: str, table: str) -> bool:
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s)", (f"{schema}.{table}",))
        return cur.fetchone()[0] is not None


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

        cur.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {qname(schema, 'daily_summary')} (
                symbol TEXT NOT NULL,
                trade_date DATE NOT NULL,
                open_price NUMERIC,
                close_price NUMERIC,
                high_price NUMERIC,
                low_price NUMERIC,
                total_volume NUMERIC,
                PRIMARY KEY (symbol, trade_date)
            )
            """
        )
    conn.commit()


def fetch_ohlc(conn, schema: str) -> list[dict[str, Any]]:
    if not table_exists(conn, schema, "ohlc_snapshot"):
        return []
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(
            f"""
            SELECT symbol, open_price, high_price, low_price, last_price,
                   prev_close, volume, change_pct, change_amt, tick, currency,
                   instrument_state, updated_at, trade_date
            FROM {qname(schema, 'ohlc_snapshot')}
            WHERE symbol IS NOT NULL
            """
        )
        return list(cur.fetchall())


def upsert_ohlc(conn, schema: str, rows: list[dict[str, Any]], page_size: int) -> int:
    if not rows:
        return 0
    values = [
        (
            r["symbol"], r.get("open_price"), r.get("high_price"), r.get("low_price"),
            r.get("last_price"), r.get("prev_close"), r.get("volume"),
            r.get("change_pct"), r.get("change_amt"), r.get("tick") or "",
            r.get("currency") or "", r.get("instrument_state") or "",
            r.get("updated_at"), r.get("trade_date"),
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


def fetch_last_price(conn, schema: str) -> list[dict[str, Any]]:
    if not table_exists(conn, schema, "last_price"):
        return []
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(
            f"""
            SELECT symbol, price, received_at, updated_at
            FROM {qname(schema, 'last_price')}
            WHERE symbol IS NOT NULL
            """
        )
        return list(cur.fetchall())


def upsert_last_price(conn, schema: str, rows: list[dict[str, Any]], page_size: int) -> int:
    if not rows:
        return 0
    values = [
        (r["symbol"], r.get("price"), r.get("received_at"), r.get("updated_at"))
        for r in rows
    ]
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
                updated_at = COALESCE(EXCLUDED.updated_at, NOW())
            """,
            values,
            page_size=page_size,
        )
    return len(values)


def fetch_daily_summary(conn, schema: str, lookback_days: int) -> list[dict[str, Any]]:
    if not table_exists(conn, schema, "daily_summary"):
        return []
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(
            f"""
            SELECT symbol, trade_date, open_price, close_price, high_price,
                   low_price, total_volume
            FROM {qname(schema, 'daily_summary')}
            WHERE trade_date >= CURRENT_DATE - %s::int
              AND symbol IS NOT NULL
            """,
            (lookback_days,),
        )
        return list(cur.fetchall())


def upsert_daily_summary(conn, schema: str, rows: list[dict[str, Any]], page_size: int) -> int:
    if not rows:
        return 0
    values = [
        (
            r["symbol"], r["trade_date"], r.get("open_price"), r.get("close_price"),
            r.get("high_price"), r.get("low_price"), r.get("total_volume"),
        )
        for r in rows
    ]
    with conn.cursor() as cur:
        psycopg2.extras.execute_values(
            cur,
            f"""
            INSERT INTO {qname(schema, 'daily_summary')} (
                symbol, trade_date, open_price, close_price, high_price,
                low_price, total_volume
            ) VALUES %s
            ON CONFLICT (symbol, trade_date) DO UPDATE SET
                open_price = EXCLUDED.open_price,
                close_price = EXCLUDED.close_price,
                high_price = EXCLUDED.high_price,
                low_price = EXCLUDED.low_price,
                total_volume = EXCLUDED.total_volume
            """,
            values,
            page_size=page_size,
        )
    return len(values)


def sync_once(local_conn, cloud_conn, args) -> dict[str, int]:
    schema = args.schema
    counts = {"ohlc_snapshot": 0, "last_price": 0, "daily_summary": 0}

    ohlc_rows = fetch_ohlc(local_conn, schema)
    counts["ohlc_snapshot"] = upsert_ohlc(cloud_conn, schema, ohlc_rows, args.batch_size)

    last_price_rows = fetch_last_price(local_conn, schema)
    counts["last_price"] = upsert_last_price(cloud_conn, schema, last_price_rows, args.batch_size)

    daily_rows = fetch_daily_summary(local_conn, schema, args.lookback_days)
    counts["daily_summary"] = upsert_daily_summary(cloud_conn, schema, daily_rows, args.batch_size)

    cloud_conn.commit()
    return counts


def handle_signal(_signum, _frame) -> None:
    global running
    running = False


def main() -> int:
    parser = argparse.ArgumentParser(description="Sync local Ranking tables to Aliyun RDS")
    parser.add_argument("--interval", type=float, default=5.0, help="sync interval seconds")
    parser.add_argument("--once", action="store_true", help="run one sync cycle and exit")
    parser.add_argument("--schema", default=env("DB_SCHEMA", DEFAULT_SCHEMA))
    parser.add_argument("--lookback-days", type=int, default=15)
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--no-ensure-cloud", action="store_true")
    args = parser.parse_args()

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    local_config = db_config("LOCAL", LOCAL_DB_CONFIG)
    cloud_config = db_config("CLOUD", CLOUD_DB_CONFIG, require_host=True)

    print(f"[start] local={local_config['host']}:{local_config['port']}/{local_config['dbname']}")
    print(f"[start] cloud={cloud_config['host']}:{cloud_config['port']}/{cloud_config['dbname']}")
    print(f"[start] schema={args.schema} interval={args.interval}s lookback_days={args.lookback_days}")

    while running:
        started = time.monotonic()
        try:
            with connect(local_config, readonly=True) as local_conn, connect(cloud_config) as cloud_conn:
                if not args.no_ensure_cloud:
                    ensure_cloud_tables(cloud_conn, args.schema)
                counts = sync_once(local_conn, cloud_conn, args)
                elapsed = time.monotonic() - started
                now = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                print(
                    f"[{now}] synced "
                    f"ohlc={counts['ohlc_snapshot']} "
                    f"last_price={counts['last_price']} "
                    f"daily_summary={counts['daily_summary']} "
                    f"elapsed={elapsed:.2f}s"
                )
        except Exception as exc:
            now = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            print(f"[{now}] sync failed: {exc}", file=sys.stderr)

        if args.once:
            break

        slept = 0.0
        while running and slept < args.interval:
            time.sleep(min(0.5, args.interval - slept))
            slept += 0.5

    print("[stop] local_to_cloud_sync stopped")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
