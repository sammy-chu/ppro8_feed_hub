"""Read-only historical priority. Never use historical values as today's volume."""
from datetime import datetime, timezone, timedelta, date
import math
import os
import json
from pathlib import Path
from recording_ipc import atomic_json

TABLES = {'BL': 'daily_summary', 'TR': 'daily_summary_tr'}


def load_history(symbols, cache_path, connect=None, today=None):
    today = today or datetime.now(timezone(timedelta(hours=8))).date()
    symbols = set(symbols)
    cached = {}
    try:
        cached = json.loads(Path(cache_path).read_text(encoding='utf-8'))
    except (OSError, ValueError):
        pass
    volumes, metadata, saved = {}, {}, {}
    conn = None
    connection_error = None
    try:
        if connect is None:
            import psycopg2
            connect = psycopg2.connect
        conn = connect(host=os.getenv('DB_HOST','localhost'), port=int(os.getenv('DB_PORT','5432')),
                       dbname=os.getenv('DB_NAME','ppro8_market_data'), user=os.getenv('DB_USER','postgres'),
                       password=os.getenv('DB_PASSWORD','postgres'), connect_timeout=3,
                       options='-c statement_timeout=3000')
        conn.set_session(readonly=True, autocommit=True)
    except Exception as exc:
        connection_error = type(exc).__name__
    try:
        for market, table in TABLES.items():
            allowed = sorted(s for s in symbols if s.endswith('.'+market))
            if not allowed:
                continue
            reference, rows, source, error = None, [], 'list_order', connection_error
            if conn is not None:
                try:
                    with conn.cursor() as cur:
                        cur.execute(f'SELECT MAX(trade_date) FROM market_data.{table} WHERE trade_date < %s AND symbol = ANY(%s) AND total_volume > 0', (today,allowed))
                        reference = cur.fetchone()[0]
                        if reference:
                            cur.execute(f'SELECT symbol,total_volume FROM market_data.{table} WHERE trade_date=%s AND symbol=ANY(%s)', (reference,allowed))
                            rows = cur.fetchall()
                            source = 'database'
                except Exception as exc:
                    error = type(exc).__name__
            if source != 'database':
                entry = cached.get(market,{})
                try:
                    ref = date.fromisoformat(entry['reference_date'])
                    if 0 < (today-ref).days <= 14:
                        reference, rows, source = ref, entry['volumes'].items(), 'cache'
                except (KeyError, TypeError, ValueError):
                    pass
            values = {}
            for symbol, value in rows:
                try:
                    value = float(value)
                    if symbol in symbols and math.isfinite(value) and value >= 0:
                        values[symbol] = value
                except (ValueError, TypeError, OverflowError):
                    continue
            volumes.update(values)
            ref = reference.isoformat() if reference else None
            metadata[market] = dict(reference_date=ref, source=source, covered=len(values), total=len(allowed),
                                    age_days=(today-reference).days if reference else None, error=error)
            if ref:
                saved[market] = dict(reference_date=ref, volumes=values)
    finally:
        if conn is not None:
            conn.close()
    if saved:
        try:
            atomic_json(cache_path,saved)
        except OSError:
            pass
    return volumes, metadata
