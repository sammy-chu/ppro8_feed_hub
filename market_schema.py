"""Startup DDL shared by BL writers and the minute indicator calculator."""

from pathlib import Path


def ensure_market_tables(conn, *, daily_suffix="", minute_bars=False,
                         minute_indicators=False):
    """Create missing tables without clearing data; serialize concurrent startup DDL."""
    # Quote the derived market suffix as part of the table identifier.
    daily_name = ('daily_summary' + daily_suffix).replace('"', '""')
    statements = [
        "SELECT pg_advisory_xact_lock(1738202601)",
        "CREATE SCHEMA IF NOT EXISTS market_data",
        f'''CREATE TABLE IF NOT EXISTS market_data."{daily_name}" (
            symbol TEXT NOT NULL,
            trade_date DATE NOT NULL,
            open_price NUMERIC,
            high_price NUMERIC,
            low_price NUMERIC,
            close_price NUMERIC,
            total_volume NUMERIC,
            update_time TIMESTAMP DEFAULT (NOW() AT TIME ZONE 'UTC'),
            PRIMARY KEY (symbol, trade_date)
        )''',
    ]
    if minute_bars:
        statements.append('''CREATE TABLE IF NOT EXISTS market_data.minute_bars (
            symbol TEXT NOT NULL,
            trade_date DATE NOT NULL,
            bar_time TIMESTAMP NOT NULL,
            open NUMERIC, high NUMERIC, low NUMERIC, close NUMERIC,
            volume NUMERIC, trade_count BIGINT, vwap NUMERIC,
            synthetic BOOLEAN DEFAULT FALSE,
            PRIMARY KEY (symbol, trade_date, bar_time)
        ) PARTITION BY RANGE (trade_date)''')
    if minute_indicators:
        statements.append(Path(__file__).with_name(
            'minute_indicators_schema.sql').read_text(encoding='utf-8'))
    try:
        with conn.cursor() as cur:
            # One batch also keeps the transaction-scoped lock for autocommit connections.
            cur.execute(';\n'.join(statements))
        conn.commit()
    except Exception:
        conn.rollback()
        raise
