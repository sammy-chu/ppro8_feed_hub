"""Build a US stock master from TradingView classifications and local evidence.
No PPro8 requests. PostgreSQL persistence uses existing DB_* environment settings.
"""
import argparse
import csv
import hashlib
import json
import os
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid5, NAMESPACE_URL

ROOT = Path(__file__).resolve().parent
SUFFIX = {'NASDAQ': 'NQ', 'NYSE': 'NY', 'AMEX': 'AM'}
FIELDS = ['instrument_id', 'tradingview_ticker_id', 'symbol', 'company_name',
          'exchange', 'market', 'security_type', 'sector', 'industry',
          'ppro8_symbol', 'candidate_ppro8_symbol', 'mapping_status',
          'mapping_evidence', 'classification_version', 'observed_at']


def build(source, evidence_root=ROOT):
    raw = source.read_bytes()
    version = hashlib.sha256(raw).hexdigest()
    observed = datetime.now(timezone.utc).isoformat()
    known = set()
    for suffix in SUFFIX.values():
        path = evidence_root / 'headquarters_symbols' / f'{suffix}.txt'
        if path.exists():
            known.update(path.read_text(encoding='utf-8-sig').split())
    audit_path = evidence_root / 'logs' / 'suffix_verification.json'
    audit = json.loads(audit_path.read_text(encoding='utf-8')).get('results', {}) if audit_path.exists() else {}
    rows, seen = [], set()
    with source.open(encoding='utf-8-sig', newline='') as stream:
        reader = csv.DictReader(stream)
        required = {'ticker_id', 'name', 'description', 'exchange', 'sector', 'industry', 'type'}
        if not required.issubset(reader.fieldnames or []):
            raise ValueError('Classification CSV is missing required columns')
        for item in reader:
            ticker, symbol, exchange = (item[k].strip() for k in ('ticker_id', 'name', 'exchange'))
            if not symbol or ticker != f'{exchange}:{symbol}' or ticker in seen:
                raise ValueError(f'Duplicate or inconsistent ticker: {ticker}')
            seen.add(ticker)
            candidate = f'{symbol}.{SUFFIX[exchange]}' if exchange in SUFFIX else ''
            status, mapped, evidence = 'unresolved', '', 'unsupported_exchange'
            if candidate:
                status, evidence = 'inferred', 'exchange_suffix_rule'
                if candidate in known:
                    status, mapped, evidence = 'listed', candidate, 'headquarters_symbols'
                result = audit.get(symbol, {})
                if result.get('status') == 'conflict':
                    status, mapped, evidence = 'conflict', '', 'suffix_verification'
                elif result.get('status') == 'confirmed':
                    candidates = result.get('candidates', [])
                    if candidates == [candidate]:
                        status, mapped, evidence = 'confirmed', candidate, 'suffix_verification'
                    else:
                        status, mapped, evidence = 'conflict', '', 'audit_exchange_mismatch'
            rows.append(dict(zip(FIELDS, [
                str(uuid5(NAMESPACE_URL, 'ppro8-stock-master:' + ticker)), ticker,
                symbol, item['description'], exchange, 'US', item['type'],
                item['sector'], item['industry'], mapped, candidate, status,
                evidence, version, observed])))
    if not rows:
        raise ValueError('Empty classification input')
    return rows, version


def persist(rows, version):
    import psycopg2
    from psycopg2.extras import execute_values
    config = dict(host=os.getenv('DB_HOST', 'localhost'), port=os.getenv('DB_PORT', '5432'),
                  dbname=os.getenv('DB_NAME', 'ppro8_market_data'), user=os.getenv('DB_USER', 'postgres'),
                  password=os.getenv('DB_PASSWORD', 'postgres'), connect_timeout=5)
    with psycopg2.connect(**config) as conn:
        with conn.cursor() as cur:
            cur.execute('SELECT pg_advisory_xact_lock(1738202602)')
            cur.execute((ROOT / 'stock_master_schema.sql').read_text(encoding='utf-8'))
            columns = ','.join(FIELDS)
            updates = ','.join(f'{k}=EXCLUDED.{k}' for k in FIELDS if k not in ('instrument_id', 'tradingview_ticker_id'))
            execute_values(cur, f'INSERT INTO market_data.stock_master ({columns}) VALUES %s '
                           f'ON CONFLICT (tradingview_ticker_id) DO UPDATE SET {updates}',
                           [tuple(r[k] or None for k in FIELDS) for r in rows])
            execute_values(cur, 'INSERT INTO market_data.stock_master_snapshots '
                           '(classification_version,instrument_id,snapshot) VALUES %s ON CONFLICT DO NOTHING',
                           [(version, r['instrument_id'], json.dumps(r)) for r in rows])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', type=Path, default=ROOT / 'us_stock_classification.csv')
    parser.add_argument('--output', type=Path, default=ROOT / 'stock_master.csv')
    parser.add_argument('--apply', action='store_true', help='Persist to PostgreSQL')
    args = parser.parse_args()
    rows, version = build(args.source)
    # Publish only after a complete validated build.
    args.output.parent.mkdir(parents=True, exist_ok=True)
    temp = args.output.with_suffix('.csv.tmp')
    with temp.open('w', encoding='utf-8-sig', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(rows)
    temp.replace(args.output)
    if args.apply:
        persist(rows, version)
    print(json.dumps(dict(output=str(args.output), rows=len(rows), version=version,
                         mapping_status=dict(Counter(r['mapping_status'] for r in rows)),
                         postgres_applied=args.apply), indent=2))


if __name__ == '__main__':
    main()
