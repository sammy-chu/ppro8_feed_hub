"""Export TradingView US stock classifications (includes OTC by default).

Uses only the Python standard library. Example:
    python fetch_tradingview_classification.py --output us_stock_classification.csv
"""
import argparse
import csv
import json
import os
import time
import urllib.error
import urllib.request
from collections import Counter
from pathlib import Path

URL = 'https://scanner.tradingview.com/america/scan'
COLUMNS = ['name', 'description', 'exchange', 'sector', 'industry',
           'market_cap_basic', 'type', 'close', 'volume', 'change']


def request_page(payload):
    for attempt in range(5):
        try:
            request = urllib.request.Request(URL, data=json.dumps(payload).encode(),
                headers={'Content-Type': 'application/json', 'User-Agent': 'Mozilla/5.0'})
            with urllib.request.urlopen(request, timeout=45) as response:
                result = json.load(response)
            if not isinstance(result.get('totalCount'), int):
                raise ValueError('Missing totalCount in response')
            return result
        except urllib.error.HTTPError as error:
            if error.code not in (429, 500, 502, 503, 504) or attempt == 4:
                raise
            time.sleep(2 ** (attempt + 1))
        except (urllib.error.URLError, TimeoutError):
            if attempt == 4:
                raise
            time.sleep(2 ** (attempt + 1))


def fetch_stocks(page_size=1000, delay=1.0):
    rows = {}
    offset = 0
    totals = []
    while True:
        result = request_page({
            'filter': [{'left': 'type', 'operation': 'equal', 'right': 'stock'}],
            'options': {'lang': 'en'},
            'columns': COLUMNS,
            'sort': {'sortBy': 'name', 'sortOrder': 'asc'},
            'range': [offset, offset + page_size],
        })
        total = result['totalCount']
        totals.append(total)
        data = result.get('data') or []
        if not data:
            if offset < total:
                raise RuntimeError(f'Unexpected empty page at {offset}/{total}')
            break
        for item in data:
            if len(item['d']) != len(COLUMNS):
                raise ValueError(f'Unexpected field count: {item["s"]}')
            rows[item['s']] = dict(zip(COLUMNS, item['d']), ticker_id=item['s'])
        offset += len(data)
        print(f'Fetched {offset}/{total}', flush=True)
        if offset >= total:
            break
        time.sleep(delay)
    if len(set(totals)) != 1 or len(rows) != total:
        raise RuntimeError('Universe changed or duplicate rows encountered; rerun export')
    return list(rows.values())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, default=Path(__file__).with_name('us_stock_classification.csv'))
    parser.add_argument('--page-size', type=int, default=1000)
    parser.add_argument('--delay', type=float, default=1.0)
    args = parser.parse_args()
    if args.page_size <= 0 or args.delay < 0:
        parser.error('page-size must be positive and delay must be nonnegative')
    rows = fetch_stocks(args.page_size, args.delay)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    temporary = args.output.with_suffix(args.output.suffix + '.tmp')
    with temporary.open('w', newline='', encoding='utf-8-sig') as stream:
        writer = csv.DictWriter(stream, fieldnames=['ticker_id'] + COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    os.replace(temporary, args.output)
    print(json.dumps({
        'output': str(args.output.resolve()), 'stocks': len(rows),
        'sectors': len({r['sector'] for r in rows if r['sector']}),
        'industries': len({r['industry'] for r in rows if r['industry']}),
        'sector_missing': sum(not r['sector'] for r in rows),
        'industry_missing': sum(not r['industry'] for r in rows),
        'exchanges': dict(Counter(r['exchange'] for r in rows)),
    }, indent=2))


if __name__ == '__main__':
    main()
