"""Standalone, resumable L1 suffix audit; never sets UDP outputs or deregisters."""
import argparse
import csv
import json
import math
import time
import xml.etree.ElementTree as ET
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import urlopen
from urllib.error import HTTPError

ROOT = Path(__file__).resolve().parent


def load_bases(path):
    values = []
    for row in csv.reader(path.read_text(encoding='utf-8-sig').splitlines()):
        if not row or not row[0].strip():
            continue
        symbol = row[0].strip().upper()
        if symbol == 'SYMBOL':
            continue
        if symbol.rsplit('.', 1)[-1] in ('BL', 'NQ', 'NY', 'AM'):
            symbol = symbol.rsplit('.', 1)[0]
        values.append(symbol)
    return list(dict.fromkeys(values))


def parse_snapshot(text, symbol):
    root = ET.fromstring(text)
    if any((n.text or '').strip().lower() == 'false' for n in root.iter('Success')):
        raise ValueError('API rejected snapshot: ' + text[:300])
    node = root if root.tag == 'Level1Data' else root.find('.//Level1Data')
    if node is None or node.get('Symbol', '').upper() != symbol:
        raise ValueError('Missing or mismatched Level1Data.Symbol')
    valid = False
    for field in ('BidPrice', 'AskPrice', 'LastPrice', 'FirstPrice'):
        try:
            price = float(node.get(field, '0'))
            valid |= math.isfinite(price) and price > 0
        except (ValueError, TypeError):
            pass
    return valid, dict(node.attrib)


def classify(candidates):
    valid = [s for s, r in candidates.items() if r['status'] == 'valid']
    if len(valid) > 1:
        return 'conflict', valid
    if any(r['status'] == 'error' for r in candidates.values()):
        return 'request_failed', valid
    return ('confirmed' if valid else 'unresolved'), valid


class API:
    def __init__(self, url, interval, control):
        self.url, self.interval, self.control = url.rstrip('/'), interval, control
        self.last = 0

    def get(self, command, symbol, **params):
        while True:
            # Share the operator's pause intent and observe the Hub's backlog.
            paused = False
            try:
                c = json.loads(self.control.read_text(encoding='utf-8-sig'))
                paused = c.get('pause_subscriptions') or c.get('pause_lv1_polling')
            except (OSError, ValueError):
                pass
            try:
                report = json.loads(self.control.with_name('subscription_status.json').read_text(encoding='utf-8-sig'))
                c = report.get('request_control', {})
                if time.time() - report['updated_at'] < 60:
                    paused |= c.get('automatic_pause', False) or (c.get('queue') or {}).get('PProApi', 0) >= 200
            except (OSError, ValueError, KeyError):
                pass
            if not paused:
                break
            print('Waiting: Hub pause or API queue >= 200', flush=True)
            time.sleep(10)
        time.sleep(max(0, self.last + self.interval - time.monotonic()))
        self.last = time.monotonic()
        url = self.url + '/' + command + '?' + urlencode(dict(symbol=symbol, **params))
        try:
            with urlopen(url, timeout=5) as response:
                text = response.read().decode('utf-8')
        except HTTPError as exc:
            raise ValueError(f'HTTP {exc.code}: ' + exc.read().decode('utf-8', errors='replace')[:300]) from exc
        root = ET.fromstring(text)
        if any((n.text or '').strip().lower() == 'false' for n in root.iter('Success')):
            raise ValueError(text[:300])
        queue = root.find('.//RegistryQueueSize') if root.tag != 'RegistryQueueSize' else root
        if queue is not None and int(queue.get('PProApi', '0')) >= 200:
            time.sleep(30)
        return text


def save(output, results, bases):
    output.mkdir(parents=True, exist_ok=True)
    data = dict(updated_at=time.time(), total=len(bases), results=results)
    temp = output / 'progress.tmp'
    temp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding='utf-8')
    temp.replace(output / 'progress.json')
    for status in ('confirmed', 'unresolved', 'conflict', 'request_failed'):
        with (output / (status + '.csv')).open('w', encoding='utf-8-sig', newline='') as f:
            writer = csv.writer(f)
            writer.writerow(['Code', 'ValidSymbols', 'Details'])
            for base in bases:
                row = results.get(base)
                if row and row['status'] == status:
                    writer.writerow([base, ','.join(row['valid_symbols']), json.dumps(row['candidates'], ensure_ascii=False)])
    (output / 'confirmed.txt').write_text(''.join(row['valid_symbols'][0] + '\n' for base in bases
        if (row := results.get(base)) and row['status'] == 'confirmed'), encoding='utf-8')


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--file', type=Path, default=ROOT / 'BL_not_in_new_list.txt')
    p.add_argument('--output', type=Path, default=ROOT / 'reports/missing_suffixes')
    p.add_argument('--url', default='http://127.0.0.1:8080')
    p.add_argument('--interval', type=float, default=2, help='Minimum seconds between HTTP requests')
    p.add_argument('--settle', type=float, default=3, help='Wait after L1 registration')
    p.add_argument('--limit', type=int, default=0, help='Limit input symbols; 0 means all')
    p.add_argument('--retry-unresolved', action='store_true')
    p.add_argument('--run', action='store_true', help='Send API requests; otherwise only preview')
    args = p.parse_args()
    if args.interval < 1 or args.settle < 1 or args.limit < 0:
        p.error('interval/settle must be >= 1; limit must be >= 0')
    bases = load_bases(args.file)
    if args.limit:
        bases = bases[:args.limit]
    print(f'{len(bases)} symbols; suffixes NQ/AM/NY; interval={args.interval}s', flush=True)
    if not args.run:
        print('Preview only. Add --run to query PPro8. BL.txt and subscriptions are not rewritten.')
        return
    path = args.output / 'progress.json'
    results = json.loads(path.read_text(encoding='utf-8'))['results'] if path.exists() else {}
    api = API(args.url, args.interval, ROOT / 'logs/api_control.json')
    try:
        for base in bases:
            previous = results.get(base)
            if previous and (previous['status'] in ('confirmed', 'conflict') or not args.retry_unresolved):
                continue
            candidates = {}
            for suffix in ('NQ', 'AM', 'NY'):
                symbol = base + '.' + suffix
                attributes, error, valid, success = {}, '', False, False
                try:
                    api.get('Register', symbol, feedtype='L1')
                    time.sleep(args.settle)
                    for attempt in range(3):
                        try:
                            valid, attributes = parse_snapshot(api.get('GetLv1', symbol), symbol)
                            success = True
                            if valid:
                                break
                        except (OSError, ValueError, ET.ParseError) as exc:
                            error = str(exc)
                        if attempt < 2:
                            time.sleep(5 * (attempt + 1))
                    candidates[symbol] = dict(status='valid' if valid else 'no_quote' if success else 'error', attributes=attributes, error=error)
                except (OSError, ValueError, ET.ParseError) as exc:
                    candidates[symbol] = dict(status='error', error=str(exc))
            status, valid_symbols = classify(candidates)
            results[base] = dict(status=status, valid_symbols=valid_symbols, candidates=candidates, checked_at=time.time())
            save(args.output, results, bases)
            print(f'{base}: {status} {valid_symbols}', flush=True)
    except KeyboardInterrupt:
        print('Stopped; completed symbols saved. Resume with the same command.')
    finally:
        save(args.output, results, bases)


if __name__ == '__main__':
    main()
