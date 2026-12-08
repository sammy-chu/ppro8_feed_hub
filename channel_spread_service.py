"""Background snapshots of L2 channel spreads, independent of HTTP clients."""
import argparse
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import math
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
from pathlib import Path
import threading
import time
import urllib.request
import urllib.parse
import xml.etree.ElementTree as ET

from channel_spread_core import best_quotes, compare


def load_symbols(path):
    for encoding in ('utf-8-sig', 'gbk'):
        try:
            with open(path, encoding=encoding) as file:
                return list(dict.fromkeys(line.strip().split(',')[0].strip().upper()
                    for line in file if line.strip() and not line.lstrip().startswith('#')))
        except UnicodeDecodeError:
            continue
    raise ValueError('Cannot decode symbol file')


def valid_volume(raw):
    try:
        value = Decimal(raw.get('volume', ''))
        return str(value) if value.is_finite() and value >= 0 else None
    except (InvalidOperation, ValueError, TypeError):
        return None


def valid_l1(raw, side):
    try:
        price = Decimal(raw.get(side, ''))
        return price if price.is_finite() and price > 0 else None
    except (InvalidOperation, ValueError, TypeError):
        return None


def utcnow():
    return datetime.now(timezone.utc).isoformat()


class SpreadScanner:
    def __init__(self, client, symbols, prefix='ppro8', interval=5):
        if not symbols or not math.isfinite(interval) or interval <= 0:
            raise ValueError('Symbols required; interval must be positive and finite')
        self.client, self.symbols, self.prefix, self.interval = client, symbols, prefix, interval
        self.lock = threading.Lock()
        self.stop_event = threading.Event()
        self.snapshot = {'status': 'starting', 'error': None, 'rows': []}
        self.stale_symbols = set()

    def get_snapshot(self):
        with self.lock:
            return dict(self.snapshot)

    def scan(self):
        started, clock = utcnow(), time.monotonic()
        rows, missing = [], {'bid': 0, 'ask': 0}
        l1_missing = {'bid': 0, 'ask': 0}
        stale_symbols = set()
        scan_epoch = time.time()
        try:
            for offset in range(0, len(self.symbols), 200):
                batch = self.symbols[offset:offset + 200]
                pipe = self.client.pipeline(transaction=False)
                for symbol in batch:
                    pipe.hgetall(f'{self.prefix}:l1:{symbol}')
                    pipe.hgetall(f'{self.prefix}:l2:{symbol}:bids')
                    pipe.hgetall(f'{self.prefix}:l2:{symbol}:asks')
                data = pipe.execute()
                if len(data) != len(batch) * 3:
                    raise RuntimeError('盘口批次结果数量不匹配')
                for i, symbol in enumerate(batch):
                    l1 = data[3*i]
                    for side, raw in (('bid', data[3*i+1]), ('ask', data[3*i+2])):
                        recent = {}
                        for field, value in raw.items():
                            try:
                                parts = value.split(',')
                                received = float(parts[4])
                                age = scan_epoch - received
                                if math.isfinite(age) and 0 <= age <= 3600:
                                    recent[field] = value
                                elif math.isfinite(age) and age > 3600 and int(parts[0]) > 0:
                                    stale_symbols.add(symbol)
                            except (ValueError, TypeError, IndexError, AttributeError):
                                continue
                        limit = valid_l1(l1, side)
                        if limit is None:
                            l1_missing[side] += 1
                            missing[side] += 1
                            continue
                        quotes = best_quotes(recent, side, limit)
                        missing[side] += len(quotes) < 2
                        matched = compare(symbol, side, quotes)
                        for row in matched:
                            row['volume'] = valid_volume(l1)
                        rows.extend(matched)
            heartbeat = self.client.get(f'{self.prefix}:hub:heartbeat')
            rows.sort(key=lambda row: Decimal(row['spread']), reverse=True)
            snapshot = {'status': 'ok', 'error': None, 'started_at': started,
                        'completed_at': utcnow(), 'duration_ms': round((time.monotonic()-clock)*1000),
                        'hub_heartbeat_epoch': heartbeat, 'symbol_count': len(self.symbols),
                        'bid_missing': missing['bid'], 'ask_missing': missing['ask'],
                        'bid_l1_missing': l1_missing['bid'], 'ask_l1_missing': l1_missing['ask'],
                        'min_spread': '0.10', 'stale_symbol_count': len(stale_symbols), 'rows': rows}
            with self.lock:
                self.snapshot = snapshot
                self.stale_symbols = stale_symbols
        except Exception:
            with self.lock:
                self.snapshot = {**self.snapshot, 'status': 'error', 'error': '行情扫描失败，请检查服务日志'}
            import logging
            logging.exception('行情扫描失败')

    def run(self):
        while not self.stop_event.is_set():
            start = time.monotonic()
            self.scan()
            self.stop_event.wait(max(0, self.interval - (time.monotonic() - start)))

    def stop(self):
        self.stop_event.set()


class SnapshotBatch:
    def __init__(self, scanner):
        self.scanner = scanner
        self.lock = threading.Lock()
        self.status = {'state': 'idle', 'total': 0, 'accepted': 0, 'failed': 0, 'skipped': 0}
        self.last_sent = {}

    def auto_loop(self):
        while not self.scanner.stop_event.is_set():
            with self.scanner.lock:
                candidates = sorted(self.scanner.stale_symbols) if self.scanner.snapshot.get('status') == 'ok' else []
            now = time.time()
            with self.lock:
                selected = [s for s in candidates if now-self.last_sent.get(s, 0) >= 3600][:500]
                if self.status['state'] == 'running' or not selected:
                    selected = []
                else:
                    self.status = {'state': 'running', 'mode': 'auto', 'total': len(selected),
                                   'accepted': 0, 'failed': 0, 'skipped': 0, 'current': None}
            if selected:
                self.run(selected)
            self.scanner.stop_event.wait(5)

    def get(self):
        with self.lock:
            return dict(self.status)

    def submit(self, symbols, age_seconds=10800):
        if not isinstance(symbols, list) or not symbols or len(symbols) > 500 or any(not isinstance(s, str) for s in symbols):
            raise ValueError('Batch must contain 1 to 500 symbols')
        if type(age_seconds) is not int or age_seconds not in (3600, 7200, 10800):
            raise ValueError('Invalid age threshold')
        symbols = list(dict.fromkeys(symbols))
        now = time.time()
        snap = self.scanner.get_snapshot()
        if snap.get('status') != 'ok':
            raise ValueError('Market scan unavailable')
        eligible = set()
        for row in snap.get('rows', []):
            try:
                ages = [now-float(row[k]) for k in ('recv_a', 'recv_b')]
                if all(math.isfinite(a) and a >= 0 for a in ages) and max(ages) > age_seconds:
                    eligible.add(row['symbol'])
            except (TypeError, ValueError, KeyError):
                continue
        with self.lock:
            if self.status['state'] == 'running':
                raise ValueError('A batch is already running')
            selected = [s for s in symbols if s in eligible and now-self.last_sent.get(s, 0) >= 3600]
            if not selected:
                raise ValueError('\u6ca1\u6709\u7b26\u5408\u6761\u4ef6\u7684\u80a1\u7968\uff1b\u53ef\u80fd\u5df2\u66f4\u65b0\u6216\u5904\u4e8e\u51b7\u5374\u671f')
            self.status = {'state': 'running', 'total': len(selected), 'accepted': 0,
                           'failed': 0, 'skipped': len(symbols)-len(selected), 'current': None}
        threading.Thread(target=self.run, args=(selected,), daemon=True).start()
        return self.get()

    def run(self, symbols):
        for symbol in symbols:
            if self.scanner.stop_event.is_set():
                break
            with self.scanner.lock:
                still_stale = symbol in self.scanner.stale_symbols
            with self.lock:
                if self.status.get('mode') == 'auto' and not still_stale:
                    self.status['skipped'] += 1
                    continue
                self.status['current'] = symbol
                self.last_sent[symbol] = time.time()
            try:
                report = json.loads((Path(__file__).resolve().parent / 'logs/subscription_status.json').read_text(encoding='utf-8-sig'))
                control = report.get('request_control') or {}
                if time.time()-float(report.get('updated_at', 0)) > 30 or control.get('state') != 'normal':
                    raise RuntimeError('Hub 控制状态异常或报告过期，任务已停止')
                params = urllib.parse.urlencode({'symbol': symbol, 'feedtype': 'L2'})
                with urllib.request.urlopen('http://127.0.0.1:8080/GetSnapshot?' + params, timeout=8) as response:
                    root = ET.fromstring(response.read())
                    if (root.findtext('.//Success') or '').lower() != 'true':
                        raise RuntimeError('PPro8 未接受请求')
                with self.lock:
                    self.status['accepted'] += 1
            except Exception as exc:
                with self.lock:
                    self.status['failed'] += 1
                    self.status['error'] = str(exc)
                break
            if self.scanner.stop_event.wait(1):
                break
        with self.lock:
            completed = self.status['accepted'] + (self.status['skipped'] if self.status.get('mode') == 'auto' else 0)
            self.status['state'] = 'completed' if completed == self.status['total'] else 'stopped'
            self.status['current'] = None


def make_handler(scanner, batch=None):
    batch = batch or SnapshotBatch(scanner)
    class Handler(BaseHTTPRequestHandler):
        def send_json(self, status, value):
            body = json.dumps(value, ensure_ascii=False).encode('utf-8')
            self.send_response(status)
            self.send_header('Content-Type', 'application/json; charset=utf-8')
            self.send_header('Cache-Control', 'no-store')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self):
            if self.path != '/api/channel-spread-snapshots':
                self.send_error(404); return
            try:
                length = int(self.headers.get('Content-Length', '0'))
                if not 0 < length <= 32768: raise ValueError('Invalid request size')
                payload = json.loads(self.rfile.read(length))
                self.send_json(202, batch.submit(payload.get('symbols'), payload.get('age_seconds', 10800)))
            except (ValueError, TypeError, AttributeError) as exc:
                self.send_json(400, {'error': str(exc)})

        def do_GET(self):
            if self.path == '/api/channel-spread-snapshots':
                self.send_json(200, batch.get()); return
            if self.path == '/channel-spreads':
                body = (Path(__file__).resolve().parent / 'public' / 'channel-spreads.html').read_bytes()
                self.send_response(200)
                self.send_header('Content-Type', 'text/html; charset=utf-8')
                self.send_header('Cache-Control', 'no-store')
                self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            if self.path != '/api/channel-spreads':
                self.send_error(404)
                return
            snapshot = scanner.get_snapshot()
            body = json.dumps(snapshot, ensure_ascii=False).encode('utf-8')
            self.send_response(200 if snapshot['status'] == 'ok' else 503)
            self.send_header('Content-Type', 'application/json; charset=utf-8')
            self.send_header('Cache-Control', 'no-store')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)
    return Handler


def main():
    parser = argparse.ArgumentParser(description='通道买卖差价后台扫描')
    parser.add_argument('--file', required=True)
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, default=8765)
    parser.add_argument('--interval', type=float, default=5)
    parser.add_argument('--redis-host', default=os.getenv('REDIS_HOST', '127.0.0.1'))
    parser.add_argument('--redis-port', type=int, default=int(os.getenv('REDIS_PORT', '6379')))
    parser.add_argument('--redis-db', type=int, default=0)
    parser.add_argument('--key-prefix', default='ppro8')
    args = parser.parse_args()
    import redis
    client = redis.Redis(host=args.redis_host, port=args.redis_port, db=args.redis_db,
                         password=os.getenv('REDIS_PASSWORD'), decode_responses=True,
                         socket_timeout=3, socket_connect_timeout=3)
    try:
        scanner = SpreadScanner(client, load_symbols(args.file), args.key_prefix, args.interval)
        batch = SnapshotBatch(scanner)
        server = ThreadingHTTPServer((args.host, args.port), make_handler(scanner, batch))
        auto_worker = threading.Thread(target=batch.auto_loop, name='snapshot-auto', daemon=True)
        auto_worker.start()
        worker = threading.Thread(target=scanner.run, name='spread-scanner', daemon=True)
        worker.start()
        try:
            server.serve_forever()
        finally:
            scanner.stop()
            server.server_close()
            worker.join()
            auto_worker.join()
    except KeyboardInterrupt:
        pass
    finally:
        client.close()


if __name__ == '__main__':
    main()

