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

from channel_spread_core import best_quotes, compare


def load_symbols(path):
    for encoding in ('utf-8-sig', 'gbk'):
        try:
            with open(path, encoding=encoding) as file:
                return list(dict.fromkeys(line.strip().split(',')[0].strip().upper()
                    for line in file if line.strip() and not line.lstrip().startswith('#')))
        except UnicodeDecodeError:
            continue
    raise ValueError('股票文件编码无法识别')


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
            raise ValueError('股票列表不能为空，间隔必须为有限正数')
        self.client, self.symbols, self.prefix, self.interval = client, symbols, prefix, interval
        self.lock = threading.Lock()
        self.stop_event = threading.Event()
        self.snapshot = {'status': 'starting', 'error': None, 'rows': []}

    def get_snapshot(self):
        with self.lock:
            return dict(self.snapshot)

    def scan(self):
        started, clock = utcnow(), time.monotonic()
        rows, missing = [], {'bid': 0, 'ask': 0}
        l1_missing = {'bid': 0, 'ask': 0}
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
                        limit = valid_l1(l1, side)
                        if limit is None:
                            l1_missing[side] += 1
                            missing[side] += 1
                            continue
                        quotes = best_quotes(raw, side, limit)
                        missing[side] += len(quotes) < 2
                        rows.extend(compare(symbol, side, quotes))
            heartbeat = self.client.get(f'{self.prefix}:hub:heartbeat')
            rows.sort(key=lambda row: Decimal(row['spread']), reverse=True)
            snapshot = {'status': 'ok', 'error': None, 'started_at': started,
                        'completed_at': utcnow(), 'duration_ms': round((time.monotonic()-clock)*1000),
                        'hub_heartbeat_epoch': heartbeat, 'symbol_count': len(self.symbols),
                        'bid_missing': missing['bid'], 'ask_missing': missing['ask'],
                        'bid_l1_missing': l1_missing['bid'], 'ask_l1_missing': l1_missing['ask'],
                        'min_spread': '0.10', 'rows': rows}
            with self.lock:
                self.snapshot = snapshot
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


def make_handler(scanner):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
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
        server = ThreadingHTTPServer((args.host, args.port), make_handler(scanner))
        worker = threading.Thread(target=scanner.run, name='spread-scanner', daemon=True)
        worker.start()
        try:
            server.serve_forever()
        finally:
            scanner.stop()
            server.server_close()
            worker.join()
    except KeyboardInterrupt:
        pass
    finally:
        client.close()


if __name__ == '__main__':
    main()

