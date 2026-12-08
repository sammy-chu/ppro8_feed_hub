"""Batch AMT worker and local dashboard for a symbol file."""
import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import logging
import os
from pathlib import Path
import signal
import socket
import threading
import time
from urllib.parse import urlsplit, parse_qs
from amt_chart import chart_payload

from amt_feature_service import Engine, next_stream_id, stream_id
from amt_market_state import Parameters

ROOT = Path(__file__).resolve().parent
LOG = logging.getLogger('amt')


class LocalServer(ThreadingHTTPServer):
    allow_reuse_address = False

    def server_bind(self):
        if hasattr(socket, 'SO_EXCLUSIVEADDRUSE'):
            self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        super().server_bind()


def load_symbols(path):
    for encoding in ('utf-8-sig', 'gbk'):
        try:
            lines = Path(path).read_text(encoding=encoding).splitlines()
            return list(dict.fromkeys(line.split('#', 1)[0].split(',', 1)[0].strip().upper()
                                     for line in lines if line.split('#', 1)[0].strip()))
        except UnicodeDecodeError:
            continue
    raise ValueError('Cannot decode symbol file')


def apply_batch(engine, first, tail, entries, now, batch_size):
    if not first and engine.s['cursor'] != '0-0' and not engine.s.get('source_missing'):
        engine.gap(now)
        engine.s['source_missing'] = True
    if first and engine.s.get('source_missing'):
        engine.gap(now)
        engine.s['source_missing'] = False
    if tail and stream_id(tail[0][0]) < stream_id(engine.s['cursor']):
        engine.gap(now)
        engine.s.update(cursor='0-0', trades=[], reference=None, breakout=None,
                        consecutive=0, previous_profile=None)
        return [], True  # reread recreated stream next cycle
    if first and engine.s['cursor'] != '0-0' and stream_id(first[0][0]) > stream_id(engine.s['cursor']):
        engine.gap(now)
    for eid, fields in entries:
        engine.ingest(eid, fields, now)
    # Exact count is unnecessary to prevent premature closing. A tail fence
    # detects pending records without reading every remaining trade again.
    pending = bool(tail and stream_id(tail[0][0]) > stream_id(engine.s['cursor']))
    boundary = int(now//60)*60
    last = engine.s['last_minute']
    minutes = []
    if last is None:
        engine.s['last_minute'] = boundary
    elif not pending:
        for b in range(last+60, boundary+1, 60):
            minutes.append((b, engine.close_minute(b)))
    retention = min(now, engine.s['last_minute'])-3600
    engine.s['trades'] = [t for t in engine.s['trades'] if t['e'] > retention]
    return minutes, pending


class View:
    def __init__(self, symbols):
        self.symbols = symbols
        self.lock = threading.Lock()
        self.status = dict(state='starting', cycle_seconds=None, error=None, updated_at=None)
        self.rows = {}

    def snapshot(self):
        with self.lock:
            return dict(symbols=self.symbols, rows=list(self.rows.values()), **self.status)


def handler_for(view):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            path = urlsplit(self.path).path
            if path == '/api/amt/chart':
                symbol = parse_qs(urlsplit(self.path).query).get('symbol', [''])[0]
                if symbol not in view.symbols:
                    self.send_error(404, 'Unknown symbol')
                    return
                try:
                    db = database_connect()
                    try:
                        with db.cursor() as c:
                            c.execute('SELECT state FROM amt_checkpoint WHERE name=%s', (f'{getattr(view,"prefix","ppro8")}:{symbol}',))
                            row = c.fetchone()
                        payload = chart_payload(symbol, row[0] if row else None)
                    finally:
                        db.close()
                except Exception:
                    LOG.exception('Chart read failed')
                    self.send_error(503, 'Chart database unavailable')
                    return
                body = json.dumps(payload, ensure_ascii=False).encode()
                mime = 'application/json; charset=utf-8'
            elif path == '/amt-chart.js':
                body = (ROOT/'public'/'amt-chart.js').read_bytes()
                mime = 'text/javascript; charset=utf-8'
            elif path == '/api/amt':
                body = json.dumps(view.snapshot(), ensure_ascii=False).encode()
                mime = 'application/json; charset=utf-8'
            elif path in ('/', '/amt.html'):
                body = (ROOT/'public'/'amt.html').read_bytes()
                mime = 'text/html; charset=utf-8'
            elif path == '/market-state.html':
                body = (ROOT/'public'/'market-state.html').read_bytes()
                mime = 'text/html; charset=utf-8'
            else:
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header('Content-Type', mime)
            self.send_header('Cache-Control', 'no-store')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_):
            pass
    return Handler


def database_connect():
    import psycopg2
    if os.getenv('AMT_DATABASE_URL'):
        return psycopg2.connect(os.environ['AMT_DATABASE_URL'], connect_timeout=10)
    return psycopg2.connect(host=os.getenv('DB_HOST', 'localhost'), port=os.getenv('DB_PORT', '5432'),
                           dbname=os.getenv('DB_NAME', 'ppro8_market_data'), user=os.getenv('DB_USER', 'postgres'),
                           password=os.getenv('DB_PASSWORD', 'postgres'), connect_timeout=10)


def worker(args, view, stop):
    import redis
    r = redis.Redis.from_url(args.redis_url, decode_responses=True, socket_timeout=15)
    db = database_connect()
    engines, external, saved, pending_minutes = {}, set(), {}, {}
    config = dict(tick=args.tick_size, zone=args.market_timezone, version=1)
    auction_parameters = Parameters(**json.loads(Path(args.auction_config).read_text(encoding='utf-8-sig'))) if args.auction_config else Parameters()
    wanted = set(view.symbols)
    discovered = set()
    next_discovery = 0

    def persist(symbols, now):
        if not symbols:
            return
        with db.cursor() as c:
            for sym in symbols:
                engine = engines[sym]
                identity = f'{args.prefix}:{sym}'
                for boundary, snap in pending_minutes.get(sym, []):
                    c.execute('INSERT INTO amt_minutes VALUES (%s,%s,%s) ON CONFLICT DO NOTHING', (identity, boundary, json.dumps(snap)))
                for event in engine.events:
                    c.execute('INSERT INTO amt_events(name,event) VALUES (%s,%s)', (identity, json.dumps(event)))
                c.execute('INSERT INTO amt_checkpoint VALUES (%s,%s) ON CONFLICT(name) DO UPDATE SET state=excluded.state',
                          (identity, json.dumps(dict(config=config, engine=engine.s))))
        db.commit()
        for sym in symbols:
            engines[sym].events.clear()
            pending_minutes.pop(sym, None)
            saved[sym] = now

    try:
        with db.cursor() as c:
            c.execute('CREATE TABLE IF NOT EXISTS amt_checkpoint (name text PRIMARY KEY, state jsonb NOT NULL)')
            c.execute('CREATE TABLE IF NOT EXISTS amt_minutes (name text, boundary bigint, features jsonb NOT NULL, PRIMARY KEY(name,boundary))')
            c.execute('CREATE TABLE IF NOT EXISTS amt_events (id bigserial PRIMARY KEY, name text, event jsonb NOT NULL)')
        db.commit()
        while not stop.is_set():
            started = time.monotonic()
            now = time.time()
            if now >= next_discovery:
                discovered = {key[len(args.prefix)+5:] for key in r.scan_iter(match=f'{args.prefix}:tos:*', count=1000)} & wanted
                for sym in sorted((discovered | external)-engines.keys()):
                    with db.cursor() as c:
                        c.execute('SELECT pg_try_advisory_lock(hashtext(%s))', (f'{args.prefix}:{sym}',))
                        if not c.fetchone()[0]:
                            external.add(sym)
                            continue
                        external.discard(sym)
                        c.execute('SELECT state FROM amt_checkpoint WHERE name=%s', (f'{args.prefix}:{sym}',))
                        row = c.fetchone()
                        if row and row[0]['config'] != config:
                            raise ValueError(f'{sym}: checkpoint configuration mismatch')
                        engines[sym] = Engine(sym, args.tick_size, args.market_timezone, row[0]['engine'] if row else None,
                                              auction_parameters=auction_parameters)
                db.commit()
                next_discovery = now+30
                LOG.info('名单 %d / 有Stream %d / 本进程 %d / 其他进程 %d', len(wanted), len(discovered), len(engines), len(external))
            symbols = list(engines)
            for offset in range(0, len(symbols), args.symbol_batch):
                if stop.is_set():
                    break
                chunk = symbols[offset:offset+args.symbol_batch]
                pipe = r.pipeline(transaction=False)
                for sym in chunk:
                    key = f'{args.prefix}:tos:{sym}'
                    pipe.xrange(key, count=1)
                    pipe.xrevrange(key, count=1)
                    pipe.xrange(key, min=next_stream_id(engines[sym].s['cursor']), count=args.batch_size)
                results = pipe.execute()
                now = time.time()
                publications, due = {}, []
                for i, sym in enumerate(chunk):
                    engine = engines[sym]
                    minutes, pending = apply_batch(engine, *results[i*3:i*3+3], now, args.batch_size)
                    pending_minutes.setdefault(sym, []).extend(minutes)
                    snap = engine.snapshot(now, int(pending))
                    snap['quality']['backlog_exact'] = False
                    snap['quality']['backlog_pending'] = pending
                    publications[sym] = snap
                    if minutes or engine.events or now-saved.get(sym, 0) >= args.checkpoint_seconds:
                        due.append(sym)
                persist(due, now)
                pipe = r.pipeline(transaction=False)
                for sym, snap in publications.items():
                    pipe.set(f'{args.prefix}:amt:latest:{sym}', json.dumps(snap), ex=120)
                pipe.execute()
                with view.lock:
                    view.rows.update(publications)
            # Reuse a single-symbol process if it already owns a symbol.
            if external:
                ext = sorted(external)
                values = r.mget([f'{args.prefix}:amt:latest:{sym}' for sym in ext])
                with view.lock:
                    for sym, value in zip(ext, values):
                        if value:
                            view.rows[sym] = json.loads(value)
            elapsed = time.monotonic()-started
            with view.lock:
                view.status.update(state='running', cycle_seconds=elapsed, updated_at=time.time(), error=None,
                                   stream_symbols=len(discovered), owned_symbols=len(engines), external_symbols=len(external))
            stop.wait(max(0, args.interval-elapsed))
        persist(list(engines), time.time())
    finally:
        db.close()


def main():
    from decimal import Decimal
    from zoneinfo import ZoneInfo
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--file', default=str(ROOT/'BL.txt'))
    parser.add_argument('--tick-size', default='0.01')
    parser.add_argument('--market-timezone', default='America/New_York')
    parser.add_argument('--redis-url', default=os.getenv('REDIS_URL', 'redis://localhost:6379/0'))
    parser.add_argument('--prefix', default='ppro8')
    parser.add_argument('--port', type=int, default=8089)
    parser.add_argument('--interval', type=float, default=1)
    parser.add_argument('--checkpoint-seconds', type=float, default=30)
    parser.add_argument('--symbol-batch', type=int, default=100)
    parser.add_argument('--batch-size', type=int, default=2000)
    parser.add_argument('--auction-config', help='JSON experiment parameters; use a new prefix when changing parameters')
    args = parser.parse_args()
    if not Decimal(args.tick_size).is_finite() or Decimal(args.tick_size) <= 0 or min(args.interval, args.checkpoint_seconds, args.symbol_batch, args.batch_size) <= 0:
        parser.error('sizes and intervals must be positive')
    ZoneInfo(args.market_timezone)
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    view, stop = View(load_symbols(args.file)), threading.Event()
    view.prefix = args.prefix
    try:
        server = LocalServer(('127.0.0.1', args.port), handler_for(view))
    except OSError as exc:
        parser.exit(1, f'Cannot open local port {args.port}; check whether AMT is already running: {exc}\n')
    def work():
        try:
            worker(args, view, stop)
        except Exception:
            LOG.exception('AMT worker stopped')
            with view.lock:
                view.status.update(state='error', error='计算服务停止，请查看控制台日志')
    def shutdown(*_):
        stop.set()
        threading.Thread(target=server.shutdown, daemon=True).start()
    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)
    thread = threading.Thread(target=work, name='amt-worker')
    thread.start()
    LOG.info('AMT 页面 http://127.0.0.1:%s / 名单 %s / %d 只', args.port, args.file, len(view.symbols))
    try:
        server.serve_forever(poll_interval=.5)
    finally:
        stop.set()
        thread.join()
        server.server_close()


if __name__ == '__main__':
    main()
