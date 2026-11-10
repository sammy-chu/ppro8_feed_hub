"""Read-only local subscription monitor. Does not call PProApi or Redis."""
import argparse
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import threading
import time
from urllib.parse import urlparse
from urllib.request import urlopen
import webbrowser

ROOT = Path(__file__).resolve().parent
FEEDS = ('TOS', 'L2', 'L1')


def build_snapshot(report):
    """Decode exact v4 bit masks; old partial batches remain explicitly unknown."""
    rows = {}
    failures = {(x['symbol'], x['feedtype']): x.get('error') for x in report.get('failures', [])}
    volumes = report.get('active_volumes', {})
    for batch in report.get('batches', []):
        feeds = ('TOS',) if batch['lane'] == 'tos' else ('L2', 'L1')
        for i, symbol in enumerate(batch['symbols']):
            row = rows.setdefault(symbol, dict(symbol=symbol, market=symbol.rsplit('.', 1)[-1],
                                              volume=volumes.get(symbol), feeds={}, received={}))
            for feed in feeds:
                flags = batch.get('feed_states', {}).get(feed)
                error = failures.get((symbol, feed)) or batch.get('bind_error')
                if flags is not None:
                    on = lambda key: bool(int(flags.get(key, '0'), 16) & (1 << i))
                    if on('waiting'):
                        status = 'waiting'
                    elif on('configured'):
                        status = 'registered_only' if on('register_only') else 'configured'
                    elif error:
                        status = 'failed'
                    elif on('registered'):
                        status = 'registered'
                    else:
                        status = 'pending'
                elif error:
                    status = 'failed'
                elif batch['configured'] == batch['total']:
                    # v3 did not distinguish L1 Register-only from SetOutput acceptance.
                    status = 'accepted_legacy'
                elif batch['configured'] == 0:
                    status = 'pending'
                else:
                    status = 'unknown'
                row['feeds'][feed] = dict(status=status, port=batch.get('port'), error=error)
    counts = dict(total=len(rows), configured=0, active=0, waiting=0, failed=0, uncertain=0)
    for row in rows.values():
        states = [row['feeds'].get(f, {}).get('status', 'unknown') for f in FEEDS]
        if any(s == 'failed' for s in states):
            state = 'failed'
        elif all(s == 'configured' for s in states):
            state = 'configured'
        elif any(s == 'waiting' for s in states):
            state = 'waiting'
        elif any(s in ('unknown', 'accepted_legacy') for s in states):
            state = 'uncertain'
        else:
            state = 'pending'
        row['status'] = state
        if state in counts:
            counts[state] += 1
        counts['active'] += bool(row['volume'] and row['volume'] > 0)
    return dict(updated_at=report.get('updated_at'), state=report.get('state'),
                schema_version=report.get('schema_version', 0), summary=report.get('summary', {}),
                counts=counts, active_count=report.get('active_symbols_count'),
                tr_start=report.get('tr_subscription_start', '14:50'), rows=list(rows.values()))


class SnapshotStore:
    def __init__(self, report_path, archive_root):
        self.report_path, self.archive_root = Path(report_path), Path(archive_root)
        self.lock = threading.Lock()
        self.cached = None
        self.expires = 0

    def read(self):
        with self.lock:
            if self.cached is not None and time.monotonic() < self.expires:
                return self.cached
            report = json.loads(self.report_path.read_text(encoding='utf-8-sig'))
            snapshot = build_snapshot(report)
            # Coverage is optional. Never present an old recording session as live reception.
            evidence = {}
            for market in {r['market'] for r in snapshot['rows']}:
                paths = self.archive_root.joinpath(market).glob('*/coverage_*.json')
                latest = max(paths, key=lambda p: p.stat().st_mtime, default=None)
                if latest is None:
                    continue
                try:
                    coverage = json.loads(latest.read_text(encoding='utf-8-sig'))
                    stamp = datetime.fromisoformat(coverage['updated_at']).timestamp()
                    started = datetime.fromisoformat(coverage['started_at']).timestamp()
                    if abs(time.time() - stamp) > 30 or started > float(snapshot['updated_at']) + 30:
                        continue
                    evidence[market] = dict(updated_at=stamp, symbols=coverage.get('symbols', {}))
                except (OSError, ValueError, KeyError, TypeError):
                    continue
            for row in snapshot['rows']:
                source = evidence.get(row['market'])
                if source:
                    row['reception_updated_at'] = source['updated_at']
                    row['received'] = {feed: source['symbols'].get(row['symbol'], {}).get(feed.lower(), {})
                                       .get('last_received_ns') for feed in FEEDS}
            snapshot['served_at'] = time.time()
            snapshot['stale'] = time.time() - float(snapshot['updated_at'] or 0) > 30
            self.cached = json.dumps(snapshot, ensure_ascii=False, allow_nan=False).encode('utf-8')
            self.expires = time.monotonic() + 2
            return self.cached


class Handler(BaseHTTPRequestHandler):
    store = None

    def log_message(self, *args):
        pass

    def do_GET(self):
        if (self.headers.get('Host') or '').split(':')[0] not in ('127.0.0.1', 'localhost'):
            self.send_error(403)
            return
        path = urlparse(self.path).path
        try:
            if path == '/api/subscriptions':
                body, mime = self.store.read(), 'application/json; charset=utf-8'
            elif path in ('/', '/subscriptions'):
                body, mime = (ROOT / 'public/subscriptions.html').read_bytes(), 'text/html; charset=utf-8'
            else:
                self.send_error(404)
                return
            status = 200
        except (OSError, ValueError, KeyError, TypeError) as exc:
            status, mime = 503, 'application/json; charset=utf-8'
            body = json.dumps(dict(error='订阅报告暂不可用，请确认 Hub 已启动并生成报告。'), ensure_ascii=False).encode('utf-8')
        self.send_response(status)
        self.send_header('Content-Type', mime)
        self.send_header('Content-Length', str(len(body)))
        self.send_header('Cache-Control', 'no-store')
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass


def main():
    parser = argparse.ArgumentParser(description='本机股票订阅查询页面（只读）')
    parser.add_argument('--port', type=int, default=8096)
    parser.add_argument('--report', type=Path, default=ROOT / 'logs/subscription_status.json')
    parser.add_argument('--archive-root', type=Path, default=ROOT / 'market_archive')
    parser.add_argument('--open-browser', action='store_true', help='打开浏览器；已有查询服务时直接复用')
    args = parser.parse_args()
    url = f'http://127.0.0.1:{args.port}'
    if args.open_browser:
        try:
            with urlopen(url, timeout=2) as response:
                existing = response.read(4096).decode('utf-8')
            if '<title>股票订阅 · Feed Hub</title>' in existing:
                webbrowser.open(url)
                print(f'已打开正在运行的订阅查询页面：{url}', flush=True)
                return
        except (OSError, ValueError):
            pass
    Handler.store = SnapshotStore(args.report, args.archive_root)
    server = ThreadingHTTPServer(('127.0.0.1', args.port), Handler)
    if args.open_browser:
        timer = threading.Timer(0.5, webbrowser.open, args=(url,))
        timer.daemon = True
        timer.start()
    print(f'订阅查询页面：http://127.0.0.1:{args.port} （按 Ctrl+C 停止）', flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == '__main__':
    main()
