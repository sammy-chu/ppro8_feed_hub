"""Local subscription monitor and control-file editor. Never calls PProApi or Redis."""
import argparse
from datetime import datetime, timezone, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import threading
import time
from urllib.parse import urlparse
from urllib.request import urlopen
import webbrowser
import uuid
from tos_snapshot_jobs import queue_directory, atomic_json, recent_jobs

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
                                              volume=volumes.get(symbol),
                                              volume_updated_at=report.get('volume_updated_at', {}).get(symbol),
                                              feeds={}, received={}))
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
    counts = dict(total=len(rows), configured=0, active=0, waiting=0, failed=0, uncertain=0, observing=0, pending=0)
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
        elif report.get('subscription_mode') == 'active' and not row['volume'] and all(
                s in ('pending', 'registered_only', 'registered') for s in states):
            state = 'observing'
            for feed in ('TOS', 'L2'):
                if row['feeds'][feed]['status'] == 'pending':
                    row['feeds'][feed]['status'] = 'observing'
        else:
            state = 'pending'
        row['status'] = state
        if state in counts:
            counts[state] += 1
        counts['active'] += bool(row['volume'] and row['volume'] > 0)
    return dict(updated_at=report.get('updated_at'), state=report.get('state'),
                schema_version=report.get('schema_version', 0), summary=report.get('summary', {}),
                counts=counts, active_count=report.get('active_symbols_count'),
                tr_start=report.get('tr_subscription_start', '14:50'), rows=list(rows.values()),
                request_control=report.get('request_control'), subscription_mode=report.get('subscription_mode'))


def summarize_reception(snapshot):
    markets = {}
    for row in snapshot['rows']:
        reception = row['received']
        known = all(f in reception for f in FEEDS)
        any_received = any(reception.get(f) for f in FEEDS)
        row['reception'] = 'received' if any_received else 'none' if known else 'unknown'
        row['last_received_ns'] = max((v for v in reception.values() if v), default=None)
        row['problems'] = []
        if row['volume'] and row['volume'] > 0 and row['reception'] == 'none':
            row['problems'].append('active_no_data')
        if row['status'] == 'configured' and known and not all(reception.get(f) for f in FEEDS):
            row['problems'].append('accepted_missing_feed')
        # Receiving data is evidence, never an inference from configuration acceptance.
        row['display_status'] = 'received' if row['status'] == 'configured' and any_received else row['status']
        summary = markets.setdefault(row['market'], dict(market=row['market'], total=0, observing=0,
            active=0, waiting=0, configured=0, pending=0, failed=0, uncertain=0,
            received=0, reception_unknown=0, active_no_data=0, received_feeds={f: 0 for f in FEEDS}))
        summary['total'] += 1
        if row['status'] in summary:
            summary[row['status']] += 1
        summary['active'] += bool(row['volume'] and row['volume'] > 0)
        summary['received'] += any_received
        summary['reception_unknown'] += row['reception'] == 'unknown'
        summary['active_no_data'] += 'active_no_data' in row['problems']
        for f in FEEDS:
            summary['received_feeds'][f] += bool(reception.get(f))
    snapshot['markets'] = list(markets.values())


class SnapshotStore:
    def __init__(self, report_path, archive_root, control_path=None):
        self.report_path, self.archive_root = Path(report_path), Path(archive_root)
        self.lock = threading.Lock()
        self.cached = None
        self.expires = 0
        self.control_path = Path(control_path) if control_path else ROOT / 'logs/api_control.json'

    def queue_tos_snapshots(self, symbols):
        if (not isinstance(symbols, list) or not 0 < len(symbols) <= 500
                or any(not isinstance(s, str) for s in symbols)):
            raise ValueError('每批须包含 1～500 个股票代码')
        snapshot = json.loads(self.read())
        with self.lock:
            report = json.loads(self.report_path.read_text(encoding='utf-8-sig'))
            capability = report.get('tos_snapshot') or {}
            directory = queue_directory(self.control_path)
            if (time.time()-float(report.get('updated_at', 0)) > 30 or snapshot['stale']
                    or not capability.get('enabled') or not capability.get('session_id')
                    or Path(capability.get('directory', '')).resolve() != directory.resolve()):
                raise ValueError('Hub 未启用 TOS 快照任务，或报告已过期；需启用 TOS 原始录制并加载新版 Hub')
            eligible = {r['symbol'] for r in snapshot['rows']
                        if 'active_no_data' in r['problems'] and r['feeds']['TOS']['status'] == 'configured'}
            requested = list(dict.fromkeys(symbols))
            if any(s not in eligible for s in requested):
                raise ValueError('部分股票已收包、未活跃或尚未配置 TOS 推送，请刷新后重试')
            busy = set()
            for path in directory.glob('*.request.json'):
                try:
                    old = json.loads(path.read_text(encoding='utf-8'))
                    if old.get('session_id') != capability['session_id']:
                        continue
                    state_path = path.with_name(old['id'] + '.status.json')
                    state = json.loads(state_path.read_text(encoding='utf-8')) if state_path.exists() else {}
                    if ((state.get('state') == 'running'
                         or state.get('state', 'queued') == 'queued' and time.time()-old['created_at'] < 600)
                            or time.time()-old['created_at'] < 60):
                        busy.update(old['symbols'])
                except (OSError, ValueError, KeyError, TypeError):
                    continue
            selected = [s for s in requested if s not in busy]
            if not selected:
                raise ValueError('这些股票已在快照任务中或处于 60 秒冷却期，请勿重复提交')
            ident = uuid.uuid4().hex
            atomic_json(directory / (ident + '.request.json'), dict(
                id=ident, session_id=capability['session_id'], created_at=time.time(), symbols=selected))
            self.expires = 0
            return dict(id=ident, state='queued', total=len(selected), deduplicated=len(requested)-len(selected))

    def update_controls(self, changes):
        if not changes or any(k not in ('pause_subscriptions', 'pause_lv1_polling') or type(v) is not bool
                              for k, v in changes.items()):
            raise ValueError('只允许设置布尔值的订阅暂停和快照暂停开关')
        with self.lock:
            report = json.loads(self.report_path.read_text(encoding='utf-8-sig'))
            control = report.get('request_control') or {}
            path = control.get('control_file')
            if not path or Path(path).resolve() != self.control_path.resolve():
                raise ValueError('Hub 未启用控制，或控制文件路径不匹配')
            if time.time() - float(report.get('updated_at', 0)) > 30:
                raise ValueError('Hub 报告已过期，请先检查 Hub 是否运行')
            try:
                data = json.loads(self.control_path.read_text(encoding='utf-8-sig'))
            except FileNotFoundError:
                data = {k: bool(control.get(k)) for k in ('pause_subscriptions', 'pause_lv1_polling')}
            if not isinstance(data, dict):
                raise ValueError('控制文件格式错误')
            data.update(changes)
            self.control_path.parent.mkdir(parents=True, exist_ok=True)
            temp = self.control_path.with_suffix('.json.tmp')
            temp.write_text(json.dumps(data), encoding='utf-8')
            temp.replace(self.control_path)
            return data

    def read(self):
        with self.lock:
            if self.cached is not None and time.monotonic() < self.expires:
                return self.cached
            report = json.loads(self.report_path.read_text(encoding='utf-8-sig'))
            snapshot = build_snapshot(report)
            # Coverage is optional. Never present an old recording session as live reception.
            evidence = {}
            # Archive groups follow whitelist filenames, not necessarily market suffixes.
            for latest in self.archive_root.glob('*/*/coverage_*.json'):
                try:
                    coverage = json.loads(latest.read_text(encoding='utf-8-sig'))
                    if report.get('recording_session_id') and coverage.get('session_id') != report['recording_session_id']:
                        continue
                    stamp = datetime.fromisoformat(coverage['updated_at']).timestamp()
                    started = datetime.fromisoformat(coverage['started_at']).timestamp()
                    if abs(time.time() - stamp) > 30 or started > float(snapshot['updated_at']) + 30:
                        continue
                    for symbol, recorded in coverage.get('symbols', {}).items():
                        if symbol not in evidence or stamp > evidence[symbol]['updated_at']:
                            evidence[symbol] = dict(updated_at=stamp, recorded=recorded)
                except (OSError, ValueError, KeyError, TypeError):
                    continue
            for row in snapshot['rows']:
                source = evidence.get(row['symbol'])
                if source:
                    row['reception_updated_at'] = source['updated_at']
                    recorded = source['recorded']
                    row['received'] = {feed: recorded[feed.lower()].get('last_received_ns')
                                       for feed in FEEDS if feed.lower() in recorded}
            # A displayed volume is valid only with a timestamp for today's query.
            today = datetime.now(timezone(timedelta(hours=8))).date()
            for row in snapshot['rows']:
                stamp = row.get('volume_updated_at')
                if not stamp:
                    row['volume'] = None
                    row['volume_state'] = 'unknown'
                elif datetime.fromtimestamp(stamp, timezone(timedelta(hours=8))).date() != today:
                    row['volume'] = None
                    row['volume_state'] = 'historical'
                else:
                    row['volume_state'] = 'stale' if time.time()-stamp > 120 else 'fresh'
            summarize_reception(snapshot)
            snapshot['historical_priority'] = report.get('historical_priority')
            snapshot['discovery_progress'] = report.get('discovery_progress')
            try:
                cache = json.loads(self.report_path.with_name('historical_volume_cache.json').read_text(encoding='utf-8-sig'))
                historical = {}
                for market, meta in (report.get('historical_priority') or {}).items():
                    entry = cache.get(market, {})
                    if meta.get('source') not in ('database','cache') or entry.get('reference_date') != meta.get('reference_date'):
                        continue
                    ranked = sorted(entry.get('volumes',{}).items(), key=lambda pair:(-pair[1],pair[0]))
                    historical.update({symbol:dict(volume=volume, rank=i+1, reference_date=entry['reference_date'])
                                       for i,(symbol,volume) in enumerate(ranked)})
                for row in snapshot['rows']:
                    row['historical'] = historical.get(row['symbol'])
            except (OSError, ValueError, KeyError, TypeError):
                pass
            snapshot['volume_query_stats'] = None
            try:
                stats = json.loads(self.report_path.with_name('volume_query_stats.json').read_text(encoding='utf-8-sig'))
                if abs(time.time()-stats['updated_at']) <= 30:
                    snapshot['volume_query_stats'] = stats
                    for row in snapshot['rows']:
                        row['volume_query'] = stats.get('symbol_status', {}).get(row['symbol'])
            except (OSError, ValueError, KeyError, TypeError):
                pass
            snapshot['served_at'] = time.time()
            snapshot['stale'] = time.time() - float(snapshot['updated_at'] or 0) > 30
            snapshot['tos_snapshot'] = report.get('tos_snapshot')
            snapshot['snapshot_jobs'] = recent_jobs(queue_directory(self.control_path))
            self.cached = json.dumps(snapshot, ensure_ascii=False, allow_nan=False).encode('utf-8')
            self.expires = time.monotonic() + 2
            return self.cached


class Handler(BaseHTTPRequestHandler):
    store = None

    def log_message(self, *args):
        pass

    def do_POST(self):
        host = self.headers.get('Host', '')
        origin = self.headers.get('Origin')
        if (host.split(':')[0] not in ('127.0.0.1', 'localhost')
                or (origin and origin != 'http://' + host)
                or self.headers.get('Content-Type', '').split(';')[0] != 'application/json'):
            self.send_error(403)
            return
        route = urlparse(self.path).path
        if route not in ('/api/control', '/api/tos-snapshots'):
            self.send_error(404)
            return
        try:
            length = int(self.headers.get('Content-Length', 0))
            if not 0 < length <= (32768 if route == '/api/tos-snapshots' else 1024):
                raise ValueError('无效的请求长度')
            changes = json.loads(self.rfile.read(length))
            if not isinstance(changes, dict):
                raise ValueError('无效的控制参数')
            if route == '/api/tos-snapshots':
                if set(changes) != {'symbols'}:
                    raise ValueError('只允许提交股票代码列表')
                data = dict(job=self.store.queue_tos_snapshots(changes['symbols']), message='快照任务已排队，等待 Hub 请求')
                status = 202
            else:
                data = dict(controls=self.store.update_controls(changes), message='指令已保存，等待 Hub 应用')
                status = 200
        except (OSError, ValueError, TypeError) as exc:
            data, status = dict(error=str(exc)), 400
        body = json.dumps(data, ensure_ascii=False).encode('utf-8')
        self.send_response(status)
        self.send_header('Content-Type', 'application/json; charset=utf-8')
        self.send_header('Cache-Control', 'no-store')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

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
    parser = argparse.ArgumentParser(description='本机股票订阅查询页面与请求暂停控制')
    parser.add_argument('--port', type=int, default=8096)
    parser.add_argument('--report', type=Path, default=ROOT / 'logs/subscription_status.json')
    parser.add_argument('--archive-root', type=Path, default=ROOT / 'market_archive')
    parser.add_argument('--control-file', type=Path, default=ROOT / 'logs/api_control.json')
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
    Handler.store = SnapshotStore(args.report, args.archive_root, args.control_file)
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
