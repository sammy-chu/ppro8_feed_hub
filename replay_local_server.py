"""本地 SQLite 回放 HTTP 服务（仅绑定本机回环地址 127.0.0.1）。"""
import argparse
import json
import re
import sqlite3
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

from replay_data import build_initial_book, list_archives, parse_time, query_replay, ReplayLimitError

ALLOWED_HOSTS = {'127.0.0.1', 'localhost'}
INDEX_FILE = Path(__file__).resolve().parent / 'public' / 'sqlite-replay.html'
MAX_RANGE_NS = 10 * 60 * 1_000_000_000
MAX_EVENTS = 50000
QUERY_TIMEOUT_S = 10


class ReplayHandler(BaseHTTPRequestHandler):
    index_html = b''
    recordings = ''
    checkpoints = ''

    def log_message(self, fmt, *args):
        pass

    def _send_json(self, status, payload):
        body = json.dumps(payload, ensure_ascii=False, allow_nan=False).encode('utf-8')
        self.send_response(status)
        self.send_header('Content-Type', 'application/json; charset=utf-8')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _host_allowed(self):
        host = (self.headers.get('Host') or '').split(':')[0]
        return host in ALLOWED_HOSTS

    def _serve_index(self):
        body = INDEX_FILE.read_bytes()
        self.send_response(200)
        self.send_header('Cache-Control', 'no-store')
        self.send_header('Content-Type', 'text/html; charset=utf-8')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _serve_replay(self, params):
        def get(key):
            values = params.get(key)
            return values[0] if values else ''

        archive = get('archive')
        symbol = get('symbol').upper()
        start_str = get('start')
        end_str = get('end')

        # archive 白名单：32 位 hex 的会话标识，杜绝路径穿越。
        if not re.fullmatch(r'[0-9a-f]{32}', archive):
            self._send_json(404, {'error': {'message': 'unknown archive'}})
            return
        if not symbol or not start_str or not end_str:
            self._send_json(400, {'error': {'message': 'missing parameter'}})
            return
        try:
            start_ns = parse_time(start_str)
            end_ns = parse_time(end_str)
        except ValueError:
            self._send_json(400, {'error': {'message': '时间必须带时区，例如 2026-10-23T08:00:00+08:00'}})
            return
        if end_ns <= start_ns:
            self._send_json(400, {'error': {'message': 'end 必须晚于 start'}})
            return
        if end_ns - start_ns > MAX_RANGE_NS:
            self._send_json(400, {'error': {'message': '时间范围最多 10 分钟'}})
            return

        path = Path(self.recordings) / f'{archive}.sqlite3'
        if not path.is_file():
            self._send_json(404, {'error': {'message': 'unknown archive'}})
            return

        db = sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True)
        try:
            db.execute('PRAGMA query_only=ON')
            db.execute('BEGIN')
            if not db.execute('SELECT 1 FROM coverage WHERE symbol=? LIMIT 1', (symbol,)).fetchone():
                self._send_json(404, {'error': {'message': 'symbol not in archive'}})
                return
            if get('initial') == 'skip':
                # Sequential chunks carry the prior terminal book in the client.
                initial_book, rebuild_count, used_cp = [], 0, False
            else:
                initial_book, rebuild_count, used_cp = build_initial_book(
                    db, symbol, start_ns, max_events=MAX_EVENTS, timeout_s=QUERY_TIMEOUT_S,
                    checkpoint_dir=self.checkpoints, archive_id=archive)
            result = query_replay(db, symbol, start_ns, end_ns,
                                  max_events=MAX_EVENTS, timeout_s=QUERY_TIMEOUT_S)
        except ReplayLimitError as exc:
            self._send_json(413, {'error': {'message': str(exc), 'hint': '请缩小时间范围后重试'}})
            return
        finally:
            db.close()

        if not result['events'] and not result['trades'] and not initial_book:
            self._send_json(404, {'error': {'message': 'empty_range', 'hint': '该范围内没有有效事件'}})
            return

        warnings = [
            '仅 Type=0 成交计入；其他类型排除，不按价格数量去重真实成交。',
            '页面按毫秒合并显示；文件以 received_ns、event_seq 保留原始顺序。',
        ]
        if used_cp:
            warnings.append(f'已回填区间前盘口（检查点 + 补放 {rebuild_count} 条）；初始盘口完整性仍视为不完整。')
        elif initial_book:
            warnings.append(f'已回填区间前盘口，重建事件 {rebuild_count} 条；初始盘口完整性仍视为不完整。')
        else:
            warnings.append('区间前没有可回填的盘口，从空盘口应用区间内增量。')
        if not result['events'] and result['trades']:
            warnings.append('该区间只有成交，没有有效 L2 盘口。')
        payload = {
            'schema_version': 1,
            'symbol': symbol,
            'partial': True,
            'start_ns': str(start_ns),
            'initial_book': initial_book,
            'events': result['events'],
            'trades': result['trades'],
            'report': {
                'initial_book_complete': False,
                'rebuild_count': rebuild_count,
                'warnings': warnings,
                'counts': result['counts'],
            },
        }
        self._send_json(200, payload)

    def do_GET(self):
        try:
            if not self._host_allowed():
                self._send_json(400, {'error': {'message': 'invalid host header'}})
                return
            parsed = urlparse(self.path)
            if parsed.path == '/' or parsed.path == '/index.html':
                self._serve_index()
            elif parsed.path == '/api/health':
                self._send_json(200, {'status': 'ok'})
            elif parsed.path == '/api/catalog':
                self._send_json(200, list_archives(self.recordings))
            elif parsed.path == '/api/replay':
                self._serve_replay(parse_qs(parsed.query, keep_blank_values=True))
            else:
                self._send_json(404, {'error': {'message': 'not found'}})
        except Exception:
            self._send_json(500, {'error': {'message': 'internal server error'}})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--data-root', help='prepared replay bundle root (resolved once at startup)')
    parser.add_argument('--recordings', default='market_archive/ipc_sessions')
    parser.add_argument('--checkpoints', default='')
    parser.add_argument('--port', type=int, default=18787)
    args = parser.parse_args()

    if args.data_root:
        from prepare_replay_data import resolve_bundle
        args.recordings, args.checkpoints = resolve_bundle(args.data_root)

    ReplayHandler.index_html = INDEX_FILE.read_bytes()
    ReplayHandler.recordings = args.recordings
    ReplayHandler.checkpoints = args.checkpoints
    server = ThreadingHTTPServer(('127.0.0.1', args.port), ReplayHandler)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == '__main__':
    main()
