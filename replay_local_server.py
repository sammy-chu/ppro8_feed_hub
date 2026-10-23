"""本地 SQLite 回放 HTTP 服务（仅绑定本机回环地址 127.0.0.1）。"""
import argparse
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from replay_data import list_archives

ALLOWED_HOSTS = {'127.0.0.1', 'localhost'}
INDEX_FILE = Path(__file__).resolve().parent / 'public' / 'sqlite-replay.html'


class ReplayHandler(BaseHTTPRequestHandler):
    index_html = b''
    recordings = ''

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
        self.send_response(200)
        self.send_header('Content-Type', 'text/html; charset=utf-8')
        self.send_header('Content-Length', str(len(self.index_html)))
        self.end_headers()
        self.wfile.write(self.index_html)

    def do_GET(self):
        try:
            if not self._host_allowed():
                self._send_json(400, {'error': {'message': 'invalid host header'}})
                return
            if self.path == '/' or self.path == '/index.html':
                self._serve_index()
            elif self.path == '/api/health':
                self._send_json(200, {'status': 'ok'})
            elif self.path == '/api/catalog':
                self._send_json(200, list_archives(self.recordings))
            else:
                self._send_json(404, {'error': {'message': 'not found'}})
        except Exception:
            self._send_json(500, {'error': {'message': 'internal server error'}})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--recordings', default='market_archive/ipc_sessions')
    parser.add_argument('--port', type=int, default=18787)
    args = parser.parse_args()

    ReplayHandler.index_html = INDEX_FILE.read_bytes()
    ReplayHandler.recordings = args.recordings
    server = ThreadingHTTPServer(('127.0.0.1', args.port), ReplayHandler)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == '__main__':
    main()
