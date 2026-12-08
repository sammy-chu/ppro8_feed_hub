import json
from pathlib import Path
import tempfile
import threading
import unittest
from http.server import ThreadingHTTPServer
from urllib.request import urlopen

from amt_dashboard import View, apply_batch, handler_for, load_symbols
from amt_feature_service import Engine


class DashboardTests(unittest.TestCase):
    def test_symbol_file_deduplication(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)/'BL.txt'
            path.write_text('\ufeffaapl.nq\n#ignore\n AAPL.NQ\nNVDA.NQ,extra\n\n', encoding='utf-8')
            self.assertEqual(load_symbols(path), ['AAPL.NQ', 'NVDA.NQ'])

    def test_batch_tail_blocks_minute_close_until_drained(self):
        e = Engine('TEST', '.01', 'UTC')
        e.s.update(cursor='1-0', last_minute=60)
        minutes, pending = apply_batch(e, [('1-0', {})], [('3-0', {})], [('2-0', {})], 125, 1)
        self.assertTrue(pending)
        self.assertEqual(minutes, [])
        self.assertEqual(e.s['last_minute'], 60)
        minutes, pending = apply_batch(e, [('1-0', {})], [('3-0', {})], [('3-0', {})], 125, 1)
        self.assertFalse(pending)
        self.assertEqual([b for b, _ in minutes], [120])

    def test_recreated_stream_resets_before_rereading(self):
        e = Engine('TEST', '.01', 'UTC')
        e.s['cursor'] = '100-0'
        _, pending = apply_batch(e, [('1-0', {})], [('2-0', {})], [], 125, 100)
        self.assertTrue(pending)
        self.assertEqual(e.s['cursor'], '0-0')
        self.assertEqual(e.s['gap_at'], 125)

    def test_http_page_api_and_no_arbitrary_files(self):
        view = View(['AAPL.NQ', 'NVDA.NQ'])
        server = ThreadingHTTPServer(('127.0.0.1', 0), handler_for(view))
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        base = f'http://127.0.0.1:{server.server_port}'
        try:
            with urlopen(base+'/api/amt') as response:
                result = json.load(response)
                self.assertEqual(result['symbols'], view.symbols)
                self.assertEqual(response.headers['Cache-Control'], 'no-store')
            with urlopen(base+'/') as response:
                self.assertIn('AMT 实时特征', response.read().decode())
            with urlopen(base+'/market-state.html') as response:
                self.assertIn('AMT 市场状态识别', response.read().decode())
            from urllib.error import HTTPError
            with self.assertRaises(HTTPError):
                urlopen(base+'/BL.txt')
        finally:
            server.shutdown()
            server.server_close()
            thread.join()


if __name__ == '__main__':
    unittest.main()
