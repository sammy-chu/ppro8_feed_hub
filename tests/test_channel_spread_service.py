import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch
from channel_spread_service import SpreadScanner, load_symbols


class Pipe:
    def __init__(self, client): self.client, self.keys = client, []
    def hgetall(self, key): self.keys.append(key)
    def execute(self):
        self.client.calls += 1
        if self.client.calls == self.client.fail_at: raise RuntimeError('failure')
        return [self.client.books.get(key, {}) for key in self.keys]


class FakeRedis:
    def __init__(self):
        self.calls, self.fail_at = 0, -1
        now = str(time.time())
        self.books = {'ppro8:l1:A': {'bid': '11', 'ask': '12', 'volume': '1234'},
                      'ppro8:l2:A:bids': {'10|BRUC': '1,1,,,'+now, '11|BLUE': '2,1,,,'+now},
                      'ppro8:l2:A:asks': {'12|BRUC': '3,1,,,'+now, '13|BLUE': '4,1,,,'+now}}
    def pipeline(self, transaction=False): return Pipe(self)
    def get(self, key): return '123'


class ScannerTests(unittest.TestCase):
    def test_complete_then_failure_preserves_complete_snapshot(self):
        client = FakeRedis()
        scanner = SpreadScanner(client, ['A'] + [str(i) for i in range(200)])
        scanner.scan()
        snap = scanner.get_snapshot()
        self.assertEqual(client.calls, 2)
        self.assertEqual(snap['status'], 'ok')
        self.assertEqual(snap['bid_missing'], 200)
        self.assertEqual(snap['ask_missing'], 200)
        self.assertEqual(snap['bid_l1_missing'], 200)
        self.assertEqual(snap['ask_l1_missing'], 200)
        self.assertEqual({x['side'] for x in snap['rows']}, {'bid', 'ask'})
        self.assertTrue(all(x['volume'] == '1234' for x in snap['rows']))
        client.fail_at = 4
        with self.assertLogs(level='ERROR'):
            scanner.scan()
        failed = scanner.get_snapshot()
        self.assertEqual(failed['status'], 'error')
        self.assertEqual(failed['rows'], snap['rows'])
        self.assertEqual(failed['completed_at'], snap['completed_at'])

    def test_initial_failure_and_validation(self):
        client = FakeRedis(); client.fail_at = 1
        scanner = SpreadScanner(client, ['A'])
        with self.assertLogs(level='ERROR'): scanner.scan()
        self.assertEqual(scanner.get_snapshot()['status'], 'error')
        self.assertNotIn('completed_at', scanner.get_snapshot())
        for interval in (0, -1, float('nan')):
            with self.assertRaises(ValueError): SpreadScanner(client, ['A'], interval=interval)
        with self.assertRaises(ValueError): SpreadScanner(client, [])

    def test_symbols(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / 'symbols.txt'
            path.write_text('\ufeffa.bl,extra\n # comment\nA.BL\nB.BL\n', encoding='utf-8')
            self.assertEqual(load_symbols(path), ['A.BL', 'B.BL'])


if __name__ == '__main__': unittest.main()

class ApiTests(unittest.TestCase):
    def test_snapshot_states_and_unknown_path(self):
        import json
        import threading
        from http.server import ThreadingHTTPServer
        from urllib.request import urlopen
        from urllib.error import HTTPError
        from channel_spread_service import make_handler
        scanner = SpreadScanner(FakeRedis(), ['A'])
        server = ThreadingHTTPServer(('127.0.0.1', 0), make_handler(scanner))
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        url = f'http://127.0.0.1:{server.server_port}'
        try:
            with urlopen(url + '/channel-spreads') as response:
                self.assertEqual(response.status, 200)
                self.assertIn('text/html', response.headers['Content-Type'])
                self.assertIn('通道买卖差价', response.read().decode('utf-8-sig'))
            with self.assertRaises(HTTPError) as error:
                urlopen(url + '/api/channel-spreads')
            self.assertEqual(error.exception.code, 503)
            self.assertEqual(json.load(error.exception)['status'], 'starting')
            scanner.scan()
            with urlopen(url + '/api/channel-spreads') as response:
                self.assertEqual(response.status, 200)
                self.assertEqual(response.headers['Cache-Control'], 'no-store')
                self.assertIn('charset=utf-8', response.headers['Content-Type'])
                self.assertEqual(json.load(response)['status'], 'ok')
            scanner.client.fail_at = scanner.client.calls + 1
            with self.assertLogs(level='ERROR'): scanner.scan()
            with self.assertRaises(HTTPError) as error:
                urlopen(url + '/api/channel-spreads')
            self.assertEqual(error.exception.code, 503)
            self.assertTrue(json.load(error.exception)['rows'])
            with self.assertRaises(HTTPError) as error:
                urlopen(url + '/missing')
            self.assertEqual(error.exception.code, 404)
        finally:
            server.shutdown(); server.server_close(); thread.join()

class SnapshotBatchTests(unittest.TestCase):
    def test_submit_deduplicates_and_revalidates(self):
        import time
        from unittest.mock import patch
        from channel_spread_service import SnapshotBatch
        scanner = SpreadScanner(FakeRedis(), ['A'])
        scanner.snapshot = {'status':'ok','rows':[{'symbol':'A','recv_a':str(time.time()-12000),'recv_b':str(time.time()-2)}]}
        batch = SnapshotBatch(scanner)
        with patch('channel_spread_service.threading.Thread') as thread:
            state = batch.submit(['A','A','B'])
            self.assertEqual(state['total'], 1)
            self.assertEqual(state['skipped'], 1)
            thread.return_value.start.assert_called_once()
        with self.assertRaises(ValueError): batch.submit(['A'])
        with self.assertRaises(ValueError): batch.submit(['B'])

    def test_missing_and_future_timestamps_rejected(self):
        import time
        from channel_spread_service import SnapshotBatch
        scanner = SpreadScanner(FakeRedis(), ['A'])
        scanner.snapshot = {'status':'ok','rows':[{'symbol':'A','recv_a':str(time.time()-12000),'recv_b':str(time.time()+200)}]}
        with self.assertRaises(ValueError): SnapshotBatch(scanner).submit(['A'])

    def test_age_threshold_revalidation(self):
        import time
        from unittest.mock import patch
        from channel_spread_service import SnapshotBatch
        scanner = SpreadScanner(FakeRedis(), ['A'])
        scanner.snapshot = {'status': 'ok', 'rows': [{'symbol':'A','recv_a':str(time.time()-5000),'recv_b':str(time.time()-2)}]}
        with patch('channel_spread_service.threading.Thread'):
            self.assertEqual(SnapshotBatch(scanner).submit(['A'], 3600)['total'], 1)
            with self.assertRaises(ValueError): SnapshotBatch(scanner).submit(['A'], 7200)
            with self.assertRaises(ValueError): SnapshotBatch(scanner).submit(['A'], 1)

class StaleQuoteTests(unittest.TestCase):
    def test_stale_excluded_before_best_quote(self):
        client = FakeRedis()
        now = time.time()
        client.books['ppro8:l2:A:bids'] = {'11|BLUE': f'2,1,,,{now-4000}', '10|BLUE': f'3,1,,,{now}', '9|BRUC': f'4,1,,,{now}'}
        scanner = SpreadScanner(client, ['A'])
        scanner.scan()
        rows = scanner.get_snapshot()['rows']
        row = next(row for row in rows if row['side'] == 'bid')
        self.assertEqual(row['price_a'], '10')
        self.assertEqual(scanner.stale_symbols, {'A'})

    def test_missing_timestamp_excluded(self):
        client = FakeRedis()
        client.books['ppro8:l2:A:bids'] = {'10|BRUC': '3', '11|BLUE': '2'}
        scanner = SpreadScanner(client, ['A'])
        scanner.scan()
        self.assertFalse(any(row['side']=='bid' for row in scanner.get_snapshot()['rows']))

    def test_auto_schedules_stale_once_and_honors_cooldown(self):
        from unittest.mock import patch
        from channel_spread_service import SnapshotBatch
        scanner = SpreadScanner(FakeRedis(), ['A'])
        scanner.snapshot = {'status':'ok','rows':[]}
        scanner.stale_symbols = {'A'}
        batch = SnapshotBatch(scanner)
        def stop_after_wait(_):
            scanner.stop_event.set()
            return True
        with patch.object(batch, 'run') as run, patch.object(scanner.stop_event, 'wait', side_effect=stop_after_wait):
            batch.auto_loop()
        run.assert_called_once_with(['A'])
        self.assertEqual(batch.get()['mode'], 'auto')
