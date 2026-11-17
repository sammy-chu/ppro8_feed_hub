import ast
import json
import logging
from pathlib import Path
import tempfile
import threading
import time
import unittest
import zlib
from unittest.mock import patch

from l2_raw_recorder import L2RawRecorder
from callback_diagnostics import timed_lock
from detection_common.quote_history import QuoteHistory


class RecorderTests(unittest.TestCase):
    def read(self, folder):
        return [json.loads(line) for path in sorted(Path(folder).rglob('*.jsonl'))
                for line in path.read_text(encoding='utf-8').splitlines()]

    def test_duplicates_delete_rotation_and_drain(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            recorder = L2RawRecorder(folder, ['ACN.BL'], queue_size=2, max_open_files=1)
            # UTC 16:00 is midnight of next day in Shanghai.
            for ns in (1792511999000000000, 1792512000000000000):
                for volume in ('10', '0', '0'):
                    recorder.record('ACN.BL', ' original message ', {'Volume': volume}, ns)
            self.assertFalse(recorder.record('OTHER.BL', 'ignored', {}))
            recorder.close()
            rows = self.read(folder)
            self.assertEqual(len(rows), 6)
            self.assertEqual(sorted(r['event_seq'] for r in rows), list(range(1, 7)))
            self.assertEqual(sum(r['fields']['Volume'] == '0' for r in rows), 4)
            self.assertTrue(all(r['raw'] == ' original message ' for r in rows))
            self.assertEqual({p.parent.parent.name for p in Path(folder).rglob('*.jsonl')},
                             {'2026-10-20', '2026-10-21'})

    def test_internal_space_symbol_records_both_feeds(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            recorder = L2RawRecorder(folder, ['GGI U.BL'], feeds=('l2', 'tos'))
            for feed in ('l2', 'tos'):
                self.assertTrue(recorder.record('GGI U.BL', 'message', {}, feed=feed))
            recorder.close()
            recorder.write_coverage()
            rows = self.read(folder)
            self.assertEqual(len(rows), 2)
            self.assertEqual({r['symbol'] for r in rows}, {'GGI U.BL'})
            self.assertEqual({p.parent.name for p in Path(folder).rglob('*.jsonl')}, {'GGI U.BL'})
            report = json.loads(next(Path(folder).rglob('coverage_*.json')).read_text())
            self.assertEqual(report['symbols']['GGI U.BL']['tos']['written'], 1)

    def test_unsafe_symbols_are_named_and_rejected(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            for symbol in ('../A.BL', 'A/BL', 'A\\BL', '..', 'A.BL ', ' A.BL', 'A:BL'):
                with self.subTest(symbol=symbol):
                    with self.assertRaises(ValueError) as caught:
                        L2RawRecorder(folder, [symbol])
                    self.assertIn(repr(symbol), str(caught.exception))

    def test_shards_bound_file_opens_and_preserve_all_symbols(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            symbols = [f'S{i}.BL' for i in range(500)]
            recorder = L2RawRecorder(folder, symbols, feeds=('l2', 'tos'), shards=4, max_open_files=8)
            real_open = Path.open
            opened = []
            def counted_open(path, *args, **kw):
                if args and args[0] == 'ab':
                    opened.append(path)
                return real_open(path, *args, **kw)
            with patch.object(Path, 'open', counted_open):
                for symbol in symbols:
                    for feed in ('l2', 'tos'):
                        recorder.record(symbol, 'message', {}, received_ns=1792460786000000000, feed=feed)
                recorder.close()
            self.assertLessEqual(len(opened), 8)
            rows = self.read(folder)
            self.assertEqual(len(rows), 1000)
            self.assertEqual({r['symbol'] for r in rows}, set(symbols))
            self.assertEqual(sorted(r['event_seq'] for r in rows), list(range(1, 1001)))
            self.assertTrue(all(p.parent.name == '_shards' for p in opened))
            recorder.write_coverage(transport={'7433': {'dropped': 7, 'queue_size': 8000}})
            for path in Path(folder).rglob('coverage_*.json'):
                report = json.loads(path.read_text())
                self.assertEqual(report['storage']['layout'], 'sharded')
                self.assertEqual(report['storage']['shards'], 4)
                self.assertEqual(report['transport']['7433']['dropped'], 7)

    def test_parallel_producers(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            recorder = L2RawRecorder(folder, ['ACN.BL'], queue_size=2)
            def submit():
                for _ in range(30):
                    recorder.record('ACN.BL', 'same', {})
            threads = [threading.Thread(target=submit) for _ in range(3)]
            for t in threads: t.start()
            for t in threads: t.join()
            recorder.close()
            rows = self.read(folder)
            self.assertEqual([r['event_seq'] for r in rows], list(range(1, 91)))

    def test_blocked_symbol_does_not_block_other_partition_or_report(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            recorder = L2RawRecorder(folder, ['A.BL', 'B.BL'])
            index = lambda symbol: zlib.crc32(symbol.encode()) % len(recorder._producer_locks)
            self.assertNotEqual(index('A.BL'), index('B.BL'))
            lock = recorder._producer_locks[index('A.BL')]
            done = threading.Event()
            lock.acquire()
            blocked = threading.Thread(target=recorder.record, args=('A.BL', 'a', {}))
            independent = threading.Thread(target=lambda: (recorder.record('B.BL', 'b', {}), done.set()))
            reported = threading.Event()
            reporter = threading.Thread(target=lambda: (recorder.write_coverage(), reported.set()))
            try:
                blocked.start()
                independent.start()
                reporter.start()
                self.assertTrue(done.wait(2), 'Other partition was serialized behind the blocked producer')
                self.assertTrue(reported.wait(2), 'Coverage report waited for a producer lock')
            finally:
                lock.release()
                for thread in (blocked, independent, reporter):
                    thread.join(3)
                recorder.close()
            self.assertEqual(len(self.read(folder)), 2)

    def test_close_waits_for_inflight_enqueue_then_drains(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            recorder = L2RawRecorder(folder, ['A.BL'])
            entered, release, closed = threading.Event(), threading.Event(), threading.Event()
            put = recorder._queue.put
            def delayed_put(*args, **kwargs):
                entered.set()
                release.wait(3)
                return put(*args, **kwargs)
            with patch.object(recorder._queue, 'put', delayed_put):
                producer = threading.Thread(target=recorder.record, args=('A.BL', 'inflight', {}))
                closer = threading.Thread(target=lambda: (recorder.close(), closed.set()))
                producer.start()
                try:
                    self.assertTrue(entered.wait(2))
                    closer.start()
                    self.assertFalse(closed.wait(0.05))
                finally:
                    release.set()
                    producer.join(3)
                    if closer.ident is not None:
                        closer.join(3)
            self.assertTrue(closed.is_set())
            self.assertEqual(len(self.read(folder)), 1)
            self.assertFalse(recorder.record('A.BL', 'after close', {}))

    def test_many_symbols_concurrent_sequences_are_unique(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            symbols = [f'S{i}.BL' for i in range(32)]
            recorder = L2RawRecorder(folder, symbols, queue_size=20, shards=4)
            def submit(symbol):
                for i in range(100):
                    recorder.record(symbol, str(i), {})
            threads = [threading.Thread(target=submit, args=(symbol,)) for symbol in symbols]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(10)
            recorder.close()
            rows = self.read(folder)
            self.assertEqual(len(rows), 3200)
            self.assertEqual(sorted(r['event_seq'] for r in rows), list(range(1, 3201)))
            for symbol in symbols:
                selected = [r for r in rows if r['symbol'] == symbol]
                self.assertEqual([int(r['raw']) for r in selected], list(range(100)))
            recorder.write_coverage()
            report = json.loads(next(Path(folder).rglob('coverage_*.json')).read_text())
            self.assertEqual(report['summary']['l2']['accepted'], 3200)
            self.assertEqual(report['summary']['l2']['written'], 3200)

    def test_prequeued_events_are_written_in_file_batches(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            with patch.object(threading.Thread, 'start'):
                recorder = L2RawRecorder(folder, ['A.BL', 'B.BL'], feeds=('l2', 'tos'),
                                         queue_size=500, shards=2, batch_size=200)
            for i in range(40):
                for symbol in ('A.BL', 'B.BL'):
                    for feed in ('l2', 'tos'):
                        recorder.record(symbol, str(i), {}, received_ns=1792460786000000000, feed=feed)
            real_open = Path.open
            writes = []
            class Tracked:
                def __init__(self, handle):
                    self.handle = handle
                def __getattr__(self, name):
                    return getattr(self.handle, name)
                def write(self, data):
                    writes.append(len(data))
                    return self.handle.write(data)
            def tracked_open(path, *args, **kwargs):
                handle = real_open(path, *args, **kwargs)
                return Tracked(handle) if args and args[0] == 'ab' else handle
            recorder._closed = True
            with patch.object(Path, 'open', tracked_open):
                recorder._run()
            recorder.check_health()
            self.assertEqual(recorder.writer_stats['batches'], 1)
            self.assertLessEqual(len(writes), 4)
            self.assertEqual(recorder.written, 160)
            self.assertEqual(recorder.inflight, 0)
            rows = self.read(folder)
            self.assertEqual(len(rows), 160)
            for symbol in ('A.BL', 'B.BL'):
                for feed in ('l2_raw', 'tos_raw'):
                    self.assertEqual([int(r['raw']) for r in rows if r['symbol'] == symbol and r['type'] == feed], list(range(40)))
            recorder.write_coverage()
            report = json.loads(next(Path(folder).rglob('coverage_*.json')).read_text())
            self.assertEqual(report['writer']['inflight'], 0)
            self.assertGreater(report['writer']['fsync_count'], 0)

    def test_write_failure_is_reported(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            recorder = L2RawRecorder(folder, ['ACN.BL'])
            with patch.object(Path, 'open', side_effect=OSError('disk full')):
                with self.assertLogs('l2_raw_recorder', level='ERROR'):
                    recorder.record('ACN.BL', 'message', {})
                    with self.assertRaises(RuntimeError):
                        recorder.close()

    def test_all_feeds_coverage_and_restart_files(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            subscriptions = [dict(symbol='A.BL', feedtype=feed, output=True, error=None)
                             for feed in ('L2', 'TOS')]
            for _ in range(2):
                recorder = L2RawRecorder(folder, ['A.BL', 'B.BL'], feeds=('l2', 'tos'), max_open_files=1)
                recorder.record('A.BL', 'delete', {'Volume': '0'})
                recorder.record('A.BL', 'snapshot', {'Type': '2'}, feed='tos')
                recorder.record('A.BL', 'live', {'Type': '0'}, feed='tos')
                recorder.close()
                recorder.write_coverage(subscriptions)
            rows = self.read(folder)
            self.assertEqual(len(rows), 6)
            self.assertEqual({r['type'] for r in rows}, {'l2_raw', 'tos_raw'})
            self.assertEqual(len({r['session_id'] for r in rows}), 2)
            reports = list(Path(folder).rglob('coverage_*.json'))
            self.assertEqual(len(reports), 2)
            for path in reports:
                report = json.loads(path.read_text(encoding='utf-8'))
                self.assertEqual(report['state'], 'closed')
                self.assertEqual(report['symbols']['A.BL']['tos']['written'], 2)
                self.assertEqual(report['symbols']['A.BL']['tos']['accepted'], 2)
                self.assertEqual(report['symbols']['B.BL']['l2']['status'], 'not_configured')
                self.assertIsNone(report['symbols']['B.BL']['l2']['first_received_ns'])

    def test_configured_without_reception(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            recorder = L2RawRecorder(folder, ['A.BL'], feeds=('l2', 'tos'))
            recorder.close()
            recorder.write_coverage([dict(symbol='A.BL', feedtype='L2', output=True)])
            report = json.loads(next(Path(folder).rglob('coverage_*.json')).read_text())
            self.assertEqual(report['symbols']['A.BL']['l2']['status'], 'configured_no_messages')
            self.assertEqual(report['symbols']['A.BL']['tos']['accepted'], 0)

    def test_hub_tos_records_snapshot_invalid_and_duplicates_before_filtering(self):
        source = Path(__file__).resolve().parents[1] / 'ppro8_feed_hub.py'
        tree = ast.parse(source.read_text(encoding='utf-8'))
        fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == '_on_tos')
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            recorder = L2RawRecorder(folder, ['A.BL'], feeds=('l2', 'tos'))
            flushed = []
            ns = dict(time=time, _l2_raw_recorder=recorder, _tos_buf=[],
                      _tos_buf_lock=threading.Lock(), _TOS_BUF_SIZE=1,
                      _flush_tos_buf=lambda rows: flushed.extend(rows),
                      _tos_last_flush=[0], _quote_history=QuoteHistory())
            ns['_mark_snapshot_seen'] = lambda symbol: None
            exec(compile(ast.Module(body=[fn], type_ignores=[]), '<hub callback>', 'exec'), ns)
            live = ' Symbol=A.BL,Message=TOS,Price=4.10,Size=50,Type=0 '
            lines = [live, live, live.replace('Type=0', 'Type=1'), live.replace('Type=0', 'Type=2'), live.replace('Type=0', 'Type=3'), live.replace('Price=4.10', 'Price=bad')]
            ns['_on_tos']('\n'.join(lines))
            recorder.close()
            rows = self.read(folder)
            self.assertEqual([r['raw'] for r in rows], lines)
            self.assertEqual(len(flushed), 2)
            self.assertEqual(len({r['received_ns'] for r in rows}), 1)

    def test_error_coverage_retains_unwritten_count(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            recorder = L2RawRecorder(folder, ['A.BL'], feeds=('l2', 'tos'))
            with patch.object(Path, 'open', side_effect=OSError('disk full')):
                with self.assertLogs('l2_raw_recorder', level='ERROR'):
                    recorder.record('A.BL', 'message', {}, feed='tos')
                    with self.assertRaises(RuntimeError):
                        recorder.close()
            recorder.write_coverage()
            report = json.loads(next(Path(folder).rglob('coverage_*.json')).read_text())
            self.assertEqual(report['state'], 'error')
            self.assertEqual(report['summary']['tos']['accepted'], 1)
            self.assertEqual(report['summary']['tos']['written'], 0)
            self.assertIn('disk full', report['error'])

    def test_hub_l1_records_original_messages_before_numeric_parse(self):
        source = Path(__file__).resolve().parents[1] / 'ppro8_feed_hub.py'
        tree = ast.parse(source.read_text(encoding='utf-8'))
        fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == '_on_l2_l1')
        with tempfile.TemporaryDirectory() as folder:
            recorder = L2RawRecorder(folder, ['ACN.BL'], feeds=('l1', 'l2', 'tos'))
            flushed = []
            ns = dict(time=time, timed_lock=timed_lock, _l2_raw_recorder=recorder, _l2l1_buf=[],
                      _l2l1_buf_lock=threading.Lock(), _L2L1_BUF_SIZE=1,
                      _flush_l2l1_buf=lambda rows: flushed.extend(rows), _quote_history=QuoteHistory())
            ns['_mark_snapshot_seen'] = lambda symbol: None
            exec(compile(ast.Module(body=[fn], type_ignores=[]), '<hub callback>', 'exec'), ns)
            raw = 'LocalTime=08:00:00,Message=L1,Symbol=ACN.BL,BidPrice=28.81,AskPrice=28.90'
            malformed = raw.replace('Message=L1', 'Message=L1DB').replace('28.81', 'bad')
            ns['_on_l2_l1'](raw + '\n' + malformed)
            recorder.close()
            rows = self.read(folder)
            self.assertEqual([r['raw'] for r in rows], [raw, malformed])
            self.assertTrue(all(r['type'] == 'l1_raw' for r in rows))
            self.assertEqual(rows[1]['fields']['Message'], 'L1DB')
            self.assertEqual(rows[1]['fields']['BidPrice'], 'bad')
            self.assertEqual(rows[0]['received_ns'], rows[1]['received_ns'])
            self.assertTrue(flushed)

    def test_hub_records_before_numeric_parse(self):
        source = Path(__file__).resolve().parents[1] / 'ppro8_feed_hub.py'
        tree = ast.parse(source.read_text(encoding='utf-8'))
        fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == '_on_l2_l1')
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            recorder = L2RawRecorder(folder, ['ACN.BL'])
            flushed = []
            ns = dict(time=time, timed_lock=timed_lock, _l2_raw_recorder=recorder, _l2l1_buf=[],
                      _l2l1_buf_lock=threading.Lock(), _L2L1_BUF_SIZE=1,
                      _flush_l2l1_buf=lambda rows: flushed.extend(rows), _quote_history=QuoteHistory())
            ns['_mark_snapshot_seen'] = lambda symbol: None
            exec(compile(ast.Module(body=[fn], type_ignores=[]), '<hub callback>', 'exec'), ns)
            raw = 'Symbol=ACN.BL,Message=L2,Side=B,Mmid=TEST,Price=234.5,Volume=0,SequenceNumber=1'
            malformed = raw.replace('Volume=0', 'Volume=bad')
            ns['_on_l2_l1'](raw + '\n' + malformed)
            recorder.close()
            rows = self.read(folder)
            self.assertEqual([r['raw'] for r in rows], [raw, malformed])
            self.assertEqual(len(flushed), 1)
            self.assertEqual(flushed[0][5], 0)


if __name__ == '__main__':
    unittest.main()
