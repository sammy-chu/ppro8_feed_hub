import ast
import json
import logging
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from l2_raw_recorder import L2RawRecorder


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
                self.assertEqual(report['storage'], {'layout': 'sharded', 'shards': 4})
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
                      _tos_last_flush=[0], _current_l1_state={})
            exec(compile(ast.Module(body=[fn], type_ignores=[]), '<hub callback>', 'exec'), ns)
            live = ' Symbol=A.BL,Message=TOS,Price=4.10,Size=50,Type=0 '
            lines = [live, live, live.replace('Type=0', 'Type=2'), live.replace('Price=4.10', 'Price=bad')]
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

    def test_hub_records_before_numeric_parse(self):
        source = Path(__file__).resolve().parents[1] / 'ppro8_feed_hub.py'
        tree = ast.parse(source.read_text(encoding='utf-8'))
        fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == '_on_l2_l1')
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            recorder = L2RawRecorder(folder, ['ACN.BL'])
            flushed = []
            ns = dict(time=time, _l2_raw_recorder=recorder, _l2l1_buf=[],
                      _l2l1_buf_lock=threading.Lock(), _L2L1_BUF_SIZE=1,
                      _flush_l2l1_buf=lambda rows: flushed.extend(rows), _current_l1_state={})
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
