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
