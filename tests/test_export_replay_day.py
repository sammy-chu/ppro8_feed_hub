import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from export_replay_day import export_day, export_batch
from replay_data import parse_time

class DayExportTest(unittest.TestCase):
    def test_batch_symbols_dates_and_empty_days(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root/'source.sqlite3'
            with sqlite3.connect(source) as db:
                db.executescript('CREATE TABLE metadata(key TEXT,value TEXT); CREATE TABLE events(seq INTEGER,symbol TEXT,feed TEXT,received_ns INTEGER,fields_json TEXT);')
                for seq, (symbol, day) in enumerate([('X', '2026-10-23'), ('Y', '2026-10-24')]):
                    db.execute('INSERT INTO events VALUES (?,?,?,?,?)', (seq, symbol, 'l2',
                        parse_time(day+'T12:00:00+08:00'), json.dumps(dict(Side='A', Price='10', Volume='1'))))
            db.close()
            out = root/'batch'
            result = export_batch([source], out, ['x', 'Y', 'X'], '2026-10-23', '2026-10-24')
            self.assertEqual([p['directory'] for p in result['packages']], ['X_2026-10-23', 'Y_2026-10-24'])
            self.assertEqual(len(result['skipped']), 2)
            self.assertEqual(json.loads((out/'batch_manifest.json').read_text()), result)
            for package in result['packages']:
                manifest = json.loads((out/package['directory']/'manifest.json').read_text())
                self.assertEqual(manifest['symbol'], package['symbol'])
                self.assertEqual(manifest['date'], package['date'])
            messages = []
            all_result = export_batch([source], root/'all', None, '2026-10-23',
                                      '2026-10-23', progress=messages.append)
            self.assertEqual([p['symbol'] for p in all_result['packages']], ['X'])
            self.assertTrue(any('Discovered 1 symbols' in m for m in messages))
            self.assertTrue(any('[1/1] 100.0%' in m for m in messages))
            self.assertTrue(any('rows [1/1]' in m for m in messages))
            empty = export_batch([source], root/'empty', None, '2026-10-25', '2026-10-25')
            self.assertEqual(empty, dict(packages=[], skipped=[]))
            with self.assertRaises(FileExistsError):
                export_batch([source], out, ['X'], '2026-10-23', '2026-10-24')

    def test_batch_failure_cleanup_and_validation(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)/'batch'
            with self.assertRaises(ValueError):
                export_batch([], out, ['X'], '2026-10-24', '2026-10-23')
            with self.assertRaises(ValueError):
                export_batch([], out, ['../X'], '2026-10-23', '2026-10-24')
            with self.assertRaises(sqlite3.OperationalError):
                export_batch([Path(tmp)/'missing.sqlite3'], out, ['X'], '2026-10-23', '2026-10-24')
            self.assertEqual(list(Path(tmp).iterdir()), [])

    def test_multi_archive_order_dedup_boundaries_and_seed(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp); sources=[]
            base=parse_time('2026-10-23T00:00:00+08:00')
            for index,session in enumerate(['a','a','b']):
                path=root/f'{index}.sqlite3';sources.append(path)
                db=sqlite3.connect(path)
                db.executescript('CREATE TABLE metadata(key TEXT,value TEXT); CREATE TABLE events(seq INTEGER,symbol TEXT,feed TEXT,received_ns INTEGER,fields_json TEXT);')
                db.execute('INSERT INTO metadata VALUES (?,?)',('hello',json.dumps(dict(session_id=session))))
                for seq,delta in [(1,0),(2,1),(3,86400*10**9)]:
                    db.execute('INSERT INTO events VALUES (?,?,?,?,?)',(seq,'X','l2',base+delta+(10 if session=='b' else 0),json.dumps(dict(Side='A',Price='10',Volume=str(seq)))))
                db.commit();db.close()
            out=root/'out';m=export_day(sources,out,'X','2026-10-23',max_events=1)
            self.assertEqual(m['counts']['duplicate_archive_rows'],2)
            self.assertEqual(m['counts']['l2_exported'],4)
            chunks=[json.loads((out/c['file']).read_text()) for c in m['chunks']]
            self.assertEqual(chunks[1]['initial_book'][0]['volume'],1)
            self.assertEqual(chunks[2]['initial_book'],[])
            self.assertEqual([c['session_id'] for c in chunks],['a','a','b','b'])
            with self.assertRaises(FileExistsError): export_day(sources,out,'X','2026-10-23')

    def test_failed_export_does_not_publish(self):
        with tempfile.TemporaryDirectory() as tmp:
            out=Path(tmp)/'out'
            with self.assertRaises(ValueError): export_day([],out,'X','2026-10-23')
            self.assertFalse(out.exists())
            self.assertEqual(list(Path(tmp).iterdir()),[])
