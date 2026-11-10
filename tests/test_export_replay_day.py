import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from export_replay_day import export_day, export_batch, coverage_candidates
from replay_data import parse_time

class DayExportTest(unittest.TestCase):
    def test_coverage_skips_without_reading_events_and_handles_timezone(self):
        with sqlite3.connect(':memory:') as db:
            db.execute('CREATE TABLE coverage(day TEXT,symbol TEXT,feed TEXT,count INTEGER,first_ns INTEGER,last_ns INTEGER)')
            start=parse_time('2026-10-23T00:00:00-04:00')
            end=start+86400*10**9
            self.assertIsNone(coverage_candidates(db,start,end,'X'))
            db.executemany('INSERT INTO coverage VALUES (?,?,?,?,?,?)', [
                ('2026-10-24','X','l2',1,end-1,end-1),
                ('2026-10-24','Y','l2',1,end,end),
                ('2026-10-23','Z','l2',1,start-1,start-1)])
            self.assertEqual(coverage_candidates(db,start,end),{'X'})
            self.assertEqual(coverage_candidates(db,start,end,'Y'),set())
            self.assertEqual(coverage_candidates(db,start,end,'X'),{'X'})

    def test_irrelevant_coverage_avoids_event_table_scan(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);source=root/'irrelevant.sqlite3'
            with sqlite3.connect(source) as db:
                # No events table: export must skip using coverage alone.
                db.execute('CREATE TABLE coverage(symbol TEXT,feed TEXT,count INTEGER,first_ns INTEGER,last_ns INTEGER)')
                ns=parse_time('2026-10-22T12:00:00+08:00')
                db.execute('INSERT INTO coverage VALUES (?,?,?,?,?)',('X','l2',1,ns,ns))
            db.close()
            messages=[]
            with self.assertRaisesRegex(ValueError,'no valid events'):
                export_day([source],root/'out','X','2026-10-23',progress=messages.append)
            self.assertTrue(any('coverage: no matching' in m for m in messages))

    def test_l1_events_seed_partial_updates_invalid_and_session_reset(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);source=root/'source.sqlite3'
            base=parse_time('2026-10-26T08:00:00+08:00')
            with sqlite3.connect(source) as db:
                db.executescript('CREATE TABLE metadata(key TEXT,value TEXT); CREATE TABLE events(seq INTEGER,symbol TEXT,feed TEXT,received_ns INTEGER,fields_json TEXT);')
                rows=[('l1',dict(Message='L1',BidPrice='15.1',AskPrice='15.2')),
                      ('l1',dict(Message='L1DB',Bid='15.15')),
                      ('l2',dict(Side='B',Price='15.1',Volume='2')),
                      ('l1',dict(BidPrice='NaN'))]
                for seq,(feed,fields) in enumerate(rows,1):
                    db.execute('INSERT INTO events VALUES (?,?,?,?,?)',(seq,'CWENE.TR',feed,base+seq*10**9,json.dumps(fields)))
            db.close()
            out=root/'out'
            m=export_day([source],out,'CWENE.TR','2026-10-26',max_events=1)
            self.assertEqual(m['counts']['l1_exported'],2)
            self.assertEqual(m['counts']['l1_invalid'],1)
            chunks=[json.loads((out/c['file']).read_text()) for c in m['chunks']]
            self.assertIsNone(chunks[0]['initial_l1'])
            self.assertEqual(chunks[0]['ordered_events'][0]['fields']['Message'],'L1')
            self.assertEqual(chunks[1]['initial_l1']['bid'],15.1)
            self.assertEqual(chunks[2]['initial_l1']['bid'],15.15)
            self.assertEqual(chunks[2]['initial_l1']['ask'],15.2)
            # L1-only symbols are included in automatic symbol discovery.
            batch=export_batch([source],root/'batch',None,'2026-10-26','2026-10-26')
            self.assertEqual(batch['packages'][0]['counts']['l1_exported'],2)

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

    def test_plus_symbols_export_automatically_and_explicitly(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root/'source.sqlite3'
            symbols = ['AAC+.BL', 'AMPX+.BL', 'BBAI+.BL', 'SOXL.BL']
            with sqlite3.connect(source) as db:
                db.executescript('CREATE TABLE metadata(key TEXT,value TEXT); CREATE TABLE events(seq INTEGER,symbol TEXT,feed TEXT,received_ns INTEGER,fields_json TEXT);')
                for seq, symbol in enumerate(symbols):
                    db.execute('INSERT INTO events VALUES (?,?,?,?,?)', (seq, symbol, 'l2',
                        parse_time('2026-10-30T12:00:00+08:00'),
                        json.dumps(dict(Side='A', Price='10', Volume='1'))))
            db.close()
            for mode, selection in [('all', None), ('explicit', [s.lower() for s in symbols])]:
                out = root/mode
                result = export_batch([source], out, selection, '2026-10-30', '2026-10-30')
                self.assertEqual({p['symbol'] for p in result['packages']}, set(symbols))
                self.assertEqual(result['skipped'], [])
                for package in result['packages']:
                    folder = out/package['directory']
                    manifest = json.loads((folder/'manifest.json').read_text())
                    self.assertEqual(manifest['symbol'], package['symbol'])
                    chunk = json.loads((folder/manifest['chunks'][0]['file']).read_text())
                    self.assertEqual(chunk['symbol'], package['symbol'])
                    self.assertEqual(len(chunk['ordered_events']), 1)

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
