import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from export_replay_day import export_day
from replay_data import parse_time

class DayExportTest(unittest.TestCase):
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
