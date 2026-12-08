import json
import tempfile
import unittest
from pathlib import Path
from datetime import date,datetime,timezone,timedelta
from historical_volume_priority import load_history
from volume_polling import VolumePolling

class Cursor:
    def __init__(self): self.table=None;self.sql=[]
    def __enter__(self):return self
    def __exit__(self,*args):pass
    def execute(self,sql,params):
        self.sql.append((sql,params))
        self.table='TR' if 'daily_summary_tr' in sql else 'BL'
    def fetchone(self):return (date(2026,11,13),)
    def fetchall(self):return [('Z.BL',1000),('A.BL',10),('OTHER.BL',90000)] if self.table=='BL' else [('T.TR',200)]

class Connection:
    def __init__(self):self.cur=Cursor();self.closed=False
    def set_session(self,**kwargs):self.settings=kwargs
    def cursor(self):return self.cur
    def close(self):self.closed=True

class HistoryTests(unittest.TestCase):
    def test_database_scope_tables_and_prior_date(self):
        connection=Connection()
        with tempfile.TemporaryDirectory() as folder:
            values,meta=load_history(['Z.BL','A.BL','T.TR'],Path(folder)/'cache.json',lambda **kw:connection,date(2026,11,16))
            self.assertEqual(values,{'Z.BL':1000,'A.BL':10,'T.TR':200})
            self.assertEqual(meta['BL']['reference_date'],'2026-11-13')
            self.assertEqual(meta['TR']['source'],'database')
            self.assertTrue(connection.settings['readonly'])
            self.assertTrue(connection.closed)
            self.assertIn('trade_date < %s',connection.cur.sql[0][0])

    def test_cache_failure_and_future_cache_rejected(self):
        def unavailable(**kwargs):raise ConnectionError('offline')
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)/'cache.json'
            path.write_text(json.dumps({'BL':{'reference_date':'2026-11-16','volumes':{'Z.BL':50}}}))
            values,meta=load_history(['Z.BL'],path,unavailable,date(2026,11,17))
            self.assertEqual(values,{'Z.BL':50})
            self.assertEqual(meta['BL']['source'],'cache')
            values,meta=load_history(['Z.BL'],path,unavailable,date(2026,11,16))
            self.assertFalse(values)
            self.assertEqual(meta['BL']['source'],'list_order')

    def test_history_first_discovery_and_fairness(self):
        symbols=[f'A{i}.BL' for i in range(10)]+[f'Z{i}.BL' for i in range(10)]+['NEW.BL']
        history={f'Z{i}.BL':100-i for i in range(10)}
        poll=VolumePolling(symbols,clock=lambda:100,wall=lambda:datetime(2026,11,17,9,tzinfo=timezone(timedelta(hours=8))),historical_volumes=history)
        batch=poll.next_batch(set(symbols),{s:10 for s in symbols[:10]})
        self.assertEqual(batch[:6],[f'Z{i}.BL' for i in range(6)])
        self.assertEqual(len(batch),10)
        self.assertTrue(any(s not in history for s in batch))
        self.assertEqual(poll.phase,'startup')

    def test_backoff_reset_and_success_progress(self):
        now=[100]
        poll=VolumePolling(['Z.BL'],clock=lambda:now[0],historical_volumes={'Z.BL':100})
        poll.next_batch({'Z.BL'},{})
        poll.outcome('Z.BL',False)
        now[0]+=31
        self.assertEqual(poll.next_batch({'Z.BL'},{}),[])
        now[0]+=29
        self.assertEqual(poll.next_batch({'Z.BL'},{}),['Z.BL'])
        poll.outcome('Z.BL',True)
        self.assertNotIn('Z.BL',poll.failures)
        self.assertEqual(poll.progress({'Z.BL'})['markets']['BL']['queried'],1)

    def test_history_never_opens_tr_early(self):
        poll=VolumePolling(['A.BL','T.TR'],historical_volumes={'T.TR':999999},wall=lambda:datetime(2026,11,17,14,49,tzinfo=timezone(timedelta(hours=8))))
        self.assertEqual(poll.next_batch({'A.BL','T.TR'},{}),['A.BL'])
