"""Opt-in integration uses session TEMP tables, never production samples."""
import json
import os
from pathlib import Path
import time
import unittest

from amt_research.models import freeze
from amt_research.store import Store
from amt_research.report import report


@unittest.skipUnless(os.getenv('AMT_TEST_POSTGRES')=='1','set AMT_TEST_POSTGRES=1 for TEMP-table PostgreSQL integration')
class ResearchDatabaseTests(unittest.TestCase):
    def test_freeze_collect_deduplicate_track_and_report(self):
        from amt_dashboard import database_connect
        db=database_connect()
        try:
            with db.cursor() as c:
                c.execute('CREATE TEMP TABLE amt_events(id BIGSERIAL PRIMARY KEY,name TEXT,event JSONB)')
                schema=(Path(__file__).resolve().parents[1]/'amt_research'/'schema.sql').read_text()
                c.execute(schema.replace('CREATE TABLE IF NOT EXISTS','CREATE TEMP TABLE IF NOT EXISTS'))
            db.commit()
            store=Store(db,'test_m4')
            now=time.time()
            snap=dict(observed_at=now-5,last_price=100,cursor='1-0',quality=dict(ready=True),
                      market_state=dict(parameters={},phase='acceptance_up'),profile_60m=dict(poc=99,val=98,vah=100))
            event=dict(type='acceptance_up',observed_at=now-5)
            event['research']=freeze(event,snap,now-1)
            with db.cursor() as c:
                c.execute('INSERT INTO amt_events(name,event) VALUES (%s,%s)',('test_m4:TEST',json.dumps(event)))
                c.execute('INSERT INTO amt_events(name,event) VALUES (%s,%s)',('test_m4:TEST',json.dumps(dict(type='acceptance_up',observed_at=now-500))))
            db.commit()
            self.assertEqual(store.collect(),1)
            self.assertEqual(store.collect(),0)
            self.assertEqual(store.active_names(),['test_m4:TEST'])
            with db.cursor() as c:
                c.execute('SELECT available_at FROM amt_event_samples')
                available=c.fetchone()[0].timestamp()
                path=[(0,100),(59,101),(179,102),(299,103),(599,104),(899,105),(1799,106),(3599,107)]
                for i,(delay,price) in enumerate(path):
                    c.execute('INSERT INTO amt_event_paths VALUES (%s,%s,%s,%s,%s)',('test_m4:TEST',f'0:{i+1}-0',available+delay,available+delay,price))
                c.execute('INSERT INTO amt_research_stream_state VALUES (%s,%s)',('test_m4:TEST',json.dumps(dict(coverage_start=available-1,covered_through=available+4000,gaps=[]))))
            db.commit()
            self.assertEqual(store.finalize(available+4000),7)
            store.match_controls()
            result=report(db,'test_m4','R01')
            self.assertEqual(result['total_samples'],1)
            self.assertEqual(result['status_counts'],dict(COMPLETE=7))
            self.assertEqual(result['collection']['LEGACY_NO_FROZEN_SNAPSHOT'],1)
            self.assertEqual(result['horizons'][0]['n'],1)
            self.assertAlmostEqual(result['horizons'][0]['mean'],100)
            self.assertEqual(store.finalize(available+4000),0)
        finally:
            db.close()


if __name__=='__main__':
    unittest.main()
