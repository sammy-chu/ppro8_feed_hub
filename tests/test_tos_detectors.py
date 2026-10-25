import contextlib
from dataclasses import replace
import io
import tempfile
from pathlib import Path
from types import SimpleNamespace
import unittest
import csv
import subprocess
import sys
import json
from detection_common.ticks import Tick, normalize
from detection_common.clusters import find_same_price_size_clusters as clusters
from detection_common.runtime import Runner
from detection_common.storage import Store
from rzai_scanner.model import Detector as RZAI, Config as RConfig
from microstructure.model import Detector as Micro, Config as MConfig


def tick(n, ts, price='10', size=50):
    return Tick('TEST.BL',str(n),ts,ts,price,size,'2026-10-21',
                '9','12','B','feed','market_time','embedded_tos')


class ClusterTests(unittest.TestCase):
    def test_boundaries(self):
        ts=[tick(i,100+i*.00125) for i in range(5)]
        self.assertEqual(len(clusters(ts,window_ms=5,min_count=5,min_size=50,
                                     max_gap_count=1,window_ticks=10)),1)
        self.assertFalse(clusters(ts,window_ms=4.9,min_count=5))
        noisy=ts[:2]+[tick('noise',100.002,'11',1)]+ts[2:]
        found=clusters(noisy,window_ms=5,min_count=5,max_gap_count=1)
        self.assertEqual(found[0].noise_gap_count,1)
        self.assertFalse(clusters(noisy,window_ms=5,min_count=5,max_gap_count=0))
        self.assertFalse(clusters(ts,window_ms=5,min_count=5,min_size=51))

    def test_tick_limit(self):
        ts=[tick(i,100+i*.0001) for i in range(11)]
        self.assertTrue(all(c.last_index-c.first_index < 10 for c in
                            clusters(ts,window_ms=5,min_count=5,window_ticks=10)))

    def test_quote_evidence_and_last_side(self):
        engine=Micro(MConfig('split',50,5))
        ts=[tick(i,100+i*.001) for i in range(5)]
        state={}
        self.assertTrue(engine.process(state,ts[-1],ts))
        self.assertEqual(state['cluster']['side'],'B')
        for bad in (replace(ts[0],bid='11'),replace(ts[0],quote_source='missing')):
            self.assertFalse(engine.process({},ts[-1],[bad]+ts[1:]))

    def test_truncation(self):
        evidence=clusters([tick(i,100+i*.001) for i in range(110)],
                          window_ms=3000,min_count=5)[0].evidence()
        self.assertTrue(evidence['truncated'])
        self.assertEqual(len(evidence['raw_ticks']),100)

    def test_market_time_and_missing(self):
        fields=dict(price='10',size='50',ts='1792540800',market_time='08:00:00.005',bid='9',ask='11')
        result=normalize('TEST.BL','1',fields,trade_date='2026-10-21')
        self.assertAlmostEqual(result.event_time % 1,.005,places=5)
        with self.assertRaises(ValueError):
            normalize('TEST.BL','1',dict(fields,market_time=''))

    def test_quote_time_future_missing_and_old_quotes(self):
        fields=dict(price='10',size=50,ts=1792540801,event_time=1792540801,
                    bid='9',ask='11',quote_time='2026-10-21T08:00:00+08:00')
        self.assertTrue(normalize('TEST.BL','1',fields).inside_spread())
        for value in ('','2026-10-21T08:00:02+08:00'):
            self.assertFalse(normalize('TEST.BL','1',dict(fields,quote_time=value)).inside_spread())

    def test_old_quotes_allow_both_microstructure_profiles(self):
        fields=dict(price='10',size=50,ts=1792540801,event_time=1792540801,
                    bid='9',ask='11',bid_market_time='07:59:00',ask_market_time='07:58:00')
        ticks=[normalize('TEST.BL',str(i),dict(fields,event_time=1792540801+i*.001)) for i in range(6)]
        self.assertTrue(all(t.inside_spread() for t in ticks))
        for profile, window in (('absorption',3000),('split',50)):
            with self.subTest(profile=profile):
                events=Micro(MConfig(profile,window,5,1,6)).process({},ticks[-1],ticks)
                self.assertTrue(any(e['event_type']=='CLUSTER_DETECTED' for e in events))
        for changed in (dict(ask_market_time='08:00:02'),dict(bid='11'),dict(ask=''),dict(bid_market_time='bad')):
            self.assertFalse(normalize('TEST.BL','bad',dict(fields,**changed)).inside_spread())

    def test_invalid_quote_member_does_not_hide_valid_suffix(self):
        ts=[replace(tick(0,100),quote_source='missing')]+[tick(i,100+i*.001) for i in range(1,6)]
        self.assertTrue(Micro(MConfig('split',50,5)).process({},ts[-1],ts))


class RZAITests(unittest.TestCase):
    def state(self):
        return dict(observed_since=0)

    def test_full_chain_backscan_and_cooldown(self):
        engine=RZAI()
        ts=[tick('old',100,size=120),tick('base',3890,'10',1)]
        ts += [tick(i,3900+i*.001,'10.2',60) for i in range(5)]
        state=self.state()
        events=engine.process(state,ts[-1],ts)
        self.assertEqual([e['kind'] for e in events],
                         ['WAKEUP','PRICE_JUMP','FIXED_LOT','VOLUME_BURST','FINAL'])
        self.assertEqual(state['episode']['status'],'FINAL')
        self.assertFalse(engine.process(state,tick('later',3901),ts+[tick('later',3901)]))

    def test_quiet_boundary_and_no_warmup(self):
        engine=RZAI()
        now=tick('now',1800,size=300)
        self.assertTrue(engine.process(self.state(),now,[tick('old',0,size=500),now]))
        self.assertFalse(engine.process(self.state(),now,[tick('old',0,size=501),now]))
        self.assertFalse(engine.process(dict(observed_since=1),now,[now]))

    def test_serial_and_zero_mean(self):
        engine=RZAI()
        state=self.state()
        ts=[tick(i,3900+i*.001,'10.2',60) for i in range(5)]
        events=engine.process(state,ts[-1],ts)
        self.assertEqual([e['kind'] for e in events],['WAKEUP'])
        ts=[tick('base',3890,'10',1)]+ts
        events=engine.process(state,ts[-1],ts)
        self.assertIn('PRICE_JUMP',[e['kind'] for e in events])
        self.assertNotIn('VOLUME_BURST',[e['kind'] for e in events])

    def test_ttl_not_renewed(self):
        engine=RZAI(RConfig(10,20,5))
        state=self.state()
        first=tick('wake',1800,size=300)
        engine.process(state,first,[first])
        expires=state['episode']['expires_at']
        later=tick('later',1805,size=300)
        engine.process(state,later,[first,later])
        self.assertEqual(state['episode']['expires_at'],expires)
        self.assertEqual(engine.expire(state,1811)[0]['kind'],'EXPIRED')

    def test_price_jump_both_thresholds(self):
        for price,expected in [('10.099',False),('10.1',True)]:
            state=self.state()
            ts=[tick('base',1790,'10',1),tick('wake',1800,price,300)]
            events=RZAI().process(state,ts[-1],ts)
            self.assertEqual('PRICE_JUMP' in [e['kind'] for e in events],expected)
        # Total gain passes, but no individual step reaches 0.5%.
        ts=[tick(i,1790+i,str(10+i*.03),1) for i in range(5)]
        ts.append(tick('wake',1800,'10.12',300))
        self.assertNotIn('PRICE_JUMP',[e['kind'] for e in RZAI().process(self.state(),ts[-1],ts)])

    def test_stage4_before_stage3_no_regression(self):
        engine=RZAI()
        state=self.state()
        ts=[tick('old',100,size=120),tick('base',3890,'10',1),tick('wake',3900,'10.2',300)]
        engine.process(state,ts[-1],ts)
        self.assertIn('VOLUME_BURST',state['episode']['passed'])
        self.assertNotIn('FIXED_LOT',state['episode']['passed'])
        deadline=state['episode']['expires_at']
        ts += [tick(i,3901+i*.001,'10.2',60) for i in range(5)]
        engine.process(state,ts[-1],ts)
        self.assertEqual(state['episode']['stage'],'FINAL')
        self.assertEqual(state['episode']['expires_at'],deadline)


class PersistenceTests(unittest.TestCase):
    def args(self):
        return SimpleNamespace(tz='Asia/Shanghai',trade_date=None,tick_map='test.csv')

    def test_restart_duplicates_and_late_tick(self):
        with tempfile.TemporaryDirectory() as folder, contextlib.redirect_stdout(io.StringIO()):
            path=str(Path(folder)/'state.sqlite3')
            store=Store('microstructure_split',path)
            entries=[(str(i),dict(price='10',size=50,ts=1792540800+i*.001,
                     event_time=1792540800+i*.001,bid='9',ask='11',side='B',
                     quote_time='2026-10-21T08:00:00+08:00')) for i in range(5)]
            runner=Runner(Micro(MConfig('split',50,5)),store,self.args())
            runner.consume('TEST.BL',entries)
            self.assertEqual(runner.stats['signals'],1)
            store.close()
            store=Store('microstructure_split',path)
            runner=Runner(Micro(MConfig('split',50,5)),store,self.args())
            runner.consume('TEST.BL',entries)
            self.assertEqual(runner.stats['signals'],0)
            self.assertEqual(runner.stats['duplicate'],5)
            runner.consume('TEST.BL',[('late',dict(entries[0][1],event_time=1792540799))])
            self.assertEqual(runner.stats['late'],1)
            store.close()

    def test_atomic_final_and_unique_events(self):
        store=Store('rzai',':memory:')
        state=dict(trade_date='2026-10-21')
        event=dict(key='one:FINAL',kind='FINAL')
        self.assertEqual(len(store.save('X',state,[event])),1)
        self.assertEqual(store.save('X',state,[event]),[])
        self.assertEqual(store.conn.execute('SELECT COUNT(*) FROM rzai_final').fetchone()[0],1)
        self.assertEqual(store.load('X'),state)
        store.close()

    def test_profile_isolation_and_rollback(self):
        with tempfile.TemporaryDirectory() as folder:
            path=str(Path(folder)/'both.sqlite3')
            a=Store('microstructure_absorption',path)
            b=Store('microstructure_split',path)
            a.save('X',dict(trade_date='2026-10-21'),[])
            self.assertIsNone(b.load('X'))
            # Failed event insert must roll back the checkpoint update as well.
            with self.assertRaises(KeyError):
                a.save('X',dict(trade_date='changed'),[dict(kind='FINAL')])
            self.assertEqual(a.load('X')['trade_date'],'2026-10-21')
            a.close(); b.close()

    def test_cli_replay_and_restart(self):
        with tempfile.TemporaryDirectory() as folder:
            folder=Path(folder)
            symbols=folder/'symbols.txt'; symbols.write_text('TEST.BL\n',encoding='utf-8')
            data=folder/'ticks.csv'
            origin=1792540800
            rows=[dict(symbol='TEST.BL',trade_id=str(i),price='10.2' if i>=3 else '10',
                       size=60 if i>=3 else (120 if i==1 else 1),
                       ts=origin+seconds,event_time=origin+seconds,bid='9',ask='12',
                       quote_time='2026-10-21T09:05:00+08:00')
                  for i,seconds in enumerate([0,100,3890,3900,3900.001,3900.002,3900.003,3900.004])]
            with data.open('w',newline='',encoding='utf-8') as f:
                writer=csv.DictWriter(f,fieldnames=list(rows[0])); writer.writeheader(); writer.writerows(rows)
            root=Path(__file__).resolve().parents[1]
            for module,extra in [('rzai_scanner.live',[]),('microstructure.engine',['--profile','split'])]:
                cmd=[sys.executable,'-B','-m',module,'--file',str(symbols),'--tick-map',str(data),
                     '--state-file',str(folder/(module+'.sqlite3'))]+extra
                result=subprocess.run(cmd,cwd=root,capture_output=True,text=True)
                self.assertEqual(result.returncode,0,result.stderr)
                events=[json.loads(line) for line in result.stdout.splitlines()]
                self.assertIn('FINAL' if module.startswith('rzai') else 'CLUSTER_DETECTED',
                              [e['kind'] for e in events])
                again=subprocess.run(cmd,cwd=root,capture_output=True,text=True)
                self.assertEqual(again.returncode,0,again.stderr)
                self.assertEqual(again.stdout,'')


if __name__ == '__main__':
    unittest.main()
