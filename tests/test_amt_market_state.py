import json
import unittest
from amt_market_state import AuctionMachine, Parameters, AuctionEvent


def bar(end, close=100, high=101, low=99):
    return dict(end=end, open=100., high=high, low=low, close=close, volume=100, trades=10)


def balanced():
    machine = AuctionMachine()
    for i in range(24):
        machine.on_bar(bar((i+1)*300,100+(.1 if i%2 else -.1)))
    return machine


class AuctionTests(unittest.TestCase):
    def test_balance_and_overlap_er(self):
        m = balanced()
        self.assertEqual(m.s['phase'], 'balance')
        self.assertEqual(m.s['metrics']['overlap'], 1)
        self.assertLess(m.s['metrics']['er'], .3)
        self.assertEqual(m.s['last_event']['reference']['high'],101)
        self.assertEqual([e['type'] for e in m.on_bar(bar(7500,100.1))], [])

    def test_strong_trend_is_not_balance(self):
        m = AuctionMachine()
        for i in range(30):
            m.on_bar(bar((i+1)*300,100+i,101+i,99+i))
        self.assertEqual(m.s['phase'],'unclassified')
        self.assertAlmostEqual(m.s['metrics']['er'],1)

    def test_acceptance_requires_pullback_and_resumed_momentum_both_directions(self):
        for direction in ('up','down'):
            m=balanced()
            def transform(b):
                if direction=='down':
                    b.update(high=200-b['low'],low=200-b['high'],close=200-b['close'])
                return b
            events = m.on_bar(transform(bar(7500,101.8,102,100.9)))
            self.assertEqual(events[0]['type'],'imbalance_'+direction)
            frozen=json.loads(json.dumps(m.s['reference']))
            events = m.on_bar(transform(bar(7800,101.5,101.9,101.2)))
            self.assertFalse(events)
            events = m.on_bar(transform(bar(8100,102.2,102.3,101.4)))
            self.assertEqual(events[0]['type'],'acceptance_'+direction)
            self.assertEqual(m.s['reference'],frozen)

    def test_two_closes_alone_not_acceptance(self):
        m=balanced()
        m.on_bar(bar(7500,101.8,102,100.9))
        events=m.on_bar(bar(7800,102.2,102.4,101.7))
        self.assertNotIn('acceptance_up',[e['type'] for e in events])

    def test_failed_breakout_then_later_retest_and_structure_break(self):
        m=balanced()
        e=m.on_bar(bar(7500,100.8,101.4,100.5))
        self.assertEqual(e[0]['type'],'failed_breakout_up')
        self.assertEqual(m.on_bar(bar(7800,100.7,101.1,100.4)),[])
        e=m.on_bar(bar(8100,100.3,100.8,100.2))
        self.assertEqual(e[0]['type'],'rejection_up')
        self.assertIsNone(m.s['attempt'])

    def test_gap_and_duplicate_bar(self):
        m=balanced()
        saved=json.dumps(m.s)
        self.assertEqual(m.on_bar(bar(7200)),[])
        self.assertEqual(json.dumps(m.s),saved)
        m.on_bar(bar(7800))
        self.assertEqual(m.s['phase'],'warming')
        self.assertEqual(len(m.s['bars']),1)

    def test_restart_identical_event_and_no_lookahead(self):
        m=balanced()
        m.on_bar(bar(7500,101.8,102,100.9))
        restored=AuctionMachine(json.loads(json.dumps(m.s)))
        for b in [bar(7800,101.5,101.9,101.2),bar(8100,102.2,102.3,101.4)]:
            self.assertEqual(m.on_bar(b),restored.on_bar(b))
        self.assertEqual(m.snapshot(),restored.snapshot())

    def test_snapshots_do_not_mutate_after_subsequent_bars(self):
        m=balanced()
        m.on_bar(bar(7500,101.8,102,100.9))
        snapshot=m.snapshot()
        before=json.dumps(snapshot)
        m.on_bar(bar(7800,101.5,101.9,101.2))
        self.assertEqual(json.dumps(snapshot),before)

    def test_parameter_validation_and_exhaustion_not_invented(self):
        for settings in [dict(er_max=1.2),dict(atr_period=0),dict(slope_atr_max=float('nan'))]:
            with self.assertRaises(ValueError):
                Parameters(**settings)
        self.assertEqual(AuctionEvent.EXHAUSTION_UP.value,'exhaustion_up')
        self.assertIn('exhaustion_up',balanced().snapshot()['unsupported_events'])

    def test_engine_aggregates_only_ended_known_five_minute_bars(self):
        from amt_feature_service import Engine
        e=Engine('TEST','.01','UTC')
        e.s['started']=0
        e.s['trades']=[dict(id='1-0',e=10,r=10,p=100,v=1,q=True),
                       dict(id='2-0',e=290,r=290,p=101,v=2,q=True),
                       dict(id='3-0',e=295,r=310,p=110,v=1,q=True)]
        e.close_minute(240)
        self.assertEqual(len(e.auction.s['bars']),0)
        e.close_minute(300)
        self.assertEqual(e.auction.s['bars'][0]['high'],101)
        self.assertEqual(e.auction.s['bars'][0]['volume'],3)
        restored=Engine('TEST','.01','UTC',json.loads(json.dumps(e.s)))
        self.assertEqual(e.auction.snapshot(),restored.auction.snapshot())

    def test_replay_writes_causal_rows(self):
        import tempfile,csv
        from pathlib import Path
        from amt_state_replay import replay
        with tempfile.TemporaryDirectory() as folder:
            src,dst=Path(folder)/'bars.csv',Path(folder)/'states.jsonl'
            with src.open('w',newline='') as f:
                writer=csv.DictWriter(f,fieldnames=['end','open','high','low','close'])
                writer.writeheader()
                for i in range(24):
                    writer.writerow({k:v for k,v in bar((i+1)*300,100+(.1 if i%2 else -.1)).items() if k in writer.fieldnames})
            result=replay(src,dst)
            rows=[json.loads(line) for line in dst.read_text().splitlines()]
            self.assertEqual(result,dict(bars=24,events=1))
            self.assertEqual(rows[22]['state']['phase'],'warming')
            self.assertEqual(rows[23]['events'][0]['type'],'balance')


if __name__=='__main__':
    unittest.main()
