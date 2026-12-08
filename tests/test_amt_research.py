from copy import deepcopy
import unittest

from amt_research.models import direction,freeze
from amt_research.outcomes import calculate,coverage
from amt_research.statistics import summarize
from amt_research.tracker import update_state


def sample(kind='acceptance_up',d=1):
    return dict(available_at=100,direction=d,event_type=kind,data_quality=dict(ready=True),
                reference_poc=99,reference_val=98,reference_vah=100,
                frozen_context=dict(reference_range=dict(low=98,high=100)))


def points():
    return [dict(id='0:100000-0',r=100,e=100,p=100),dict(id='0:110000-0',r=110,e=110,p=99),
            dict(id='0:130000-0',r=130,e=130,p=102),dict(id='0:159000-0',r=159,e=159,p=101)]


def state():
    return dict(coverage_start=90,covered_through=170,gaps=[])


class ResearchTests(unittest.TestCase):
    def test_direction_is_hypothesis_direction_not_breakout_direction(self):
        self.assertEqual(direction(dict(type='acceptance_up')),1)
        self.assertEqual(direction(dict(type='acceptance_down')),-1)
        self.assertEqual(direction(dict(type='failed_breakout_up')),-1)
        self.assertEqual(direction(dict(type='rejection_down')),1)
        self.assertEqual(direction(dict(type='balance')),0)
        self.assertEqual(direction(dict(type='poc_migration',before=10,after=9)),-1)

    def test_frozen_snapshot_is_detached_and_no_recursive_events(self):
        snapshot=dict(observed_at=100,last_price=10,cursor='1-0',quality=dict(ready=True),
                      market_state=dict(parameters={},recent_events=[dict(type='balance')],last_event={}))
        result=freeze(dict(type='balance',observed_at=100),snapshot,101)
        snapshot['quality']['ready']=False
        self.assertTrue(result['data_quality']['ready'])
        self.assertNotIn('recent_events',result['feature_snapshot']['market_state'])
        self.assertEqual(result['confirmed_at'],101)

    def test_forward_excursions_and_first_passage(self):
        result=calculate(sample(),points(),state(),60,170)
        self.assertEqual(result['outcome_status'],'COMPLETE')
        self.assertAlmostEqual(result['forward_return_bps'],100)
        self.assertAlmostEqual(result['mfe_bps'],200)
        self.assertAlmostEqual(result['mae_bps'],100)
        self.assertEqual(result['time_to_mfe_seconds'],30)
        self.assertEqual(result['details']['first_passage'],'risk')
        self.assertTrue(result['hit_reference_poc'])
        self.assertTrue(result['return_to_value'])

    def test_short_excursions_are_signed_correctly(self):
        result=calculate(sample('failed_breakout_up',-1),points(),state(),60,170)
        self.assertAlmostEqual(result['signed_return_bps'],-100)
        self.assertAlmostEqual(result['mfe_bps'],100)
        self.assertAlmostEqual(result['mae_bps'],200)
        self.assertEqual(result['details']['first_passage'],'target')

    def test_auction_range_and_volume_value_area_are_not_conflated(self):
        s=sample();s['frozen_context']['reference_range']=dict(low=100,high=102)
        p=[dict(id='0:1-0',r=100,e=100,p=101),dict(id='0:2-0',r=159,e=159,p=100.7)]
        result=calculate(s,p,state(),60,170)
        self.assertFalse(result['return_to_value'])
        self.assertTrue(result['details']['return_to_auction_range'])
        self.assertFalse(result['hit_opposite_va'])

    def test_pending_is_not_zero(self):
        result=calculate(sample(),points(),state(),60,150)
        self.assertEqual(result['outcome_status'],'PENDING')
        self.assertNotIn('forward_return_bps',result)

    def test_missing_prices_are_partial_not_zero(self):
        result=calculate(sample(),[],state(),60,170)
        self.assertEqual(result['outcome_status'],'PARTIAL')
        self.assertNotIn('forward_return_bps',result)

    def test_overlapping_gaps_not_double_counted(self):
        s=dict(state(),gaps=[[110,130],[120,140]])
        self.assertEqual(coverage(s,100,160),.5)
        self.assertEqual(calculate(sample(),points(),s,60,170)['outcome_status'],'PARTIAL')

    def test_only_post_availability_fresh_trades_enter_path(self):
        p=points()+[dict(id='0:20000-0',r=101,e=20,p=500),dict(id='0:90000-0',r=99,e=99,p=5),dict(id='0:999999-0',r=180,e=180,p=1000)]
        self.assertEqual(calculate(sample(),p,state(),60,170)['forward_return_bps'],calculate(sample(),points(),state(),60,170)['forward_return_bps'])

    def test_invalid_event_quality(self):
        s=sample();s['data_quality']['ready']=False
        result=calculate(s,points(),state(),60,170)
        self.assertEqual(result['outcome_status'],'INVALID')
        self.assertNotIn('forward_return_bps',result)

    def test_end_staleness_keeps_result_out_of_complete_population(self):
        result=calculate(sample(),points()[:2],state(),60,170)
        self.assertEqual(result['outcome_status'],'PARTIAL')

    def test_stream_cursor_state_and_paths_advance_together(self):
        fields=dict(ts='100',price='10',market_time='1970-01-01T00:01:40+00:00')
        s,p=update_state(None,[('100000-0',fields)],[('100000-0',fields)],[('100000-0',fields)],110,'UTC')
        self.assertEqual(s['cursor'],'100000-0')
        self.assertEqual(s['covered_through'],110)
        self.assertEqual(p,[('0:100000-0',100,100,10)])
        restored=deepcopy(s)
        s2,p2=update_state(restored,[('100000-0',fields)],[('100000-0',fields)],[],120,'UTC')
        self.assertEqual(p2,[])
        self.assertEqual(s2['covered_through'],120)

    def test_trim_is_not_silent(self):
        previous=dict(cursor='1-0',epoch=0,coverage_start=1,covered_through=10,checked_at=10,gaps=[])
        fields=dict(ts='15',price='10',market_time='1970-01-01T00:00:15+00:00')
        s,p=update_state(previous,[('15000-0',fields)],[('15000-0',fields)],[('15000-0',fields)],20,'UTC')
        self.assertEqual(s['gaps'],[[10,20]])
        self.assertEqual(previous['gaps'],[])

    def test_coverage_is_read_continuity_not_trade_density(self):
        s=state()
        self.assertEqual(coverage(s,100,160),1)
        result=calculate(sample(),[points()[0],points()[-1]],s,60,170)
        self.assertEqual(result['outcome_status'],'COMPLETE')
        self.assertIsNone(result['details']['time_outside_value'])

    def test_cluster_confidence_requires_multiple_dates(self):
        rows=[dict(trading_date='2026-12-01',signed_return_bps=10,mfe_bps=20,mae_bps=5) for _ in range(100)]
        s=summarize(rows)
        self.assertEqual(s['n'],100)
        self.assertEqual(s['days'],1)
        self.assertIsNone(s['ci95'])
        self.assertEqual(s['costs']['20'],-10)
        for i in range(5):
            rows.append(dict(trading_date=f'2026-12-{i+2:02}',signed_return_bps=10,mfe_bps=20,mae_bps=5))
        self.assertEqual(summarize(rows,100)['ci95'],[10,10])


if __name__=='__main__':
    unittest.main()
