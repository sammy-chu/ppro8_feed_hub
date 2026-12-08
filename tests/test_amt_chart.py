import unittest
from amt_chart import chart_payload


class ChartTests(unittest.TestCase):
    def test_legacy_boundaries_only_start_when_known(self):
        ref=dict(high=102,low=100,frozen_at=600)
        state=dict(engine=dict(cursor='1-0',auction=dict(bars=[dict(end=300),dict(end=600),dict(end=900)],
            reference=ref,recent_events=[dict(type='balance',bar_end=600,reference=ref)])))
        result=chart_payload('TEST',state)
        self.assertFalse(result['reference_history_complete'])
        self.assertTrue(all(s['start']>=600 for s in result['reference_segments']))
        result['bars'][0]['end']=1
        self.assertEqual(state['engine']['auction']['bars'][0]['end'],300)

    def test_reference_clearing_does_not_extend_band(self):
        ref=dict(high=102,low=100,frozen_at=600)
        state=dict(engine=dict(auction=dict(bars=[dict(end=600),dict(end=900)],recent_events=[],
            references=[dict(end=600,reference=ref),dict(end=900,reference=None)])))
        result=chart_payload('TEST',state)
        self.assertEqual(len(result['reference_segments']),1)
        self.assertEqual(result['reference_segments'][0]['end'],900)
        self.assertTrue(result['reference_history_complete'])

    def test_absent_checkpoint(self):
        result=chart_payload('TEST',None)
        self.assertEqual(result['bars'],[])
        self.assertEqual(result['events'],[])


if __name__=='__main__':
    unittest.main()
