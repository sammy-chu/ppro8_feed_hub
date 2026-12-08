import unittest
from volume_query_stats import VolumeQueryStats, QueryFailure, parse_volume_snapshot

class VolumeStatsTests(unittest.TestCase):
    def test_zero_is_valid_and_invalid_fields_are_rejected(self):
        self.assertEqual(parse_volume_snapshot('<Level1Data Volume="0"/>')['volume'],0)
        for value in ('','nan','-1','1.5','inf'):
            with self.assertRaises(QueryFailure) as caught:
                parse_volume_snapshot(f'<Level1Data Volume="{value}"/>')
            self.assertEqual(caught.exception.reason,'invalid_volume')

    def test_parse_and_api_errors(self):
        for text,reason in [('<bad','parse_error'),('<Response/>','missing_data'),('<Response><Success>false</Success></Response>','api_rejected')]:
            with self.assertRaises(QueryFailure) as caught:
                parse_volume_snapshot(text)
            self.assertEqual(caught.exception.reason,reason)

    def test_window_market_and_redis_failure(self):
        now=[1000.]
        stats=VolumeQueryStats(clock=lambda:now[0])
        stats.record('A.BL','updated',20)
        stats.record('B.TR','redis_error',40,'disk',fetched=True)
        stats.record('C.BL','deferred')
        w=stats.snapshot()['windows']['60']
        self.assertEqual(w['ALL']['queries'],2)
        self.assertEqual(w['ALL']['fetch_success_rate'],1)
        self.assertEqual(w['ALL']['update_success_rate'],.5)
        self.assertEqual(w['ALL']['deferred'],1)
        self.assertEqual(w['TR']['errors'],{'redis_error':1})
        now[0]+=61
        snapshot=stats.snapshot()
        self.assertEqual(snapshot['windows']['60']['ALL']['queries'],0)
        self.assertEqual(snapshot['windows']['300']['ALL']['queries'],2)
        now[0]+=240
        self.assertEqual(stats.snapshot()['windows']['300']['ALL']['queries'],0)

    def test_failure_records_bounded(self):
        stats=VolumeQueryStats()
        for i in range(110):stats.record('A.BL','timeout',1,'x'*1000)
        failures=stats.snapshot()['recent_failures']
        self.assertEqual(len(failures),100)
        self.assertEqual(len(failures[0]['detail']),240)


class HubVolumeFetchTests(unittest.TestCase):
    def test_fetch_classifies_failures_without_launching_hub(self):
        import ast
        import time
        from types import SimpleNamespace
        from pathlib import Path
        source = Path('ppro8_feed_hub.py').read_text(encoding='utf-8')
        tree = ast.parse(source)
        function = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name=='_fetch_lv1_one')
        stats = VolumeQueryStats()
        response = [None]
        from urllib.parse import urlencode
        namespace = dict(time=time, urlencode=urlencode, subscription_allowed=lambda *a:True,
                         args=SimpleNamespace(tr_subscription_start='14:50'),
                         get_client=lambda:SimpleNamespace(_http_get=lambda _:response[0]),
                         _volume_stats=stats, parse_volume_snapshot=parse_volume_snapshot,
                         QueryFailure=QueryFailure)
        exec(compile(ast.Module(body=[function], type_ignores=[]),'fetch_test','exec'),namespace)
        fetch=namespace['_fetch_lv1_one']
        for code,detail,reason in [(0,'Read timed out','timeout'),(0,'Connection refused','connection_error'),(0,'snapshot polling paused','deferred'),(400,'bad request','http_error')]:
            response[0]=SimpleNamespace(success=False,status_code=code,error_message=detail,content=None)
            self.assertIsNone(fetch('A.BL'))
            self.assertEqual(stats.snapshot()['totals'][reason],1)
        response[0]=SimpleNamespace(success=True,content='<Level1Data Volume="0"/>')
        result=fetch('A.BL')
        self.assertEqual(result[1]['volume'],0)
        self.assertEqual(len(result),3)
        response[0]=SimpleNamespace(success=True,content='<Level1Data/>')
        self.assertIsNone(fetch('A.BL'))
        self.assertEqual(stats.snapshot()['totals']['invalid_volume'],1)
