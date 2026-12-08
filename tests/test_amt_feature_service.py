import json
import unittest

from amt_feature_service import Engine, event_time, next_stream_id, pending_count, stream_id


class FeatureTests(unittest.TestCase):
    def test_pending_count_uses_supported_inclusive_xrange(self):
        class RedisStub:
            def xrange(self, key, min, max, count):
                self_test.assertEqual(key, 'test:tos')
                self_test.assertNotIn('(', min)
                return [(f'{i}-0', {}) for i in range(1, 2502)
                        if stream_id(f'{i}-0') >= stream_id(min)][:count]
        self_test = self
        client = RedisStub()
        self.assertEqual(pending_count(client, 'test:tos', '1-0'), 2500)
        self.assertEqual(pending_count(client, 'test:tos', '2501-0'), 0)

    def test_inclusive_stream_cursor(self):
        self.assertEqual(next_stream_id('0-0'), '0-1')
        self.assertEqual(next_stream_id('123456-7'), '123456-8')
        self.assertEqual(next_stream_id(f'123456-{2**64-1}'), '123457-0')

    def engine(self):
        return Engine('TEST', '.01', 'UTC')

    def add(self, engine, seq, price, size, event, received=None):
        received = event if received is None else received
        from datetime import datetime, timezone
        engine.ingest(f'{seq}-0', dict(price=str(price), size=str(size), ts=str(received),
            market_time=datetime.fromtimestamp(event, timezone.utc).isoformat(), bid='9', ask='11'), received)

    def test_windows_profile_tpo(self):
        e = self.engine()
        self.add(e, 1, 10, 20, 100)
        self.add(e, 2, 11, 10, 155)
        s = e.snapshot(160)
        self.assertEqual(s['activity_10s']['volume'], 10)
        self.assertEqual(s['activity_60s']['volume'], 10)  # open lower bound
        self.assertEqual(s['profile_60m']['poc'], 10)
        self.assertEqual(s['profile_60m']['vah'], 11)
        self.assertEqual(s['tpo']['0'], [1000, 1100])
        self.assertEqual(s['quality']['quote_valid_ratio'], 1)

    def test_restore_deduplicates_and_preserves_window(self):
        e = self.engine()
        self.add(e, 1, 10, 20, 100)
        restored = Engine('TEST', '.01', 'UTC', json.loads(json.dumps(e.s)))
        self.add(restored, 1, 10, 20, 100)
        self.assertEqual(e.snapshot(105), restored.snapshot(105))

    def test_late_trade_does_not_rewrite_past_knowledge(self):
        e = self.engine()
        self.add(e, 1, 10, 20, 100)
        before = e.close_minute(120)
        self.add(e, 2, 11, 30, 110, 130)
        self.assertEqual(before['activity_60s']['volume'], 20)
        self.assertEqual(e.snapshot(120)['activity_60s']['volume'], 20)
        self.assertEqual(e.snapshot(135)['activity_60s']['volume'], 50)
        self.assertEqual(e.snapshot(135)['quality']['late_ratio'], .5)

    def test_freeze_and_return(self):
        e = self.engine()
        self.add(e, 1, 10, 10, 50)
        e.close_minute(60)
        self.add(e, 2, 11, 100, 100)
        s = e.close_minute(120)
        self.assertEqual(s['acceptance']['consecutive_closes'], 1)
        self.assertEqual(e.s['reference']['vah'], 10)
        self.add(e, 3, 10, 10, 170)
        e.close_minute(180)
        self.assertIsNone(e.s['breakout'])
        self.assertEqual([v for v in e.events if v['type']=='return'][0]['elapsed'], 60)

    def test_bad_values_gap_and_idle(self):
        e = self.engine()
        e.ingest('1-0', dict(price='nan', size='1', ts='10', market_time='bad'), 10)
        self.assertEqual(e.s['invalid'], 1)
        self.assertEqual(e.s['cursor'], '1-0')
        self.add(e, 2, 10, 1, 20)
        e.gap(30)
        self.assertFalse(e.snapshot(3630)['quality']['ready'])  # stale even after warmup
        self.assertEqual(e.snapshot(3630)['tpo'], {})

    def test_market_midnight(self):
        from datetime import datetime, timezone
        received = datetime(2026, 11, 30, 0, 0, 1, tzinfo=timezone.utc).timestamp()
        self.assertEqual(event_time('23:59:59.000', received, 'UTC'), received-2)


if __name__ == '__main__':
    unittest.main()
