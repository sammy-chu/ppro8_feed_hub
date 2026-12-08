import json
import unittest
from unittest.mock import patch
from datetime import datetime
from urllib.request import urlopen
from urllib.error import HTTPError

import time
from zoneinfo import ZoneInfo
from tos_vwap import session_date
from tos_vwap_dashboard import snapshot, start_server, complete_row


class FakeRedis:
    def __init__(self):
        self.commands = []
        self.fail = False

    def pipeline(self, transaction=False):
        self.commands = []
        return self

    def hgetall(self, key):
        self.commands.append(key)

    def execute(self):
        if self.fail:
            raise RuntimeError('private connection detail')
        return [dict(vwap='10', volume='100', sigma='0', last_price='9', last_ts='100',
                     vwap_slope='0', bands_status='ready',
                     market_state='transition', regime_ts=str(time.time()),
                     session_date=session_date(time.time(), ZoneInfo('Asia/Shanghai'), 9),
                     **{f'{side}_{level}sigma': '10'
                        for side in ('upper', 'lower') for level in (1, 2, 3)}),
                dict(last='11', ts='101'), {}, {}]


class DashboardTests(unittest.TestCase):
    def setUp(self):
        now = datetime(2026, 12, 2, 11, tzinfo=ZoneInfo('Asia/Shanghai')).timestamp()
        clock = patch('time.time', return_value=now)
        clock.start()
        self.addCleanup(clock.stop)

    def test_stale_state_cannot_remain_bullish(self):
        now = datetime(2026, 12, 2, 11, tzinfo=ZoneInfo('Asia/Shanghai')).timestamp()

        class RegimeRedis(FakeRedis):
            age = 5

            def execute(self):
                values = super().execute()
                values[0].update(market_state='bullish', regime_ts=str(now-self.age),
                                 state_duration_secs='120', price_z='1', slope_s='.04')
                return values

        client = RegimeRedis()
        with patch('time.time', return_value=now):
            row = snapshot(client, ['A.NQ', 'B.NQ'], 'result', 'ppro8')['rows'][0]
            self.assertEqual(row['market_state'], 'bullish')
            client.age = 121
            result = snapshot(client, ['A.NQ', 'B.NQ'], 'result', 'ppro8')
            self.assertEqual(result['rows'], [])
            self.assertEqual(result['hidden_symbols'], 2)
            self.assertEqual(result['hidden_reasons']['采样过期'], 1)

    def test_insufficient_missing_and_outside_window_are_hidden(self):
        class StateRedis(FakeRedis):
            market_state = 'insufficient'

            def execute(self):
                values = super().execute()
                values[0]['market_state'] = self.market_state
                return values

        client = StateRedis()
        for state in ('insufficient', None, ''):
            client.market_state = state
            self.assertEqual(snapshot(client, ['A.NQ', 'B.NQ'], 'result', 'ppro8')['rows'], [])
        for state in ('balance', 'bullish', 'bearish', 'transition'):
            client.market_state = state
            self.assertEqual(len(snapshot(client, ['A.NQ', 'B.NQ'], 'result', 'ppro8')['rows']), 1)
        after_close = datetime(2026, 12, 2, 17, tzinfo=ZoneInfo('Asia/Shanghai')).timestamp()
        with patch('time.time', return_value=after_close):
            self.assertEqual(snapshot(client, ['A.NQ', 'B.NQ'], 'result', 'ppro8')['rows'], [])

    def test_rows_quote_precedence_and_missing_values(self):
        client = FakeRedis()
        result = snapshot(client, ['A.NQ', 'B.NQ'], 'result', 'ppro8')
        self.assertEqual(client.commands, ['result:A.NQ', 'ppro8:l1:A.NQ',
                                          'result:B.NQ', 'ppro8:l1:B.NQ'])
        self.assertEqual(result['rows'][0]['last_price'], '11')
        self.assertEqual(result['rows'][0]['volume'], '100')
        self.assertEqual(len(result['rows']), 1)
        self.assertEqual(result['hidden_symbols'], 1)

    def test_reject_missing_nonfinite_legacy_and_old_session(self):
        row = snapshot(FakeRedis(), ['A.NQ', 'B.NQ'], 'result', 'ppro8')['rows'][0]
        for patch in (dict(vwap_slope=None), dict(sigma='NaN'), dict(volume='0'),
                      dict(bands_status='unavailable_legacy_state'),
                      dict(session_date='2000-01-01'), dict(upper_3sigma=None)):
            with self.subTest(patch=patch):
                self.assertFalse(complete_row(dict(row, **patch), {}, time.time()))
        self.assertTrue(complete_row(row, {}, time.time()))

    def test_http_page_api_and_failure(self):
        client = FakeRedis()
        server = start_server(client, ['A.NQ', 'B.NQ'], 'result', 'ppro8', '127.0.0.1', 0)
        base = f'http://127.0.0.1:{server.server_port}'
        try:
            with urlopen(base) as response:
                self.assertIn('VWAP 实时观察', response.read().decode())
            with urlopen(base + '/api/vwap') as response:
                self.assertEqual(len(json.load(response)['rows']), 1)
            client.fail = True
            with self.assertRaises(HTTPError) as failure:
                urlopen(base + '/api/vwap')
            self.assertEqual(failure.exception.code, 503)
            self.assertNotIn('private', failure.exception.read().decode())
        finally:
            server.shutdown()
            server.server_close()
