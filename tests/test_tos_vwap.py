from datetime import timezone
from decimal import Decimal
from zoneinfo import ZoneInfo
import unittest

from tos_vwap import accumulate, next_stream_id, session_date


class VwapTests(unittest.TestCase):
    def test_slope_restart_gap_and_reset(self):
        first = accumulate({}, [('1-0', dict(price='10', size='100', ts='1704067200'))], timezone.utc)
        self.assertNotIn('vwap_slope', first)
        state = accumulate(first, [('2-0', dict(price='14', size='100', ts='1704067260'))], timezone.utc)
        self.assertEqual(Decimal(state['vwap_slope']), Decimal('2'))
        state = accumulate(state, [('3-0', dict(price='14', size='100', ts='1704067500'))], timezone.utc)
        self.assertNotIn('vwap_slope', state)
        state = accumulate(state, [('4-0', dict(price='20', size='100', ts='1704153600'))], timezone.utc)
        self.assertNotIn('vwap_slope', state)

    def test_weighted_sigma_bands_and_restart(self):
        entries = [('1-0', dict(price='10', size='100', ts='1704067200')),
                   ('2-0', dict(price='20', size='300', ts='1704067201'))]
        first = accumulate({}, entries[:1], timezone.utc)
        self.assertEqual(Decimal(first['sigma']), 0)
        state = accumulate(first, entries[1:], timezone.utc)
        self.assertEqual(state, accumulate({}, entries, timezone.utc))
        sigma = Decimal('18.75').sqrt()
        self.assertEqual(Decimal(state['sigma']), sigma)
        for level in (1, 2, 3):
            self.assertEqual(Decimal(state[f'upper_{level}sigma']), Decimal('17.5') + level * sigma)
            self.assertEqual(Decimal(state[f'lower_{level}sigma']), Decimal('17.5') - level * sigma)

    def test_legacy_checkpoint_and_new_session(self):
        legacy = dict(session_date='2024-01-01', notional='1000', volume='100', trades='1')
        state = accumulate(legacy, [('2-0', dict(price='20', size='100', ts='1704067201'))], timezone.utc)
        self.assertEqual(state['vwap'], '15')
        self.assertEqual(state['bands_status'], 'unavailable_legacy_state')
        self.assertNotIn('sigma', state)
        state = accumulate(state, [('3-0', dict(price='30', size='100', ts='1704153600'))], timezone.utc)
        self.assertEqual(state['bands_status'], 'ready')
        self.assertEqual(Decimal(state['sigma']), 0)

    def test_sigma_for_small_spread_at_large_price(self):
        state = accumulate({}, [
            ('1-0', dict(price='1000000000.01', size='100', ts='1704067200')),
            ('2-0', dict(price='1000000000.03', size='100', ts='1704067201')),
        ], timezone.utc)
        self.assertEqual(Decimal(state['sigma']), Decimal('0.01'))

    def test_same_day_window_and_resume(self):
        from datetime import datetime
        zone = ZoneInfo('Asia/Shanghai')
        stamps = [(2, 8, 59, 59), (2, 9, 0, 0), (2, 16, 59, 59),
                  (2, 17, 0, 0), (3, 0, 0, 0), (3, 8, 59, 59), (3, 9, 0, 0)]
        entries = [(f'{i}-0', dict(price=str(10 + i), size='100',
                    ts=str(datetime(2026, 12, day, hour, minute, second,
                                    tzinfo=zone).timestamp())))
                   for i, (day, hour, minute, second) in enumerate(stamps, 1)]
        state = accumulate({}, entries[:3], zone, 9, 17)
        self.assertEqual(state['vwap'], '12.5')
        self.assertEqual(state['trades'], '2')
        paused = accumulate(state, entries[3:6], zone, 9, 17)
        self.assertEqual(paused['vwap'], state['vwap'])
        self.assertEqual(paused['session_date'], '2026-12-02')
        self.assertEqual(paused['cursor'], '6-0')
        resumed = accumulate(paused, entries[6:], zone, 9, 17)
        self.assertEqual(resumed['session_date'], '2026-12-03')
        self.assertEqual(resumed['vwap'], '17')
        self.assertEqual(resumed['trades'], '1')

    def test_overnight_beijing_nine_boundary(self):
        from datetime import datetime
        zone = ZoneInfo('Asia/Shanghai')
        before = datetime(2026, 12, 2, 8, 59, 59, tzinfo=zone).timestamp()
        opening = before + 1
        midnight = datetime(2026, 12, 3, 0, 0, tzinfo=zone).timestamp()
        self.assertEqual(session_date(before, zone, 9), '2026-12-01')
        self.assertEqual(session_date(opening, zone, 9), '2026-12-02')
        self.assertEqual(session_date(midnight, zone, 9), '2026-12-02')
        state = accumulate({}, [
            ('1-0', dict(price='10', size='100', ts=str(before))),
            ('2-0', dict(price='20', size='100', ts=str(opening))),
            ('3-0', dict(price='30', size='100', ts=str(midnight))),
        ], zone, 9)
        self.assertEqual(state['vwap'], '25')
        self.assertEqual(state['volume'], '200')

    def test_inclusive_cursor_successor(self):
        self.assertEqual(next_stream_id('0-0'), '0-1')
        self.assertEqual(next_stream_id('1704067200000-9'), '1704067200000-10')
        self.assertEqual(next_stream_id('1704067200000-18446744073709551615'),
                         '1704067200001-0')

    def test_weighting_and_resume(self):
        state = accumulate({}, [('1-0', dict(price='10', size='100', ts='1704067200'))], timezone.utc)
        state = accumulate(state, [('2-0', dict(price='20', size='300', ts='1704067201'))], timezone.utc)
        self.assertEqual(state['vwap'], '17.5')
        self.assertEqual(state['volume'], '400')
        self.assertEqual(state['trades'], '2')

    def test_reset_invalid_and_late_previous_day(self):
        entries = [
            ('1-0', dict(price='10', size='100', ts='1704067200')),
            ('2-0', dict(price='20', size='50', ts='1704153600')),
            ('3-0', dict(price='99', size='100', ts='1704067200')),
            ('4-0', dict(price='NaN', size='100', ts='1704153600')),
            ('5-0', dict(price='20', size='-1', ts='1704153600')),
        ]
        state = accumulate({}, entries, timezone.utc)
        self.assertEqual(state['session_date'], '2024-01-02')
        self.assertEqual(state['vwap'], '20')
        self.assertEqual(state['volume'], '50')
        self.assertEqual(state['cursor'], '5-0')


if __name__ == '__main__':
    unittest.main()
