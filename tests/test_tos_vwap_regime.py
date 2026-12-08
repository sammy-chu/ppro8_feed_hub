import json
import unittest

from tos_vwap_regime import update as update_actual, reset, describe


def update(state, ts, price, tick_size=.01):
    # Exercise a configured five-minute profile in the existing direction tests.
    state.update(regime_window_secs='300', regime_min_samples='48', regime_max_gap_secs='15')
    update_actual(state, ts, price, tick_size)


class RegimeTests(unittest.TestCase):
    def test_default_longer_window_accepts_sparse_real_samples(self):
        state = dict(vwap='100', sigma='1', vwap_slope='.04')
        for i in range(28):
            update_actual(state, 1000+i*30, 101)
        self.assertEqual(state['market_state'], 'bullish')
        self.assertGreaterEqual(float(state['regime_span_secs']), 720)
        self.assertLess(int(state['regime_samples']), 48)
        self.assertEqual(int(state['crossings_window']), 0)
        update_actual(state, 1900, 101)
        self.assertLessEqual(float(state['regime_span_secs']), 900)
        update_actual(state, 2100, 101)
        self.assertEqual(state['market_state'], 'insufficient')

    def test_config_survives_session_reset(self):
        state = dict(regime_window_secs='1800', regime_min_samples='24', market_state='bullish')
        reset(state)
        self.assertEqual(state['regime_window_secs'], '1800')
        self.assertNotIn('market_state', state)
    def test_transition_is_not_a_confirmation_timer(self):
        state = dict(market_state='transition', candidate_state='transition',
                     state_duration_secs='1251', price_z='.64', slope_s='.00063',
                     above_pct='100', below_pct='0')
        label, reason = describe(state)
        self.assertEqual(label, '偏多整理')
        self.assertIn('未达向上失衡', reason)
        state.update(candidate_state='bullish', state_duration_secs='20')
        self.assertEqual(describe(state), ('向上失衡·确认中', '条件持续 20/60 秒'))
        state.update(candidate_state='transition', price_z='-.64', slope_s='-.00063',
                     above_pct='0', below_pct='100')
        self.assertEqual(describe(state)[0], '偏空整理')

    def series(self, slope, price):
        state = dict(vwap='100', sigma='1', vwap_slope=str(slope))
        for i in range(73):
            update(state, 1000+i*5, price(i) if callable(price) else price)
            # Simulate a persisted checkpoint round trip every sample.
            state = json.loads(json.dumps(state))
        return state

    def test_bullish_bearish_and_normalized_metrics(self):
        bullish = self.series(.04, 101)
        self.assertEqual(bullish['market_state'], 'bullish')
        self.assertEqual(float(bullish['above_pct']), 100)
        self.assertEqual(float(bullish['price_z']), 1)
        self.assertEqual(float(bullish['slope_s']), .04)
        self.assertGreaterEqual(float(bullish['state_duration_secs']), 60)
        bearish = self.series(-.04, 99)
        self.assertEqual(bearish['market_state'], 'bearish')
        self.assertEqual(float(bearish['below_pct']), 100)

    def test_balance_and_conflicting_direction(self):
        state = self.series(0, lambda i: 100.5 if i % 2 else 99.5)
        self.assertEqual(state['market_state'], 'balance')
        self.assertGreaterEqual(int(state['crossings_5m']), 3)
        self.assertEqual(float(state['within_1sigma_pct']), 100)
        self.assertEqual(self.series(-.04, 101)['market_state'], 'transition')

    def test_warmup_confirmation_and_gap(self):
        state = dict(vwap='100', sigma='1', vwap_slope='.04')
        for i in range(59):
            update(state, 1000+i*5, 101)
        self.assertEqual(state['market_state'], 'transition')
        self.assertEqual(float(state['state_duration_secs']), 50)
        update(state, 1500, 101)
        self.assertEqual(state['market_state'], 'insufficient')
        self.assertEqual(float(state['state_duration_secs']), 0)

    def test_neutral_buffer_duplicate_sampling_zero_sigma_reset(self):
        state = self.series(0, lambda i: 100.05 if i % 2 else 99.95)
        self.assertEqual(int(state['crossings_5m']), 0)
        self.assertEqual(float(state['above_pct']), 0)
        before = state['regime_history']
        update(state, 1361, 110)
        self.assertEqual(state['regime_history'], before)
        state['sigma'] = '0'
        update(state, 1365, 101)
        self.assertEqual(state['market_state'], 'insufficient')
        self.assertNotIn('price_z', state)
        reset(state)
        self.assertNotIn('regime_history', state)
        self.assertNotIn('market_state', state)


if __name__ == '__main__':
    unittest.main()
