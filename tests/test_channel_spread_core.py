import unittest
from decimal import Decimal

from channel_spread_core import best_quotes, compare


class ChannelSpreadCoreTests(unittest.TestCase):
    def test_best_prices_and_invalid_entries(self):
        raw = {'10.00|BRUC': '3,1,x,y,123', '10.10|BRUC': '4,2',
               '9.90|BLUE': '2', '10.00|MOON': '1',
               '0|BAD': '1', 'NaN|BAD': '1', '9|ZERO': '0',
               '11|+++': '10', 'bad': '1', '12|ERR': 'x'}
        bid = best_quotes(raw, 'bid')
        ask = best_quotes(raw, 'ask')
        self.assertEqual(bid['BRUC']['price'], Decimal('10.10'))
        self.assertIsNone(bid['BRUC']['recv'])
        self.assertEqual(ask['BRUC']['price'], Decimal('10.00'))
        self.assertEqual(ask['BRUC']['recv'], '123')
        self.assertEqual(set(bid), {'BRUC', 'BLUE', 'MOON'})
        with self.assertRaises(ValueError):
            best_quotes(raw, 'wrong')

    def test_l1_filter_inclusive_boundary(self):
        raw = {'9|A': '1', '10|B': '1', '11|C': '1'}
        self.assertEqual(set(best_quotes(raw, 'bid', Decimal('10'))), {'A', 'B'})
        self.assertEqual(set(best_quotes(raw, 'ask', Decimal('10'))), {'B', 'C'})

    def test_pairwise_threshold_and_independent_sides(self):
        asks = best_quotes({'375.30|BRUC': '61', '375.38|BLUE': '1',
                            '375.57|MOON': '8'}, 'ask')
        rows = compare('ADI.BL', 'ask', asks)
        self.assertEqual([r['spread'] for r in rows], ['0.19', '0.27'])
        self.assertTrue(all(r['side'] == 'ask' for r in rows))
        bids = best_quotes({'10.00|BRUC': '1', '10.10|BLUE': '2'}, 'bid')
        self.assertEqual(compare('ADI.BL', 'bid', bids)[0]['spread'], '0.10')
        self.assertEqual(compare('ADI.BL', 'bid', {'BRUC': bids['BRUC']}), [])
        self.assertEqual(len(compare('ADI.BL', 'ask', asks, Decimal('0'))), 3)


if __name__ == '__main__':
    unittest.main()
