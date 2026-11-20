import unittest
from decimal import Decimal
from channel_ask_spread_monitor import best_asks, comparisons


class ChannelAskSpreadTests(unittest.TestCase):
    def test_best_asks_and_pairwise_spreads(self):
        book = {'375.30|BRUC': '61,1', '375.32|BRUC': '15,2',
                '375.38|BLUE': '1,3', '375.57|MOON': '8,4',
                '375.30|+++': '61,1', '1|BLUE': '0,5', 'bad': '2'}
        asks = best_asks(book)
        self.assertEqual(asks['BRUC'], (Decimal('375.30'), 61))
        self.assertEqual([row[-1] for row in comparisons(asks)],
                         [Decimal('0.08'), Decimal('0.19'), Decimal('0.27')])
        self.assertEqual(len(list(comparisons(asks, Decimal('0.20')))), 1)
        self.assertEqual(set(best_asks(book, {'BLUE', 'MOON'})), {'BLUE', 'MOON'})


if __name__ == '__main__':
    unittest.main()
