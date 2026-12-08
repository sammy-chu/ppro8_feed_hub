import unittest
from suffix_verification import has_quote

class QuoteTests(unittest.TestCase):
    def test_quote_without_trade_is_valid(self):
        self.assertTrue(has_quote('<Level1Data Symbol="A.NQ" BidPrice="1.2"/>', 'A.NQ'))
    def test_empty_invalid_and_wrong_symbol(self):
        for text in ('<Level1Data Volume="100"/>', '<Level1Data Symbol="A.AM" LastPrice="1"/>', '<Level1Data LastPrice="nan"/>', '<Response><Success>false</Success><Level1Data LastPrice="1"/></Response>'):
            self.assertFalse(has_quote(text, 'A.NQ'))
