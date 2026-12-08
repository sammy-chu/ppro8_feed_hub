import unittest
from unittest.mock import patch,MagicMock
from urllib.error import HTTPError
from urllib.parse import urlparse,parse_qs
from io import BytesIO
from imbalance_monitor import set_output

class ImbalanceRequestTests(unittest.TestCase):
    def test_platform_error_body_is_visible(self):
        error=HTTPError('http://localhost',400,'bad',{},BytesIO(b'<Error>market extension is not valid</Error>'))
        with patch('imbalance_monitor.urlopen',side_effect=error):
            with self.assertRaisesRegex(RuntimeError,'market extension is not valid'):
                set_output('http://localhost','*.*',17002,True)

    def test_explicit_markets_are_encoded_without_changing_selector(self):
        response=MagicMock(status=200)
        response.read.return_value=b'<Response><Success>true</Success></Response>'
        with patch('imbalance_monitor.urlopen',return_value=response) as request:
            set_output('http://localhost','*.NQ,*.E1,*.TO',17002,True)
        params=parse_qs(urlparse(request.call_args.args[0]).query)
        self.assertEqual(params['symbol'],['*.NQ,*.E1,*.TO'])
        self.assertEqual(params['status'],['on'])

    def test_one_invalid_market_does_not_block_the_others(self):
        from imbalance_monitor import enable_outputs
        def send(base,selector,port,enabled):
            if selector=='*.E1':raise RuntimeError('invalid extension')
        with patch('imbalance_monitor.set_output',side_effect=send),self.assertLogs(level='ERROR'):
            accepted,errors=enable_outputs('http://localhost','*.NQ,*.E1,*.TO,*.NQ',17002)
        self.assertEqual(accepted,['*.NQ','*.TO'])
        self.assertEqual(len(errors),1)
        self.assertIn('*.E1',errors[0])
