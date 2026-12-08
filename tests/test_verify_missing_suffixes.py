import tempfile
import unittest
from pathlib import Path
from verify_missing_suffixes import load_bases, parse_snapshot, classify


class AuditTests(unittest.TestCase):
    def test_preserves_internal_dots(self):
        with tempfile.TemporaryDirectory() as folder:
            p = Path(folder) / 'list.txt'
            p.write_text('AAC.U.BL\nAAC.U.BL\nABC\n')
            self.assertEqual(load_bases(p), ['AAC.U', 'ABC'])

    def test_valid_and_missing_quote(self):
        self.assertTrue(parse_snapshot('<Level1Data Symbol="A.NQ" FirstPrice="12"/>', 'A.NQ')[0])
        self.assertFalse(parse_snapshot('<Level1Data Symbol="A.NQ" LastPrice="nan"/>', 'A.NQ')[0])
        with self.assertRaises(ValueError):
            parse_snapshot('<Level1Data Symbol="A.NY" LastPrice="12"/>', 'A.NQ')

    def test_failed_alternative_does_not_prove_unique_suffix(self):
        self.assertEqual(classify({'A.NQ': {'status': 'valid'}, 'A.NY': {'status': 'error'}})[0], 'request_failed')
        self.assertEqual(classify({'A.NQ': {'status': 'valid'}, 'A.NY': {'status': 'no_quote'}})[0], 'confirmed')
        self.assertEqual(classify({'A.NQ': {'status': 'valid'}, 'A.NY': {'status': 'valid'}})[0], 'conflict')
