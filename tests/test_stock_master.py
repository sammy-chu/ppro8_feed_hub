import csv
import tempfile
import unittest
from pathlib import Path
from stock_master import build

class StockMasterTests(unittest.TestCase):
    def test_mapping_and_stable_identity(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            source = root / 'source.csv'
            source.write_text('ticker_id,name,description,exchange,sector,industry,type\nNASDAQ:ABC,ABC,ABC Inc,NASDAQ,Technology,Software,stock\nOTC:XYZ,XYZ,XYZ Inc,OTC,,,stock\n', encoding='utf-8')
            rows, version = build(source, root)
            self.assertEqual(rows[0]['mapping_status'], 'inferred')
            self.assertEqual(rows[0]['ppro8_symbol'], '')
            self.assertEqual(rows[1]['mapping_status'], 'unresolved')
            (root / 'headquarters_symbols').mkdir()
            (root / 'headquarters_symbols/NQ.txt').write_text('ABC.NQ\n')
            updated, _ = build(source, root)
            self.assertEqual(updated[0]['mapping_status'], 'listed')
            self.assertEqual(updated[0]['instrument_id'], rows[0]['instrument_id'])
            (root / 'logs').mkdir()
            (root / 'logs/suffix_verification.json').write_text('{"results":{"ABC":{"status":"confirmed","candidates":["ABC.NY"]}}}')
            conflict, _ = build(source, root)
            self.assertEqual(conflict[0]['mapping_status'], 'conflict')
            self.assertEqual(conflict[0]['ppro8_symbol'], '')

    def test_duplicate_rejected(self):
        with tempfile.TemporaryDirectory() as folder:
            source = Path(folder) / 'bad.csv'
            row = 'NASDAQ:A,A,A,NASDAQ,S,I,stock\n'
            source.write_text('ticker_id,name,description,exchange,sector,industry,type\n' + row + row)
            with self.assertRaises(ValueError):
                build(source, Path(folder))

if __name__ == '__main__':
    unittest.main()
