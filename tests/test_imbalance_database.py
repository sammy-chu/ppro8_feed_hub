import io
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from imbalance_monitor import Feed, HistoryDatabase


class HistoryTests(unittest.TestCase):
    def test_every_update_and_repeat_survive_restart(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "history.sqlite3"
            feed = Feed(Path(folder), path)
            database = HistoryDatabase(path)
            output = io.StringIO()
            for line in [
                'Message=Imbalance,Symbol=A.PA,Side=B,Volume=10,AuctionPrice=1.23456789',
                'Message=Imbalance,Symbol=A.PA,Side=S,Volume=7,AuctionPrice=1.23456789',
                'Message=Imbalance,Symbol=B.NQ,Side=B,Volume=20',
                'Message=Imbalance,Symbol=A.PA,Side=S,Volume=7,AuctionPrice=1.23456789',
            ]:
                feed.ingest(line.encode(), ('127.0.0.1', 1234), output, database)
            database.close()
            database = HistoryDatabase(path)
            rows = database.connection.execute(
                'SELECT symbol,side,volume,auction_price,fields_json,raw FROM imbalance_history ORDER BY id'
            ).fetchall()
            self.assertEqual(len(rows), 4)
            self.assertEqual([r[2] for r in rows], ['10', '7', '20', '7'])
            self.assertEqual(rows[0][3], '1.23456789')
            self.assertEqual(json.loads(rows[0][4])['Side'], 'B')
            self.assertIn('Volume=10', rows[0][5])
            self.assertEqual(feed.snapshot()['database_saved'], 4)
            self.assertEqual(len(feed.snapshot()['latest']), 2)
            database.close()


if __name__ == '__main__':
    unittest.main()
