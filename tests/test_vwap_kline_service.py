from datetime import datetime, timedelta
from decimal import Decimal as D
from zoneinfo import ZoneInfo
import unittest
from unittest.mock import patch

from vwap_kline_service import calculate, KlineService
from tos_vwap_dashboard import start_server
from urllib.request import urlopen
import json


START = datetime(2026, 12, 2, 9, tzinfo=ZoneInfo('Asia/Shanghai'))


def bar(i, price, size=100, synthetic=False):
    p = D(str(price))
    return (START+timedelta(minutes=i), p, p, p, p, D(str(size)), synthetic)


class KlineTests(unittest.TestCase):
    def test_incremental_overlap_replaces_revised_or_removed_bars(self):
        class Cursor:
            batch = []
            def __enter__(self): return self
            def __exit__(self, *_): pass
            def execute(self, *_): pass
            def fetchmany(self, _):
                batch, self.batch = self.batch, []
                return batch
        cursor = Cursor()
        class Connection:
            closed = False
            def cursor(self): return cursor
        service = KlineService(['X'], START.tzinfo)
        service.conn = Connection()
        def dbrow(i, price):
            b = bar(i, price)
            return ('X', b[0].replace(tzinfo=None), *b[1:])
        cursor.batch = [dbrow(0, 10), dbrow(1, 20)]
        service.refresh(START+timedelta(minutes=2))
        self.assertEqual(D(service.payload['rows'][0]['vwap']), 15)
        cursor.batch = [dbrow(0, 12), dbrow(2, 30)]
        service.refresh(START+timedelta(minutes=3))
        self.assertEqual(D(service.payload['rows'][0]['vwap']), 21)
        self.assertEqual(service.payload['rows'][0]['bars_count'], 2)
        cursor.batch = []
        service.refresh(START+timedelta(days=1, minutes=2))
        self.assertEqual(service.payload['rows'], [])

    def test_hlc3_weighting_bands_and_no_duplicate_minute(self):
        row = calculate('X', [bar(0, 10), bar(1, 20, 300)], START, START+timedelta(minutes=2))
        self.assertEqual(D(row['vwap']), D('17.5'))
        self.assertEqual(D(row['sigma']), D('18.75').sqrt())
        self.assertEqual(D(row['volume']), 400)
        self.assertEqual(row['bars_count'], 2)
        self.assertEqual(row['structure_state'], '样本不足')
        self.assertEqual(D(row['upper_2sigma']), D('17.5')+D('18.75').sqrt()*2)

    def test_down_background_with_short_rebound(self):
        bars = [bar(i, 160-i*.1) for i in range(55)]
        bars += [bar(i, 154.6+(i-55)*.1) for i in range(55, 60)]
        row = calculate('X', bars, START, START+timedelta(minutes=60))
        self.assertEqual(row['overall_state'], '重心下移')
        self.assertEqual(row['structure_state'], '向下延续')
        self.assertEqual(row['short_state'], '短期反弹')

    def test_upward_and_balanced_structures(self):
        up = calculate('X', [bar(i, 100+i*.1) for i in range(60)], START, START+timedelta(minutes=60))
        self.assertEqual(up['overall_state'], '重心上移')
        self.assertEqual(up['structure_state'], '向上延续')
        balanced = calculate('X', [bar(i, 100+(1 if i%2 else -1)) for i in range(60)], START, START+timedelta(minutes=60))
        self.assertEqual(balanced['structure_state'], '双向平衡')

    def test_missing_short_history_does_not_hide_session(self):
        row = calculate('X', [bar(0, 10), bar(10, 11), bar(11, 12)], START, START+timedelta(minutes=12))
        self.assertIsNotNone(row)
        self.assertEqual(row['missing_minutes'], 9)
        self.assertEqual(row['short_state'], '样本不足')
        self.assertIn('不补造', row['regime_reason'])

    def test_incomplete_synthetic_and_invalid_bars_excluded(self):
        bars = [bar(0, 10), bar(1, 99, synthetic=True), bar(2, 30, 0),
                bar(3, 40), bar(4, 50)]
        row = calculate('X', bars, START, START+timedelta(minutes=4, seconds=30))
        self.assertEqual(row['bars_count'], 2)
        self.assertEqual(D(row['volume']), 200)
        self.assertEqual(D(row['vwap']), 25)

    def test_snapshot_stales_without_new_db_response(self):
        service = KlineService(['X'], START.tzinfo)
        row = calculate('X', [bar(0, 10)], START, START+timedelta(minutes=1))
        service.payload['rows'] = [row]
        with patch('time.time', return_value=(START+timedelta(minutes=5)).timestamp()):
            result = service.snapshot()
            self.assertEqual(result['rows'], [])
            self.assertEqual(result['hidden_reasons']['数据过期'], 1)
        self.assertNotEqual(service.payload['rows'][0]['overall_state'], '数据过期')

    def test_any_insufficient_layer_filtered_and_counts_match(self):
        service = KlineService(['A', 'B', 'C', 'D'], START.tzinfo)
        good = dict(symbol='A', price_ts=START.timestamp(), fresh=True,
                    overall_state='重心下移', structure_state='低位整理', short_state='短期反弹')
        service.payload.update(rows=[good, dict(good, symbol='B', short_state='样本不足'),
                                     dict(good, symbol='C', overall_state='样本不足')],
                               hidden_reasons={'没有有效分钟K线': 1})
        with patch('time.time', return_value=START.timestamp()+30):
            result = service.snapshot()
            again = service.snapshot()
        self.assertEqual([r['symbol'] for r in result['rows']], ['A'])
        self.assertEqual(result['hidden_symbols'], 3)
        self.assertEqual(result['complete_symbols'], 1)
        self.assertEqual(result['hidden_reasons']['样本不足'], 2)
        self.assertEqual(result['hidden_reasons'], again['hidden_reasons'])

    def test_http_cached_provider(self):
        server = start_server(None, [], '', '', '127.0.0.1', 0,
                              snapshot_provider=lambda: dict(rows=[], mode='kline', error='test error'))
        try:
            with urlopen(f'http://127.0.0.1:{server.server_port}/api/vwap') as response:
                self.assertEqual(json.load(response)['error'], 'test error')
        finally:
            server.shutdown()
            server.server_close()


if __name__ == '__main__':
    unittest.main()
