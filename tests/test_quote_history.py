import ast
from datetime import datetime
from pathlib import Path
import threading
import time
import unittest

from callback_diagnostics import timed_lock
from detection_common.quote_history import QuoteHistory
from detection_common.ticks import normalize
from microstructure.model import Config, Detector


def epoch(value):
    return datetime.fromisoformat(value + '+08:00').timestamp()


class QuoteHistoryTests(unittest.TestCase):
    def test_delayed_cluster_uses_past_quote_through_hub_callbacks(self):
        tree = ast.parse((Path(__file__).resolve().parents[1] / 'ppro8_feed_hub.py').read_text(encoding='utf-8'))
        functions = [n for n in tree.body if isinstance(n, ast.FunctionDef)
                     and n.name in ('_on_tos', '_on_l2_l1')]
        rows = []
        ns = dict(time=time, timed_lock=timed_lock, _l2_raw_recorder=None,
                  _quote_history=QuoteHistory(), _tos_buf=[], _tos_buf_lock=threading.Lock(),
                  _TOS_BUF_SIZE=1, _tos_last_flush=[0], _flush_tos_buf=rows.extend,
                  _l2l1_buf=[], _l2l1_buf_lock=threading.Lock(), _L2L1_BUF_SIZE=100,
                  _flush_l2l1_buf=lambda rows: None)
        ns['_mark_snapshot_seen'] = lambda symbol: None
        exec(compile(ast.Module(body=functions, type_ignores=[]), '<hub callbacks>', 'exec'), ns)
        from unittest.mock import patch
        received = epoch('2026-10-27T14:13:35')
        with patch.object(time, 'time_ns', return_value=int(received * 1e9)):
            for mt in ('14:13:32.687', '14:13:34.955'):
                ns['_on_l2_l1'](f'Symbol=LITZ.BL,Message=L1,MarketTime={mt},BidPrice=29.20,AskPrice=29.30')
            ns['_on_tos']('\n'.join('Symbol=LITZ.BL,Message=TOS,MarketTime=14:13:34.784,Price=29.22,Size=50,Type=0'
                                   for _ in range(5)))
        self.assertEqual(len(rows), 5)
        ticks = []
        for i, row in enumerate(rows):
            sym, ts, price, size, mt, _, _, _, _, bid, ask, bt, at = row
            self.assertEqual((bt, at), ('14:13:32.687',) * 2)
            ticks.append(normalize(sym, str(i), dict(ts=received, market_time=mt, price=price,
                         size=size, bid=bid, ask=ask, bid_market_time=bt, ask_market_time=at)))
        for profile, window in [('split', 50), ('absorption', 3000)]:
            self.assertEqual(Detector(Config(profile, window)).process({}, ticks[-1], ticks)[0]['kind'],
                             'CLUSTER_DETECTED')

    def test_independent_sides_out_of_order_and_reception_cutoff(self):
        history = QuoteHistory()
        received = epoch('2026-10-27T14:00:01')
        history.update('X', '14:00:00.100', received, bid=10, ask=11)
        history.update('X', '14:00:00.300', received + .1, bid=10.5)
        history.update('X', '14:00:00.200', received + .2, bid=10.2)
        history.update('X', '14:00:00.150', received + 2, ask=12)
        result = history.asof('X', '14:00:00.250', received + 1)
        self.assertEqual((result['bid'], result['ask']), (10.2, 11))
        self.assertEqual(history.asof('X', '14:00:00.350', received + 1)['bid'], 10.5)
        self.assertEqual(history.asof('Y', '14:00:00.350', received + 1), {})

    def test_missing_future_only_retention_and_midnight(self):
        history = QuoteHistory(max_updates=2)
        received = epoch('2026-10-28T00:00:01')
        history.update('X', '23:59:59.900', received, bid=10, ask=11)
        history.update('X', '00:00:00.200', received, bid=12)
        self.assertEqual(history.asof('X', '00:00:00.100', received)['bid'], 10)
        history.update('X', '00:00:00.300', received, bid=13)
        self.assertNotIn('bid', history.asof('X', '00:00:00.100', received))
        self.assertEqual(history.asof('X', '', received), {})
        history.update('X', '', received, ask=99)
        self.assertEqual(history.asof('X', '00:00:00.400', received)['ask'], 11)


if __name__ == '__main__':
    unittest.main()
