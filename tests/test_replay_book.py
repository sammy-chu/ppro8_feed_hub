import importlib.util, sys, pathlib

sys.argv = ['replay_session_writer.py', '--file', 'TR.txt', '--dry-run']
spec = importlib.util.spec_from_file_location(
    'rsw', pathlib.Path(__file__).resolve().parents[1] / 'replay_session_writer.py')
rsw = importlib.util.module_from_spec(spec)
spec.loader.exec_module(rsw)


def _mk(bid=10.0, ask=10.02):
    b = rsw.OrderBook('T')
    b.update_l1(bid=bid, ask=ask)
    return b


def test_empty_side_clears_that_side():
    """夜盘单侧全撤：hash 变空必须清掉该侧，不能留旧档。"""
    b = _mk()
    b.replace_l2_side('B', rsw._parse_l2_hash({'10.000000|MM1': '500,1,,'}))
    b.replace_l2_side('A', rsw._parse_l2_hash({'10.020000|MM1': '300,1,,'}))
    bids, asks = b.snapshot()
    assert bids and asks

    b.replace_l2_side('B', rsw._parse_l2_hash({}))       # 买侧全撤
    bids, asks = b.snapshot()
    assert bids == [] and asks, "买侧应被清空，卖侧应保留"


def test_both_sides_empty():
    b = _mk()
    b.replace_l2_side('B', rsw._parse_l2_hash({}))
    b.replace_l2_side('A', rsw._parse_l2_hash({}))
    assert b.snapshot() == ([], [])


def test_sync_one_batch_clears_side(monkeypatch):
    """覆盖 bug 所在的调用点：批同步拿到空 hash 时也要清侧。"""
    class _Pipe:
        def __init__(self, res): self._res = res
        def hgetall(self, k): pass
        def execute(self): return self._res
    class _R:
        def __init__(self, res): self._res = res
        def pipeline(self, transaction=False): return _Pipe(self._res)

    # 第一轮：两侧都有量
    rsw._sync_one_batch(_R([{'bid': '10.0', 'ask': '10.02'},
                            {'10.000000|MM1': '500,1,,'},
                            {'10.020000|MM1': '300,1,,'}]), ['T'])
    assert rsw._get_book('T').snapshot()[0]

    # 第二轮：买侧 hash 为空
    rsw._sync_one_batch(_R([{'bid': '10.0', 'ask': '10.02'},
                            {},
                            {'10.020000|MM1': '300,1,,'}]), ['T'])
    assert rsw._get_book('T').snapshot()[0] == []


def test_l1_uses_hub_ts():
    rsw._l1_last.clear()
    rsw._buf.clear()
    rsw._maybe_append_l1('T', {'bid': '10.0', 'ask': '10.02', 'bid_size': '5',
                               'ask_size': '3', 'ts': '1787702331.211',
                               'market_time': '09:30:01.123'})
    row = rsw._buf['T'][0]
    assert row[0] == 'l' and row[1] == 1787702331211
    assert row[6] == '09:30:01.123'


def test_l1_ts_fallback_counted():
    rsw._l1_last.clear()
    rsw._buf.clear()
    before = rsw._l1_ts_fallback[0]
    rsw._maybe_append_l1('T2', {'bid': '10.0', 'ask': '10.02'})
    assert rsw._l1_ts_fallback[0] == before + 1
