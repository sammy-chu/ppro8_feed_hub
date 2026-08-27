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
    bids_lv, _ = rsw._parse_l2_hash({'10.000000|MM1': '500,1,,'})
    asks_lv, _ = rsw._parse_l2_hash({'10.020000|MM1': '300,1,,'})
    b.replace_l2_side('B', bids_lv)
    b.replace_l2_side('A', asks_lv)
    bids, asks = b.snapshot()
    assert bids and asks

    bids_lv, _ = rsw._parse_l2_hash({})              # 买侧全撤
    b.replace_l2_side('B', bids_lv)
    bids, asks = b.snapshot()
    assert bids == [] and asks, "买侧应被清空，卖侧应保留"


def test_both_sides_empty():
    b = _mk()
    bids_lv, _ = rsw._parse_l2_hash({})
    asks_lv, _ = rsw._parse_l2_hash({})
    b.replace_l2_side('B', bids_lv)
    b.replace_l2_side('A', asks_lv)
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


def test_parse_l2_hash_extracts_recv():
    """S8: 第5段是 hub 收包 epoch, 应解析为 ms; 旧数据(无第5段)回落 0。"""
    lv, recv = rsw._parse_l2_hash({'10.000000|MM1': '500,1,,,1787702331.211'})
    assert lv == {'10.000000|MM1': (500, 1)}
    assert recv == 1787702331211

    lv, recv = rsw._parse_l2_hash({'10.000000|MM1': '500,1,,'})   # 旧格式
    assert lv == {'10.000000|MM1': (500, 1)}
    assert recv == 0


def test_sync_one_batch_book_ts_uses_recv():
    """S8: book ts 取两侧 max_recv 较大者; 无第5段回落读取时刻。"""
    class _Pipe:
        def __init__(self, res): self._res = res
        def hgetall(self, k): pass
        def execute(self): return self._res
    class _R:
        def __init__(self, res): self._res = res
        def pipeline(self, transaction=False): return _Pipe(self._res)

    rsw._book_ts.pop('T', None)
    rsw._sync_one_batch(_R([{'bid': '10.0', 'ask': '10.02'},
                            {'10.000000|MM1': '500,1,,,1787702331.211'},
                            {'10.020000|MM1': '300,1,,,1787702331.611'}]), ['T'])
    assert rsw._book_ts['T'] == 1787702331611      # 两侧较新的 recv


def test_l2_hard_filter_counted():
    """S9: 穿越 L1 的 L2 档被硬过滤时只计数不改变行为。"""
    rsw._l2_filtered[:] = [0, 0]
    b = rsw.OrderBook('T')
    b.update_l1(bid=10.00, ask=10.02)
    # 买侧最优档 10.05 高于 l1_bid=10.00 → 穿越，应计数；卖侧 10.01 低于 l1_ask=10.02 → 也应计数
    bids_lv, _ = rsw._parse_l2_hash({'10.050000|MM1': '500,1,,'})
    asks_lv, _ = rsw._parse_l2_hash({'10.010000|MM1': '300,1,,'})
    b.replace_l2_side('B', bids_lv)
    b.replace_l2_side('A', asks_lv)
    bids, asks = b.snapshot()
    assert bids == [] and asks == []               # 行为不变：两侧仍被丢弃
    assert rsw._l2_filtered == [1, 1]              # 计数 +1/+1


def test_l2_hard_filter_keeps_valid_levels():
    """S9: 在价差内的正常档位不该被计数。"""
    rsw._l2_filtered[:] = [0, 0]
    b = rsw.OrderBook('T')
    b.update_l1(bid=10.00, ask=10.02)
    bids_lv, _ = rsw._parse_l2_hash({'10.000000|MM1': '500,1,,'})
    asks_lv, _ = rsw._parse_l2_hash({'10.020000|MM1': '300,1,,'})
    b.replace_l2_side('B', bids_lv)
    b.replace_l2_side('A', asks_lv)
    bids, asks = b.snapshot()
    assert bids and asks                           # 正常档位保留
    assert rsw._l2_filtered == [0, 0]              # 无过滤
