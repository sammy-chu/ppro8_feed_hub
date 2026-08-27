import importlib.util, sys, pathlib

sys.argv = ['replay_session_writer.py', '--file', 'TR.txt', '--dry-run']
spec = importlib.util.spec_from_file_location(
    'rsw', pathlib.Path(__file__).resolve().parents[1] / 'replay_session_writer.py')
rsw = importlib.util.module_from_spec(spec)
spec.loader.exec_module(rsw)

BASE = {'ts': '1787702331.211', 'price': '10.02', 'size': '100',
        'bid': '10.00', 'ask': '10.02', 'mmid': 'ARCA', 'condition': '@',
        'market_time': '09:30:01.123'}


def test_row_prefix_shape_unchanged():
    """前四位必须仍是 [ts, price, size, side]，否则 _bars_from_tos 会错。"""
    r = rsw._tos_row(BASE)
    assert r[:4] == [1787702331211, 10.02, 100, 'B']


def test_bars_still_work_on_extended_row():
    r = rsw._tos_row(BASE)
    bars = rsw._bars_from_tos([(r[0], r[1], r[2], r[3])])
    assert bars[0]['volume'] == 100 and bars[0]['trade_count'] == 1


def test_derive_side():
    assert rsw._derive_side(10.02, 10.00, 10.02) == 'B'    # 打在卖价
    assert rsw._derive_side(10.00, 10.00, 10.02) == 'S'    # 打在买价
    assert rsw._derive_side(10.01, 10.00, 10.02) == ''     # 价差内，未知
    assert rsw._derive_side(10.01, 0.0,  0.0)   == ''      # 无报价，不猜


def test_upstream_side_wins():
    """上游若真给了 Side，不要用推导覆盖它。"""
    r = rsw._tos_row({**BASE, 'side': 'SELL'})
    assert r[3] == 'S'


def test_quote_fields_carried():
    r = rsw._tos_row(BASE)
    assert r[4] == 10.00 and r[5] == 10.02
    assert r[6] == 'ARCA' and r[8] == '09:30:01.123'


def test_dirty_row_returns_none():
    assert rsw._tos_row({'ts': 'x', 'price': '1', 'size': '1'}) is None
    assert rsw._tos_row({'price': '1', 'size': '1'}) is None
