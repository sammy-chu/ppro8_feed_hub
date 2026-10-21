import importlib.util, sys, pathlib

# 主程序在模块级 parse_args，import 前先伪造 argv
sys.argv = ['replay_session_writer.py', '--file', 'TR.txt', '--dry-run']
spec = importlib.util.spec_from_file_location(
    'rsw', pathlib.Path(__file__).resolve().parents[1] / 'replay_session_writer.py')
rsw = importlib.util.module_from_spec(spec)
spec.loader.exec_module(rsw)


def test_single_minute():
    rows = [(60000, 10.0, 100, 'B'), (60500, 11.0, 100, 'S'), (60900, 9.0, 200, 'B')]
    bars = rsw._bars_from_tos(rows)
    assert len(bars) == 1
    b = bars[0]
    assert (b['time'], b['open'], b['high'], b['low'], b['close']) == (60000, 10.0, 11.0, 9.0, 9.0)
    assert b['volume'] == 400 and b['trade_count'] == 3
    assert abs(b['vwap'] - (10 * 100 + 11 * 100 + 9 * 200) / 400) < 1e-9


def test_minute_boundary_and_gap():
    rows = [(0, 10.0, 1, 'B'), (59_999, 12.0, 1, 'B'), (180_000, 13.0, 1, 'B')]
    bars = rsw._bars_from_tos(rows)
    assert [b['time'] for b in bars] == [0, 180_000]      # 空分钟不补


def test_key_order_and_fields():
    bars = rsw._bars_from_tos([(0, 10.0, 1, 'B')])
    assert list(bars[0].keys()) == ['time', 'open', 'high', 'low', 'close',
                                    'volume', 'trade_count', 'vwap']
    assert '_pv' not in bars[0]


def test_unsorted_input_must_be_sorted_first():
    """乱序会把一分钟切成多根 —— 这是必须先排序的证明。"""
    rows = [(0, 10.0, 1, 'B'), (120_000, 12.0, 1, 'B'), (30_000, 11.0, 1, 'B')]
    assert len(rsw._bars_from_tos(rows)) == 3                       # 坏结果
    assert len(rsw._bars_from_tos(sorted(rows, key=lambda r: r[0]))) == 2   # 好结果
