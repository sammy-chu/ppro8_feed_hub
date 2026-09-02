"""Step 1 测试: 长影线相对前一根收盘价百分比 (shadow_pct)。
按既有范式: importlib 加载 + 伪造 argv。"""
import importlib.util, sys, pathlib
from datetime import datetime, timezone, timedelta

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
sys.argv = ['kline_pin_alert_tr.py', '--file', 'TR.txt']
spec = importlib.util.spec_from_file_location(
    'kpa', pathlib.Path(__file__).resolve().parents[1] / 'kline_pin_alert_tr.py')
kpa = importlib.util.module_from_spec(spec)
spec.loader.exec_module(kpa)

TZ = timezone(timedelta(hours=8))
T0 = 1788246000  # 2026-09-01 21:00 北京时间


def mk(bs, o, h, l, c):
    bt = datetime.fromtimestamp(bs, TZ)
    return {'symbol': 'X.TR', 'bar_time': bt, 'trade_date': bt.date(),
            'open': o, 'high': h, 'low': l, 'close': c,
            'volume': 1000, 'trades': 10, 'synthetic': False, '_bs': bs}


Q = lambda i: mk(T0 + 60 * i, 100.0, 100.5, 100.0, 100.25)  # rng=0.5 安静基准


def _base():
    return [Q(1), Q(2), Q(3)]  # bars[-1] = Q(3), close=100.25


def test_hammer_shadow_pct():
    # 前一根 close=100.25, 下影=2 -> round(2/100.25*100, 4)
    cur = mk(T0 + 60 * 4, 98.5, 98.5, 96.5, 98.5)  # rng=2, lower=2, body=0
    h = kpa._detect_one('X.TR', _base() + [cur])
    assert h is not None and h['pin_type'] == 'hammer'
    assert h['shadow_pct'] == round(2 / 100.25 * 100, 4)
    assert h['prev_close'] == 100.25


def test_shooting_star_shadow_pct():
    # 前一根 close=100.25, 上影=1.5 -> round(1.5/100.25*100, 4)
    cur = mk(T0 + 60 * 4, 100.0, 101.5, 100.0, 100.0)  # rng=1.5, upper=1.5
    h = kpa._detect_one('X.TR', _base() + [cur])
    assert h is not None and h['pin_type'] == 'shooting_star'
    assert h['shadow_pct'] == round(1.5 / 100.25 * 100, 4)


def test_prev_close_zero_gives_none():
    # 前一根 close=0 -> shadow_pct=None (prev_close 非正数)
    base = [Q(1), Q(2), mk(T0 + 60 * 3, 0.0, 0.5, 0.0, 0.0)]  # bars[-1].close=0
    cur = mk(T0 + 60 * 4, 98.5, 98.5, 96.5, 98.5)
    h = kpa._detect_one('X.TR', base + [cur])
    assert h is not None and h['shadow_pct'] is None
    assert h['prev_close'] == 0


def test_non_pin_still_none():
    # 非插针回归保护: 过滤链未被改动 (双侧影线均 0.4 < 0.45)
    cur = mk(T0 + 60 * 4, 99.8, 101.0, 99.0, 100.2)  # rng=2, upper=lower=0.8
    assert kpa._detect_one('X.TR', _base() + [cur]) is None
