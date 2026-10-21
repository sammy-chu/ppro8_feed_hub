import importlib.util, sys, pathlib
from collections import deque

sys.argv = ['spike_retrace_alert_tr.py', '--file', 'TR.txt']
spec = importlib.util.spec_from_file_location(
    'sra', pathlib.Path(__file__).resolve().parents[1] / 'spike_retrace_alert_tr.py')
sra = importlib.util.module_from_spec(spec)
spec.loader.exec_module(sra)

T0 = 1787727000.0
def dq(seq):                      # seq: [(dt, price, size)]
    return deque([(T0 + dt, p, v) for dt, p, v in seq])

def test_vol_not_enough():
    d = dq([(0.0, 10.00, 100), (1.0, 10.40, 100)])
    assert sra._eval_trigger(d, T0 + 2.0) is None

def test_range_not_enough():
    d = dq([(0.0, 10.00, 20000), (1.0, 10.10, 20000)])
    assert sra._eval_trigger(d, T0 + 2.0) is None

def test_up_spike():
    d = dq([(-1.0, 10.00, 5000), (0.5, 10.20, 20000), (1.5, 10.35, 20000)])
    t = sra._eval_trigger(d, T0 + 2.0)
    assert t['direction'] == 'up'
    assert t['anchor'] == 10.35
    assert t['start_price'] == 10.00      # 窗外无成交, 回退窗内首笔
    assert t['win_vol'] == 45000

def test_down_spike():
    d = dq([(-1.0, 10.00, 5000), (0.5, 9.80, 20000), (1.5, 9.65, 20000)])
    t = sra._eval_trigger(d, T0 + 2.0)
    assert t['direction'] == 'down' and t['anchor'] == 9.65

def test_up_then_down_takes_larger_leg():
    # 起始10.00, 冲高10.10(+0.10), 砸到9.75(-0.25) -> down
    d = dq([(-1.0, 10.00, 5000), (0.5, 10.10, 20000), (1.5, 9.75, 20000)])
    t = sra._eval_trigger(d, T0 + 2.0)
    assert t['direction'] == 'down' and t['anchor'] == 9.75

def test_old_ticks_excluded():
    # 大涨发生在 8 秒前, 已滑出 5s 窗
    d = dq([(-8.0, 10.00, 20000), (-7.0, 10.40, 20000), (0.0, 10.40, 20000)])
    assert sra._eval_trigger(d, T0 + 1.0) is None

def test_start_price_fallback():
    d = dq([(0.1, 10.00, 20000), (1.0, 10.35, 20000)])
    t = sra._eval_trigger(d, T0 + 2.0)
    assert t['start_price'] == 10.00 and t['direction'] == 'up'