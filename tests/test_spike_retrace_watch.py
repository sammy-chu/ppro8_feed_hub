import importlib.util, sys, pathlib
sys.argv = ['spike_retrace_alert_tr.py', '--file', 'TR.txt']
spec = importlib.util.spec_from_file_location(
    'sra', pathlib.Path(__file__).resolve().parents[1] / 'spike_retrace_alert_tr.py')
sra = importlib.util.module_from_spec(spec); spec.loader.exec_module(sra)

T0 = 1787727000.0
def reset():
    sra._ticks.clear(); sra._state.clear(); sra._block_until.clear(); sra._stats.clear()
    sra.args.cooldown_secs = 0.0; sra.args.rearm_secs = 0.0

def feed(seq):
    """seq: [(dt, price, size)] -> 返回全部 hit"""
    out = []
    for dt, p, v in seq:
        h = sra.on_tick('T', T0 + dt, p, v)
        if h: out.append(h)
    return out

SPIKE = [(-1.0, 10.00, 5000), (0.5, 10.20, 20000), (1.0, 10.35, 20000)]
# 窗幅 0.35, 起始 10.00, 锚 10.35, move 0.35, 门槛 0.11667

def test_hit_within_watch():
    reset()
    hits = feed(SPIKE + [(2.0, 10.30, 100), (3.0, 10.22, 100)])
    assert len(hits) == 1
    h = hits[0]
    assert h['direction'] == 'up' and h['anchor_price'] == 10.35
    assert abs(h['retrace_abs'] - 0.13) < 1e-9
    assert abs(h['retrace_th'] - 0.35/3) < 1e-9
    assert h['watch_elapsed_secs'] == 2.0   # 相对 spike_ts=T0+1.0 的 T0+3.0

def test_retrace_not_enough():
    reset()
    assert feed(SPIKE + [(2.0, 10.30, 100), (3.5, 10.28, 100)]) == []

def test_retrace_after_deadline():
    reset()
    assert feed(SPIKE + [(5.0, 10.10, 100)]) == []   # 超过 spike_ts+3s
    assert sra._stats['expired'] == 1

def test_anchor_update_raises_threshold():
    reset()
    # 锚点升到 10.50 -> move 0.50, 门槛 0.1667; 回撤 0.13 不再达标
    assert feed(SPIKE + [(1.5, 10.50, 100), (2.5, 10.37, 100)]) == []

def test_down_spike_bounce():
    reset()
    seq = [(-1.0, 10.00, 5000), (0.5, 9.80, 20000), (1.0, 9.65, 20000),
           (2.0, 9.78, 100)]
    hits = feed(seq)
    assert len(hits) == 1 and hits[0]['direction'] == 'down'
    assert abs(hits[0]['retrace_abs'] - 0.13) < 1e-9

def test_no_cooldown_allows_immediate_retrigger():
    reset()
    hits = feed(SPIKE + [(2.0, 10.22, 100), (2.2, 10.21, 20000), (2.6, 10.12, 100)])
    assert len(hits) >= 2          # 0 冷却下同段行情可连续命中

def test_cooldown_suppresses():
    reset(); sra.args.cooldown_secs = 15.0
    hits = feed(SPIKE + [(2.0, 10.22, 100), (2.2, 10.21, 20000), (2.6, 10.12, 100)])
    assert len(hits) == 1