"""Step 7 测试: 全量 K 线指标正确性 (snapshot + _bar_metrics + _row_tuple)。
按既有范式: importlib 加载 + 伪造 argv。"""
import importlib.util, sys, pathlib

sys.argv = ['tail_rally_alert_tr.py', '--file', 'TR.txt']
spec = importlib.util.spec_from_file_location(
    'tra', pathlib.Path(__file__).resolve().parents[1] / 'tail_rally_alert_tr.py')
tra = importlib.util.module_from_spec(spec)
spec.loader.exec_module(tra)

S = lambda h, m, s: h * 3600 + m * 60 + s
BASE_TS = 1787727000.0


def _reset():
    tra._cur.clear(); tra._minbars.clear(); tra._hod.clear()
    tra._day.clear(); tra._ticks.clear(); tra._just_closed.clear()
    tra._prev_price.clear(); tra._stats['late'] = 0


def _feed(sym, seq):
    for mt, p, v, d in seq:
        tra.on_tick(sym, BASE_TS + mt, mt, p, v, d)


def _feed_baseline(sym, vol_per_min, price=1000.0, n=21):
    """n 根已收线分钟基线。"""
    base_mt = S(17, 0, 0)
    for i in range(n):
        tra.on_tick(sym, BASE_TS + base_mt + i * 60, base_mt + i * 60,
                    price, vol_per_min, 1)


# ── _bar_metrics 正确性 ──

def test_bar_metrics_basic():
    _reset()
    tra._hod['T'] = 100.0  # 设定 hod_prev
    _feed('T', [(S(17, 55, 0), 100.0, 10, 1),
                (S(17, 55, 5), 110.0, 20, 1),
                (S(17, 55, 10), 95.0, 30, -1),
                (S(17, 55, 59), 108.0, 40, 1)])
    b = tra._bar_metrics(tra._cur.get('T'))
    assert b is not None
    assert b['open'] == 100.0
    assert b['high'] == 110.0
    assert b['low'] == 95.0
    assert b['last'] == 108.0
    assert b['vol'] == 100  # 10+20+30+40
    assert b['cnt'] == 4
    assert abs(b['bar_ret'] - 0.08) < 1e-9  # (108-100)/100
    assert abs(b['body_ratio'] - (8/15)) < 1e-9  # |108-100|/(110-95)
    assert abs(b['upper_shadow'] - 0.02) < 1e-9  # (110-108)/100
    assert abs(b['lower_shadow'] - 0.05) < 1e-9  # (100-95)/100
    assert b['is_new_high'] == True  # 110 > 100
    assert b['hod_prev'] == 100.0
    assert b['nh_vol'] == 60  # 20+40 (价格 > 100 的 volume)
    assert abs(b['nh_vol_ratio'] - 0.6) < 1e-9  # 60/100


def test_bar_metrics_first_bar():
    """当日第一根: hod_prev=0, is_new_high=None, hod_prev=None"""
    _reset()
    _feed('T', [(S(17, 55, 0), 100.0, 10, 1)])
    b = tra._bar_metrics(tra._cur.get('T'))
    assert b is not None
    assert b['is_new_high'] is None
    assert b['hod_prev'] is None


def test_bar_metrics_no_vol():
    """无成交 bar -> _bar_metrics 返回 None"""
    _reset()
    tra._cur['T'] = {'minute': S(17, 55, 0) // 60, 'vol': 0, 'cnt': 0,
                     'o': 0, 'h': 0, 'l': 0, 'c': 0, 'notional': 0,
                     'big_vol': 0, 'mt_last': None, 'hod_prev': 0, 'nh_vol': 0}
    b = tra._bar_metrics(tra._cur.get('T'))
    assert b is None


# ── snapshot 正确性 ──

def test_snapshot_outside_window():
    """非尾盘窗口返回 None"""
    _reset()
    _feed('T', [(S(10, 55, 0), 100.0, 10, 1)])
    h = tra.snapshot('T', BASE_TS + S(10, 55, 0))
    assert h is None


def test_snapshot_closed_no_burst():
    """CLOSED 状态 burst 为 None"""
    _reset()
    _feed_baseline('T', vol_per_min=5000)
    _feed('T', [(S(17, 55, 0), 100.0, 10, 1),
                (S(17, 55, 30), 105.0, 20, 1)])
    b = tra._cur.get('T')
    assert b is not None
    h = tra.snapshot('T', BASE_TS + S(17, 55, 30), bar_raw=dict(b), status='CLOSED')
    assert h is not None
    assert h['status'] == 'CLOSED'
    assert h['burst'] is None  # CLOSED 行无短窗


def test_snapshot_insufficient_baseline():
    """基线不足时 vol_mult/vol_rate_mult 为 None"""
    _reset()
    _feed('T', [(S(17, 55, 0), 100.0, 10, 1)])  # 只有 1 根, 不足 5 根
    h = tra.snapshot('T', BASE_TS + S(17, 55, 0))
    assert h is not None
    assert h['bar'].get('vol_mult') is None
    assert h['bar'].get('vol_rate_mult') is None


# ── score 正确性 ──

def test_score_zero_input():
    """所有指标为 0 时 score 接近 0"""
    bar = {'bar_ret': 0.0, 'vol_rate_mult': 0.0, 'body_ratio': 0.0, 'is_new_high': False}
    burst = {'delta_ratio': 0.0}
    s = tra.score(bar, burst)
    assert s < 1.0  # 40% * 0 + 25% * 0 + 15% * 0 + 10% * 0 + 10% * 0 = 0


def test_score_max():
    """所有指标达满分时 score 接近 100"""
    bar = {'bar_ret': 0.10,  # 2 * 0.05
           'vol_rate_mult': 4.0,  # 2 * 2.0
           'body_ratio': 1.0,  # 满分
           'is_new_high': True}
    burst = {'delta_ratio': 1.0}  # 满分
    s = tra.score(bar, burst)
    assert s >= 99.0  # 0.40 + 0.25 + 0.15 + 0.10 + 0.10 = 1.0 -> 100


# ── _row_tuple 形状 ──

def test_row_tuple_shape():
    """_row_tuple 返回的元组列数必须与表列数(35)一致。"""
    _reset()
    _feed_baseline('T', vol_per_min=5000)
    _feed('T', [(S(17, 55, 0), 100.0, 10, 1),
                (S(17, 55, 30), 108.0, 20, 1)])
    h = tra.snapshot('T', BASE_TS + S(17, 55, 30))
    assert h is not None
    row = tra._row_tuple(h)
    assert len(row) == 35, f"列数 {len(row)} != 35"
    # spot-check: 关键字段类型
    assert isinstance(row[0], str)  # symbol
    assert isinstance(row[3], str)  # bar_status
    assert row[3] == 'OPEN'
    assert row[4] is None or isinstance(row[4], float)  # bar_open
    assert isinstance(row[8], int)  # bar_vol
    assert isinstance(row[9], int)  # bar_cnt
    assert row[34] is None or isinstance(row[34], (int, float))  # score