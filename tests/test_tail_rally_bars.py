"""Step 2 测试: 逐笔缓冲 + 分钟聚合 (tail_rally_alert_tr.py)。
按既有范式: importlib 加载 + 伪造 argv。"""
import importlib.util, sys, pathlib

sys.argv = ['tail_rally_alert_tr.py', '--file', 'TR.txt']
spec = importlib.util.spec_from_file_location(
    'tra', pathlib.Path(__file__).resolve().parents[1] / 'tail_rally_alert_tr.py')
tra = importlib.util.module_from_spec(spec)
spec.loader.exec_module(tra)

S = lambda h, m, s: h * 3600 + m * 60 + s


def _reset():
    tra._cur.clear(); tra._minbars.clear(); tra._hod.clear()
    tra._day.clear(); tra._stats['late'] = 0
    tra._just_closed.clear()


def _feed(sym, seq):
    """seq: [(mt_secs, price, size, dir), ...]  ts 用 mt 直接当 epoch 偏移。"""
    for mt, p, v, d in seq:
        tra.on_tick(sym, 1787727000.0 + mt, mt, p, v, d)


def test_minute_bucketing():
    _reset()
    _feed('T', [(S(17, 55, 10), 100.0, 10, 1),
                (S(17, 55, 50), 102.0, 20, 1),
                (S(17, 56, 5),  101.0, 30, -1)])
    assert len(tra._minbars['T']) == 1          # 17:55 已收线
    closed = tra._minbars['T'][0]
    assert closed['o'] == 100.0 and closed['h'] == 102.0 and closed['vol'] == 30
    assert tra._hod['T'] == 102.0
    cur = tra.compute_bar_so_far('T', 0)
    assert cur['open'] == 101.0 and cur['vol'] == 30 and cur['elapsed'] == 5.0


def test_vwap_and_shadow():
    _reset()
    _feed('T', [(S(17, 56, 0), 100.0, 10, 1),
                (S(17, 56, 10), 110.0, 10, 1)])
    cur = tra.compute_bar_so_far('T', 0)
    assert cur['vwap'] == 105.0
    assert cur['lower_shadow'] == 0.0
    assert abs(cur['bar_ret'] - 0.1) < 1e-9
    assert abs(cur['body_ratio'] - 1.0) < 1e-9


def test_late_tick_dropped():
    _reset()
    _feed('T', [(S(17, 56, 5), 101.0, 30, -1)])
    before = tra.compute_bar_so_far('T', 0)['vol']
    tra.on_tick('T', 1787727000.0 + S(17, 55, 0), S(17, 55, 0), 100.0, 10, 1)
    assert tra._stats['late'] == 1
    assert tra.compute_bar_so_far('T', 0)['vol'] == before


def test_hod_survives_deque_eviction():
    """喂 30 根分钟, 最高价出现在第 1 根; _hod 独立维护, 不随 deque 淘汰丢失。"""
    _reset()
    for i in range(30):
        price = 200.0 if i == 0 else 100.0 + i
        tra.on_tick('T', 1787727000.0 + S(17, 0, 0) + i * 60,
                    S(17, 0, 0) + i * 60, price, 10, 1)
    assert tra._hod['T'] == 200.0              # 第 1 根已被挤出 deque, 但 HOD 仍在
    assert len(tra._minbars['T']) == 25        # deque maxlen = baseline_mins + 5


def test_baseline_insufficient():
    _reset()
    for i in range(4):                          # 只有 3 根已收线, < min_baseline_mins
        tra.on_tick('T', 1787727000.0 + S(17, 0, 0) + i * 60,
                    S(17, 0, 0) + i * 60, 100.0 + i, 10, 1)
    assert tra.compute_baseline('T') is None


def test_day_rollover_resets():
    _reset()
    tra.on_tick('T', 1787727000.0 + S(17, 55, 0), S(17, 55, 0), 100.0, 10, 1)
    assert len(tra._minbars['T']) == 0 and len(tra._cur) == 1
    # 第二天 (ts + 86400) -> 触发跨日重置
    tra.on_tick('T', 1787727000.0 + S(17, 56, 0) + 86400.0,
                S(17, 56, 0), 101.0, 20, 1)
    assert len(tra._minbars['T']) == 0          # 已清空
    assert 'T' not in tra._hod


# ── Step 3: 新高标注 ──

def test_new_high_detected():
    """hod_prev=100 时, 当根突破 100 应标注 is_new_high, nh_vol>0"""
    _reset()
    tra._hod['T'] = 100.0
    # 当根: 102→103→104, 全部 > hod_prev=100
    tra.on_tick('T', 1787727000.0 + S(17, 55, 0), S(17, 55, 0), 102.0, 10, 1)
    tra.on_tick('T', 1787727000.0 + S(17, 55, 5), S(17, 55, 5), 103.0, 20, 1)
    tra.on_tick('T', 1787727000.0 + S(17, 55, 10), S(17, 55, 10), 104.0, 30, 1)
    cur = tra.compute_bar_so_far('T', 0)
    assert cur['is_new_high'] == True
    assert cur['hod_prev'] == 100.0
    assert cur['nh_vol'] == 60  # 10+20+30
    assert abs(cur['nh_vol_ratio'] - 1.0) < 1e-9


def test_first_bar_no_new_high():
    """当日第一根, hod_prev=0, 三项全为 None"""
    _reset()
    tra.on_tick('T', 1787727000.0 + S(17, 55, 0), S(17, 55, 0), 200.0, 10, 1)
    cur = tra.compute_bar_so_far('T', 0)
    assert cur['is_new_high'] is None
    assert cur['hod_prev'] is None
    assert cur['nh_vol_ratio'] == 0.0  # 分母>0 但分子=0


def test_thin_new_high_ozgyo():
    """薄成交假突破: hod_prev=100, 价格微超但量极小, nh_vol_ratio 很低"""
    _reset()
    tra._hod['T'] = 100.0
    # 大部分成交在 hod_prev 以下, 只有最后一笔微超
    tra.on_tick('T', 1787727000.0 + S(17, 55, 0), S(17, 55, 0), 98.0, 1000, 1)
    tra.on_tick('T', 1787727000.0 + S(17, 55, 5), S(17, 55, 5), 99.0, 2000, 1)
    tra.on_tick('T', 1787727000.0 + S(17, 55, 10), S(17, 55, 10), 100.5, 5, 1)  # 微超
    cur = tra.compute_bar_so_far('T', 0)
    assert cur['is_new_high'] == True       # 确实突破了
    assert cur['nh_vol'] == 5               # 只有最后一笔算新高量
    assert cur['nh_vol_ratio'] < 0.01       # 比例极低 < 1%
