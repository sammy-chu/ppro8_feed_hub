"""Step 4 测试: 离线 CSV 回测 runner (tail_rally_backtest.py)。
按既有范式: importlib 加载 + 伪造 argv。断言基于当前默认阈值实测结果:
  ODINE 08-25: 17:56 根 HIT 17:56:28 THIN_SWEEP 提前 31.8s
  PASEU 08-26: 17:58 根 HIT 17:58:16 THICK_STEP 提前 43.5s
  PASEU 08-25: 无 l1 走 tick rule, 该样本尾盘拉升未创新高,
               需关 breakout(Step 5 标定范畴) -> 17:58 根 HIT 17:58:51
"""
import importlib.util, sys, pathlib

sys.argv = ['tail_rally_backtest.py', '--tos', 'x.csv', '--symbol', 'x']
spec = importlib.util.spec_from_file_location(
    'btr', pathlib.Path(__file__).resolve().parents[1] / 'tail_rally_backtest.py')
btr = importlib.util.module_from_spec(spec)
spec.loader.exec_module(btr)

ROOT = pathlib.Path(__file__).resolve().parents[1]


def _min(h, m):
    return h * 60 + m


def _hits_for(tos, l1, sym, **kw):
    return btr.run(str(ROOT / tos), str(ROOT / l1) if l1 else None, sym, **kw)


def test_odine_fires_before_close():
    hits = _hits_for('data/ODINE.TR_2026-08-25_tos.csv',
                     'data/ODINE.TR_2026-08-25_l1.csv', 'ODINE.TR')
    in17_56 = [h for h in hits if h['bar']['minute'] == _min(17, 56)]
    assert in17_56, "17:56 根应有命中"
    first = in17_56[0]
    assert first['secs_to_close'] >= 20
    assert first['subtype'] == 'THIN_SWEEP'


def test_paseu_0826_fires_before_close():
    hits = _hits_for('data/PASEU.TR_2026-08-26_tos.csv',
                     'data/PASEU.TR_2026-08-26_l1.csv', 'PASEU.TR')
    in17_58 = [h for h in hits if h['bar']['minute'] == _min(17, 58)]
    assert in17_58, "17:58 根应有命中"
    first = in17_58[0]
    assert first['secs_to_close'] >= 20
    assert first['subtype'] == 'THICK_STEP'


def test_paseu_0825_fires_before_close():
    """无 l1 -> tick rule 兜底。该样本尾盘拉升未创新高, 需关 breakout。"""
    hits = _hits_for('PASEU.TR_2026-08-25_tos.csv', None, 'PASEU.TR',
                     require_breakout=False)
    in17_58 = [h for h in hits if h['bar']['minute'] == _min(17, 58)]
    assert in17_58, "17:58 根应有命中"
    assert in17_58[0]['subtype'] == 'THICK_STEP'


def test_false_positive_budget():
    """默认阈值下全天命中数不超过预算, 防止阈值过松。"""
    n1 = len(_hits_for('data/ODINE.TR_2026-08-25_tos.csv',
                       'data/ODINE.TR_2026-08-25_l1.csv', 'ODINE.TR'))
    n2 = len(_hits_for('data/PASEU.TR_2026-08-26_tos.csv',
                       'data/PASEU.TR_2026-08-26_l1.csv', 'PASEU.TR'))
    assert n1 + n2 <= 5
