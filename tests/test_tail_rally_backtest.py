"""告警器离线回测 (tail_rally_backtest.py)。
08-25/08-26 黄金样本 CSV 已被 08-27 导出覆盖(见 docs/尾盘K线全量落库改造.md Step 7.3),
相关用例保留形状但 skip; 回归锁改用 08-27 现存数据。
基线: 08-27 全天 16 只总命中 16 次(Step 5 实测)。
数据事实: MRGYO.TR_2026-08-27_tos.csv 为 0 字节空文件(当天无 TOS 成交导出),
允许其 n_rows=0; 其余 15 只均有逐笔。
性能: module 级一次性回放 16 只, 各测试共享缓存(避免重复回放)。"""
import importlib.util, sys, pathlib, pytest

sys.argv = ['tail_rally_backtest.py', '--tos', 'x.csv', '--symbol', 'x']
spec = importlib.util.spec_from_file_location(
    'btr', pathlib.Path(__file__).resolve().parents[1] / 'tail_rally_backtest.py')
btr = importlib.util.module_from_spec(spec)
spec.loader.exec_module(btr)

ROOT = pathlib.Path(__file__).resolve().parents[1]


def _has(*names):
    return all((ROOT / n).exists() for n in names)


_ODINE = ('data/ODINE.TR_2026-08-25_tos.csv', 'data/ODINE.TR_2026-08-25_l1.csv')
_PASEU26 = ('data/PASEU.TR_2026-08-26_tos.csv', 'data/PASEU.TR_2026-08-26_l1.csv')
_MISSING = "黄金样本 CSV 已被 08-27 导出覆盖"

# ── 08-27 现存数据(16 只有 tos; ETYAT 只有 l1/book/bars, 无 tos) ──
_SYMS_0827 = ['PASEU', 'OZGYO', 'LIDER', 'MRGYO', 'EFOR', 'SELEC', 'SNICA', 'TRHOL',
              'PSDTC', 'BIGEN', 'BIGTK', 'SVGYO', 'DUNYH', 'CATES', 'RUBNS', 'MAKTK']


def _run_0827(stem):
    hits = btr.run(str(ROOT / f'data/{stem}.TR_2026-08-27_tos.csv'),
                   str(ROOT / f'data/{stem}.TR_2026-08-27_l1.csv'), f'{stem}.TR')
    n_rows, n_asof, n_unknown = btr._last_report
    return hits, n_rows, n_asof, n_unknown


# module 级缓存: 一次性回放 16 只, 全部测试共享
_RESULTS = {s: _run_0827(s) for s in _SYMS_0827}


@pytest.mark.skipif(not _has(*_ODINE), reason=_MISSING)
def test_odine_fires_before_close():
    """ODINE 08-25: 17:56 根 HIT, THIN_SWEEP, 提前量 >=20s。"""
    hits = btr.run(str(ROOT / _ODINE[0]), str(ROOT / _ODINE[1]), 'ODINE.TR')
    in17_56 = [h for h in hits if h['bar']['minute'] == 17 * 60 + 56]
    assert in17_56, "17:56 根应有命中"
    first = in17_56[0]
    assert first['secs_to_close'] >= 20
    assert first['subtype'] == 'THIN_SWEEP'


@pytest.mark.skipif(not _has(*_PASEU26), reason=_MISSING)
def test_paseu_0826_fires_before_close():
    """PASEU 08-26: 17:58 根 HIT, THICK_STEP, 提前量 >=20s。"""
    hits = btr.run(str(ROOT / _PASEU26[0]), str(ROOT / _PASEU26[1]), 'PASEU.TR')
    in17_58 = [h for h in hits if h['bar']['minute'] == 17 * 60 + 58]
    assert in17_58, "17:58 根应有命中"
    first = in17_58[0]
    assert first['secs_to_close'] >= 20
    assert first['subtype'] == 'THICK_STEP'


def test_all_0827_files_loadable():
    """16 只都能跑完不抛异常; 非空文件必须读到逐笔 (n_rows > 0)。
    MRGYO 的 tos 为 0 字节空文件, 允许 n_rows=0 (数据事实)。"""
    for stem in _SYMS_0827:
        hits, n_rows, n_asof, n_unknown = _RESULTS[stem]
        if stem == 'MRGYO':
            assert n_rows == 0, f"{stem} 应为空文件"
        else:
            assert n_rows > 0, f"{stem} 没读到任何逐笔"


def test_lead_time_when_hit():
    """告警器唯一不可让的 KPI: 命中就必须有提前量, 且必须在尾盘窗口内。"""
    for stem in _SYMS_0827:
        hits, *_ = _RESULTS[stem]
        for h in hits:
            assert h['secs_to_close'] >= 0, f"{stem} 命中在收线之后"
            assert h['bar']['minute'] * 60 >= btr.tra.TAIL_FROM, \
                f"{stem} 命中在尾盘窗口外"


def test_false_positive_budget():
    """全天总命中数回归锁: 超了说明阈值被放松。基线 = 08-27 实测 16 次。"""
    total = sum(len(_RESULTS[s][0]) for s in _SYMS_0827)
    assert total <= 16, f"命中数 {total} 超基线 16"
