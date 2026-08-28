"""Step 7 测试: 离线 CSV 回测 runner (tail_rally_backtest.py)。
按既有范式: importlib 加载 + 伪造 argv。用 08-27 数据验证 snapshot 非空。"""
import importlib.util, sys, pathlib

sys.argv = ['tail_rally_backtest.py', '--tos', 'x.csv', '--symbol', 'x']
spec = importlib.util.spec_from_file_location(
    'btr', pathlib.Path(__file__).resolve().parents[1] / 'tail_rally_backtest.py')
btr = importlib.util.module_from_spec(spec)
spec.loader.exec_module(btr)

ROOT = pathlib.Path(__file__).resolve().parents[1]


def _run(tos, l1, sym, **kw):
    return btr.run(str(ROOT / tos), str(ROOT / l1) if l1 else None, sym, **kw)


def test_paseu_0827_produces_snapshots():
    """PASEU 08-27 在尾盘窗口应有快照(非空)。"""
    snaps, *_ = _run('data/PASEU.TR_2026-08-27_tos.csv',
                     'data/PASEU.TR_2026-08-27_l1.csv', 'PASEU.TR')
    assert len(snaps) > 0, "08-27 尾盘应有快照"
    # 至少有一行在尾盘窗口
    in_window = [h for h in snaps if h['bar']['minute'] * 60 >= btr.tra.TAIL_FROM]
    assert in_window, "尾盘窗口内应有快照"


def test_ozgyo_0827_snapshot_has_baseline():
    """OZGYO 08-27 尾盘快照应有基线指标(vol_mult/vol_rate_mult 非 None)。"""
    snaps, *_ = _run('data/OZGYO.TR_2026-08-27_tos.csv',
                     'data/OZGYO.TR_2026-08-27_l1.csv', 'OZGYO.TR')
    tail = [h for h in snaps if h['bar']['minute'] * 60 >= btr.tra.TAIL_FROM]
    for h in tail[:5]:
        assert h['bar'].get('vol_mult') is not None
        assert h['bar'].get('vol_rate_mult') is not None, f"OZGYO tail bar vol_rate_mult is None at minute {h['bar']['minute']}"


def test_snapshot_not_empty():
    """至少有一只股票的尾盘快照非空。"""
    n1, *_ = _run('data/PASEU.TR_2026-08-27_tos.csv',
                  'data/PASEU.TR_2026-08-27_l1.csv', 'PASEU.TR')
    assert len(n1) > 0