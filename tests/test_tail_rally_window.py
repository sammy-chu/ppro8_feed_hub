"""Step 1 测试: 尾盘时段门 (tail_rally_alert_tr.py 骨架)。
按既有范式: importlib 加载 + 伪造 argv。"""
import importlib.util, sys, pathlib

sys.argv = ['tail_rally_alert_tr.py', '--file', 'TR.txt']
spec = importlib.util.spec_from_file_location(
    'tra', pathlib.Path(__file__).resolve().parents[1] / 'tail_rally_alert_tr.py')
tra = importlib.util.module_from_spec(spec)
spec.loader.exec_module(tra)


def test_parse_mt_secs():
    assert tra.parse_mt_secs('17:56:25.586') == 17 * 3600 + 56 * 60 + 25.586
    assert tra.parse_mt_secs('00:00:00') == 0.0
    assert tra.parse_mt_secs('') == -1.0
    assert tra.parse_mt_secs('bad') == -1.0
    assert tra.parse_mt_secs('17:56') == -1.0        # 段数不足


def test_tail_window_boundaries():
    S = lambda h, m, s=0: h * 3600 + m * 60 + s
    assert not tra.in_tail_window(S(17, 29, 59), 0)   # 差 1 秒
    assert tra.in_tail_window(S(17, 30, 0), 0)        # 下边界闭
    assert tra.in_tail_window(S(17, 56, 25), 0)       # ODINE 样本
    assert tra.in_tail_window(S(17, 58, 0), 0)        # PASEU 样本
    assert tra.in_tail_window(S(18, 0, 0), 0)         # 收盘瞬间
    assert tra.in_tail_window(S(18, 5, 0), 0)         # grace 内
    assert not tra.in_tail_window(S(18, 5, 1), 0)     # grace 外
    assert not tra.in_tail_window(S(10, 0, 0), 0)     # 早盘


def test_mt_missing_falls_back_and_counts():
    before = tra._mt_fallback[0]
    tra.in_tail_window(-1.0, 1787727253.0)
    assert tra._mt_fallback[0] == before + 1
