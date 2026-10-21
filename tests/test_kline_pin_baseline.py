"""Step 2 测试: 基准不足时向窗口外扩容 (kline_pin_alert_tr._detect_one 的 full_bars 参数)。
按既有范式: importlib 加载 + 伪造 argv。
复现 DUNYH 2026-09-01 21:00~21:11 场景: 前序安静/零振幅bar + 21:05 大脉冲射击之星。"""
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


def mk_bar(bs, o, h, l, c, synthetic=False):
    bt = datetime.fromtimestamp(bs, TZ)
    return {
        'symbol': 'X.TR', 'bar_time': bt, 'trade_date': bt.date(),
        'open': o, 'high': h, 'low': l, 'close': c,
        'volume': 1000, 'trades': 10, 'synthetic': synthetic, '_bs': bs,
    }


Q = lambda i, o, h, l, c: mk_bar(T0 + 60 * i, o, h, l, c)

# 21:01~21:04 安静bar (含两根零振幅), 21:05 大脉冲
quiet_win = [
    Q(1, 132.7, 132.7, 132.2, 132.4),   # rng 0.5
    Q(2, 132.4, 132.4, 132.4, 132.4),   # rng 0
    Q(3, 132.4, 132.4, 132.4, 132.4),   # rng 0
    Q(4, 132.4, 132.4, 132.2, 132.2),   # rng 0.2
]
PULSE = Q(5, 132.1, 139.3, 132.0, 135.3)     # 21:05 rng 7.3 射击之星
BAR_2100 = Q(0, 132.7, 132.7, 132.5, 132.7)  # 21:00 rng 0.2 (被360s窗口挤出)


def test_baseline_expansion_none_without_full():
    # 窗口内仅 2 根非零振幅bar(0.5, 0.2) < min_baseline=3 -> 不命中
    assert kpa._detect_one('X.TR', quiet_win + [PULSE]) is None


def test_baseline_expansion_hit_with_full():
    # 提供 full_bars(含被窗口挤出的 21:00) -> 基准补齐, 命中 shooting_star
    h = kpa._detect_one('X.TR', quiet_win + [PULSE], quiet_win + [BAR_2100, PULSE])
    assert h is not None
    assert h['pin_type'] == 'shooting_star'
    assert h['range_mult'] == 36.5  # 7.3 / 0.2


def test_baseline_expansion_skips_dup_and_synthetic():
    # full_bars 含重复bar + 大振幅 synthetic bar -> 不重复计数、不污染基准
    syn = mk_bar(T0 + 30, 100.0, 200.0, 90.0, 150.0, synthetic=True)  # rng 110
    full = quiet_win + [BAR_2100, PULSE, syn, quiet_win[0]]            # 重复 21:01
    h = kpa._detect_one('X.TR', quiet_win + [PULSE], full)
    assert h is not None
    assert h['pin_type'] == 'shooting_star'
    assert h['range_mult'] == 36.5  # 基准=0.2, 未被 synthetic/重复污染


def test_long_baseline_dilutes_pulse():
    # 复现 21:09: 短窗口(360s)基准被脉冲bar抬高 -> skip; 长历史(lookback=1200) -> hit
    bars_21xx = quiet_win + [PULSE] + [
        Q(6, 135.6, 137.1, 133.0, 135.1),  # 21:06 rng 4.1
        Q(7, 135.7, 135.7, 133.0, 133.0),  # 21:07 rng 2.7
        Q(8, 133.8, 134.0, 133.7, 134.0),  # 21:08 rng 0.3
        Q(9, 133.9, 137.0, 133.3, 134.9),  # 21:09 rng 3.7 射击之星
    ]
    short_win = bars_21xx[-6:]  # 仅 21:04~21:09
    assert kpa._detect_one('X.TR', short_win) is None  # rm<2, 被脉冲污染

    long = [BAR_2100] + bars_21xx
    h = kpa._detect_one('X.TR', long)
    assert h is not None
    assert h['pin_type'] == 'shooting_star'
    assert h['range_mult'] > 2.0


def test_scan_once_passes_full_bars(monkeypatch):
    # 接线: scan_once 把 get_closed_bars 结果传给 _detect_one
    bars = quiet_win + [PULSE]
    full = quiet_win + [BAR_2100, PULSE]

    class FakeFeed:
        def poll(self):
            pass

        def recent_bars(self, sym, within_secs):
            return bars

        def get_closed_bars(self, sym):
            return full

    kpa._feed = FakeFeed()
    captured = []
    monkeypatch.setattr(kpa, '_insert', lambda hits: captured.extend(hits))
    kpa.scan_once(['X.TR'])
    assert len(captured) == 1
    assert captured[0]['pin_type'] == 'shooting_star'


def _bt(i):
    return mk_bar(T0 + 60 * i, 0, 0, 0, 0)['bar_time']


def test_delayed_recheck_catches_poisoned_baseline(monkeypatch):
    # 21:09 型: 短窗口基准被脉冲bar(21:05/21:06)污染 -> 首次检测(21:09/21:10)均 None;
    # 延迟复核用全量历史(含其后新bar)的成熟基准 -> 捕获 21:09
    quiet_early = [Q(i, 132.5, 132.6, 132.4, 132.5) for i in (-4, -3, -2, -1)]
    win = [Q(4, 132.4, 132.4, 132.2, 132.2)] + [PULSE] + [
        Q(6, 135.6, 137.1, 133.0, 135.1),
        Q(7, 135.7, 135.7, 133.0, 133.0),
        Q(8, 133.8, 134.0, 133.7, 134.0),
        Q(9, 133.9, 137.0, 133.3, 134.9),
        Q(10, 134.6, 138.0, 134.4, 135.3),
    ]
    full = quiet_early + win

    class FakeFeed:
        def poll(self):
            pass

        def recent_bars(self, sym, within_secs):
            return win

        def get_closed_bars(self, sym):
            return full

    kpa._feed = FakeFeed()
    captured = []
    monkeypatch.setattr(kpa, '_insert', lambda hits: captured.extend(hits))
    kpa.scan_once(['X.TR'])

    times = [h['bar_time'] for h in captured]
    assert _bt(9) in times      # 21:09 被延迟复核捕获 (射击之星)
    assert _bt(10) not in times  # 21:10 短窗首检仍被脉冲污染, 未误报
    assert len(captured) == 1
