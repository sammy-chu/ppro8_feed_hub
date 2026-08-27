"""Step 3 测试: 检测核心 evaluate + 评分 + 子类型。
按既有范式: importlib 加载 + 伪造 argv。
两个"黄金样本"合成用例 + 8 个负例, 每个硬门槛至少一个负例覆盖。"""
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
    tra._day.clear(); tra._ticks.clear(); tra._last_alert.clear()
    tra._prev_price.clear(); tra._stats['late'] = 0


def _feed(sym, seq):
    """seq: [(mt_secs, price, size, dir), ...]"""
    for mt, p, v, d in seq:
        tra.on_tick(sym, BASE_TS + mt, mt, p, v, d)


def _feed_baseline(sym, vol_per_min, price=1000.0, n=21):
    """n 根已收线分钟基线, 均量 vol_per_min, 收盘价 price(决定 hod_prev)。"""
    base_mt = S(17, 0, 0)
    for i in range(n):
        tra.on_tick(sym, BASE_TS + base_mt + i * 60, base_mt + i * 60,
                    price, vol_per_min, 1)


# ── ODINE 型黄金样本: 薄盘真空扫单, 20s 内 +4.3%, 无下影 ──
GOLDEN_THIN = [(S(17, 56, 1), 1820.0, 500, 1),
               (S(17, 56, 3), 1825.0, 400, 1),
               (S(17, 56, 5), 1832.0, 500, 1),
               (S(17, 56, 8), 1840.0, 600, 1),
               (S(17, 56, 10), 1850.0, 500, 1),
               (S(17, 56, 13), 1860.0, 450, 1),
               (S(17, 56, 16), 1870.0, 550, 1),
               (S(17, 56, 20), 1882.0, 500, 1),
               (S(17, 56, 24), 1890.0, 600, 1),
               (S(17, 56, 27), 1899.0, 900, 1)]


def test_golden_thin_sweep():
    """ODINE 型: 薄盘, 20s 内 +4.3%, 无下影, 量速率高。"""
    _reset()
    _feed_baseline('T', vol_per_min=5500)      # hod_prev=1000
    _feed('T', GOLDEN_THIN)
    h = tra.evaluate('T', BASE_TS + S(17, 56, 27))
    assert h, "黄金样本不应被门槛拒绝"
    assert h['subtype'] == 'THIN_SWEEP'
    assert h['secs_to_close'] >= 20            # 17:56:27 -> 17:57:00 余 33s
    assert h['bar']['bar_ret'] > 0.04
    assert h['bar']['lower_shadow'] == 0.0


# ── PASEU 型黄金样本: 厚盘阶梯推升, 12s 内 +2.3%, 含大单 ──
GOLDEN_THICK = [(S(17, 58, 0), 234.5, 500, 1),
                (S(17, 58, 1), 236.5, 400, 1),
                (S(17, 58, 2), 236.8, 450, 1),
                (S(17, 58, 3), 236.9, 9326, 1),
                (S(17, 58, 5), 237.4, 500, 1),
                (S(17, 58, 7), 237.9, 4500, 1),
                (S(17, 58, 9), 238.4, 600, 1),
                (S(17, 58, 10), 238.8, 500, 1),
                (S(17, 58, 11), 239.3, 500, 1),
                (S(17, 58, 12), 239.8, 1000, 1)]


def test_golden_thick_step():
    """PASEU 型: 厚盘, 12s 内 +2.3%, 含 9326/4500 大单。
    前 1 秒完成快速拉升, 使 10s 窗口内涨幅 < sweep_ret,
    subtype 只由 big_lot_ratio 裁决 -> THICK_STEP。"""
    _reset()
    _feed_baseline('T', vol_per_min=5000, price=234.0)
    _feed('T', GOLDEN_THICK)
    h = tra.evaluate('T', BASE_TS + S(17, 58, 12))
    assert h, "黄金样本不应被门槛拒绝"
    assert h['subtype'] == 'THICK_STEP'
    assert h['secs_to_close'] >= 40            # 17:58:12 -> 17:59:00 余 48s
    assert h['bar']['big_lot_ratio'] >= 0.30


# ── 负例: 每个硬门槛至少一个 ──

def test_reject_outside_tail_window():
    """同样的强势数据放在 10:56 -> 尾盘窗口外拒绝。"""
    _reset()
    _feed_baseline('T', vol_per_min=5500)
    seq = [(S(10, 56, 1) + d[0] - S(17, 56, 1), d[1], d[2], d[3]) for d in GOLDEN_THIN]
    _feed('T', seq)
    h = tra.evaluate('T', BASE_TS + S(10, 56, 27))
    assert h is None


def test_reject_long_lower_shadow():
    """先砸 -2% 再拉回 -> lower_shadow > 0.6% 拒绝。"""
    _reset()
    _feed_baseline('T', vol_per_min=5500, price=100.0)
    _feed('T', [(S(17, 56, 1), 100.0, 500, -1),
                (S(17, 56, 3), 98.0, 1000, -1),
                (S(17, 56, 5), 98.5, 500, 1),
                (S(17, 56, 8), 99.5, 600, 1),
                (S(17, 56, 10), 100.5, 500, 1),
                (S(17, 56, 13), 101.0, 450, 1),
                (S(17, 56, 16), 101.5, 550, 1),
                (S(17, 56, 20), 102.0, 500, 1),
                (S(17, 56, 24), 102.2, 600, 1),
                (S(17, 56, 27), 102.5, 900, 1)])
    h = tra.evaluate('T', BASE_TS + S(17, 56, 27))
    assert h is None


def test_reject_insufficient_volume():
    """量速率仅 ~0.8x -> vol_rate_mult 门槛拒绝。"""
    _reset()
    _feed_baseline('T', vol_per_min=5500)
    seq = [(mt, p, 200, d) for mt, p, _v, d in GOLDEN_THIN]   # 每笔仅 200 手
    _feed('T', seq)
    h = tra.evaluate('T', BASE_TS + S(17, 56, 27))
    assert h is None


def test_reject_negative_delta():
    """价格上攻但全是主动卖 -> delta_ratio 为负拒绝。"""
    _reset()
    _feed_baseline('T', vol_per_min=5500)
    seq = [(mt, p, v, -1) for mt, p, v, _d in GOLDEN_THIN]
    _feed('T', seq)
    h = tra.evaluate('T', BASE_TS + S(17, 56, 27))
    assert h is None


def test_reject_below_vwap():
    """冲高(110)后大量成交, 回落到 101 -> 现价低于当根 VWAP 拒绝。"""
    _reset()
    _feed_baseline('T', vol_per_min=5500, price=100.0)
    _feed('T', [(S(17, 56, 1), 100.0, 500, 1),
                (S(17, 56, 2), 100.2, 500, 1),
                (S(17, 56, 3), 100.4, 500, 1),
                (S(17, 56, 4), 100.6, 500, 1),
                (S(17, 56, 5), 100.8, 500, 1),
                (S(17, 56, 10), 110.0, 8000, 1),
                (S(17, 56, 20), 109.0, 500, 1),
                (S(17, 56, 24), 102.0, 500, 1),
                (S(17, 56, 26), 101.5, 500, 1),
                (S(17, 56, 27), 101.0, 500, 1)])
    h = tra.evaluate('T', BASE_TS + S(17, 56, 27))
    assert h is None                            # vwap ≈ 107 > last 101


def test_reject_few_trades():
    """3 笔大单 -> min_bar_trades 拒绝。"""
    _reset()
    _feed_baseline('T', vol_per_min=5500)
    _feed('T', [(S(17, 56, 1), 1820.0, 2000, 1),
                (S(17, 56, 10), 1890.0, 2000, 1),
                (S(17, 56, 27), 1899.0, 2000, 1)])
    h = tra.evaluate('T', BASE_TS + S(17, 56, 27))
    assert h is None


def test_reject_no_breakout():
    """基线 HOD 远高于现价(2000 vs 1899) -> require_breakout 拒绝。"""
    _reset()
    _feed_baseline('T', vol_per_min=5500, price=2000.0)
    _feed('T', GOLDEN_THIN)
    h = tra.evaluate('T', BASE_TS + S(17, 56, 27))
    assert h is None


def test_cooldown():
    """同一时刻连续两次 evaluate+passes_cooldown, 第二次被冷却拦住。"""
    _reset()
    _feed_baseline('T', vol_per_min=5500)
    _feed('T', GOLDEN_THIN)
    ts = BASE_TS + S(17, 56, 27)
    assert tra.evaluate('T', ts) is not None
    assert tra.passes_cooldown('T', ts) is True     # 第一次通过
    assert tra.passes_cooldown('T', ts) is False    # 同刻第二次被拦
