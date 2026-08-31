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


# ── Step 6: 落库 + Redis 存活态 ──

class _FakeCur:
    def __init__(self):
        self.values = None
    def __enter__(self): return self
    def __exit__(self, *a): pass


class _FakeConn:
    def __init__(self):
        self.cur = _FakeCur()
    def cursor(self): return self.cur
    def commit(self): pass
    def rollback(self): pass


def _golden_hit(ts=None):
    _reset()
    _feed_baseline('T', vol_per_min=5500)
    _feed('T', GOLDEN_THIN)
    return tra.evaluate('T', ts or (BASE_TS + S(17, 56, 27)))


def test_insert_values_shape(monkeypatch):
    """execute_values 收到的元组列数必须与 INSERT 列数(33)一致。"""
    h = _golden_hit()
    assert h, "黄金样本应先命中"
    conn = _FakeConn()
    monkeypatch.setattr(tra, 'get_db_conn', lambda: conn)
    calls = []
    monkeypatch.setattr(tra.psycopg2.extras, 'execute_values',
                        lambda cur, sql, values, page_size=100: calls.append(values))
    tra._insert([h])
    assert len(calls) == 1 and len(calls[0]) == 1
    assert len(calls[0][0]) == 33, f"列数 {len(calls[0][0])} != 33"
    # spot-check: bar_time 是 tz-aware datetime, subtype/score 类型正确
    row = calls[0][0]
    assert row[4] == 'THIN_SWEEP'
    assert row[31] in (True, False)         # breakout 布尔
    assert row[32] > 0                      # score


def test_emit_redis_fields(monkeypatch):
    """HSET 字段全为 str(含 None -> ''), 且调用了 EXPIRE。"""
    h = _golden_hit()
    assert h
    class _Pipe:
        def __init__(self):
            self.mapping = None; self.ttl = None
        def hset(self, key, mapping): self.mapping = mapping
        def expire(self, key, ttl): self.ttl = ttl
        def execute(self): pass
    class _R:
        def __init__(self):
            self.pipe = _Pipe()
        def pipeline(self, transaction=False): return self.pipe
    fake = _R()
    monkeypatch.setattr(tra, 'get_redis', lambda: fake)
    tra._emit_redis(h)
    assert fake.pipe.mapping, "应有 HSET mapping"
    assert all(isinstance(v, str) for v in fake.pipe.mapping.values()), "字段必须全 str"
    assert fake.pipe.ttl == tra.args.redis_ttl
    assert fake.pipe.mapping['subtype'] == 'THIN_SWEEP'


def test_same_bar_only_one_row(monkeypatch):
    """同一 bar_time 两次命中 -> 落库的 bar_time 相同(靠 DDL 主键保证唯一)。"""
    h1 = _golden_hit(BASE_TS + S(17, 56, 27))
    h2 = _golden_hit(BASE_TS + S(17, 56, 28))
    assert h1 and h2
    conn = _FakeConn()
    monkeypatch.setattr(tra, 'get_db_conn', lambda: conn)
    calls = []
    monkeypatch.setattr(tra.psycopg2.extras, 'execute_values',
                        lambda cur, sql, values, page_size=100: calls.append(values[0]))
    tra._insert([h1])
    tra._insert([h2])
    assert len(calls) == 2
    assert calls[0][2] == calls[1][2], "同一根两次命中的 bar_time 必须一致"


# ── Step 7: L1/L2 盘口增强 ──

def test_l1_thin_ask_triggers_sweep():
    """win_ret 不达标时, L1 薄卖一(ask_size<=100) 也能判定 THIN_SWEEP。"""
    _reset()
    _feed_baseline('T', vol_per_min=5500)
    seq = [(S(17, 56, 0), 1820.0, 500, 1),
           (S(17, 56, 1), 1890.0, 500, 1),
           (S(17, 56, 5), 1895.0, 500, 1),
           (S(17, 56, 8), 1900.0, 500, 1),
           (S(17, 56, 12), 1905.0, 500, 1),
           (S(17, 56, 16), 1908.0, 500, 1),
           (S(17, 56, 20), 1910.0, 500, 1),
           (S(17, 56, 24), 1912.0, 500, 1),
           (S(17, 56, 26), 1914.0, 500, 1),
           (S(17, 56, 27), 1915.0, 500, 1)]
    _feed('T', seq)
    l1d = {'bid': 1900.0, 'ask': 1995.0, 'bid_size': 300.0, 'ask_size': 27.0,
           'spread_pct': 0.05}              # 卖一仅 27 手, 价差 5%
    h = tra.evaluate('T', BASE_TS + S(17, 56, 27), l1=l1d)
    assert h, "硬门槛应通过"
    assert h['subtype'] == 'THIN_SWEEP'
    assert h['l1']['ask_size'] == 27.0


def test_l2_wall_recorded_not_gated():
    """L2 卖墙只记录不设门槛: 有墙值不影响命中, 且不改变命中集合。"""
    _reset()
    _feed_baseline('T', vol_per_min=5000, price=234.0)
    _feed('T', GOLDEN_THICK)
    # 无 L2
    h0 = tra.evaluate('T', BASE_TS + S(17, 58, 12))
    assert h0 and h0['subtype'] == 'THICK_STEP'
    assert h0['l2'] == {}
    # 带 L2 卖墙
    h1 = tra.evaluate('T', BASE_TS + S(17, 58, 12), l2={'l2_ask_wall': 9088.0})
    assert h1, "L2 不应导致漏报"
    assert h1['l2']['l2_ask_wall'] == 9088.0
    assert h1['subtype'] == 'THICK_STEP'    # 命中集合不变


def test_l1_failure_degrades_silently(monkeypatch):
    """poll_l1 遇到 Redis 异常 -> 返回 {} 不报错; 无 l1 时 evaluate 仍能命中。"""
    class _R:
        def pipeline(self, transaction=False):
            raise RuntimeError('redis down')
    monkeypatch.setattr(tra, 'get_redis', lambda: _R())
    assert tra.poll_l1(['T']) == {}
    _reset()
    _feed_baseline('T', vol_per_min=5500)
    _feed('T', GOLDEN_THIN)
    h = tra.evaluate('T', BASE_TS + S(17, 56, 27))
    assert h and h['subtype'] == 'THIN_SWEEP'


# ── Step 7: 修 subtype 误判 (08-27 LIDER 缺陷回归) ──

def test_lider_thin_ask_wins_over_big_lot():
    """08-27 LIDER: 卖一 1 手 + 大单占比高 -> 应判 THIN_SWEEP, 不是 THICK_STEP。"""
    bar = {'big_lot_ratio': 0.9}
    burst = {'win_ret': 0.001}
    l1 = {'ask_size': 1.0, 'spread_pct': 0.001}
    assert tra.classify_subtype(bar, burst, l1) == 'THIN_SWEEP'


def test_thick_step_still_works():
    """卖一充裕 + 大单占比高 -> 仍是 THICK_STEP。"""
    assert tra.classify_subtype({'big_lot_ratio': 0.9}, {'win_ret': 0.001},
                                {'ask_size': 9000.0, 'spread_pct': 0.001}) == 'THICK_STEP'


def test_spread_none_handled():
    """spread_pct 为 None(无报价) 时不触发 THIN_SWEEP, 走 thin/thick 正常裁决。"""
    bar = {'big_lot_ratio': 0.1}
    burst = {'win_ret': 0.001}
    l1 = {'ask_size': 9000.0, 'spread_pct': None}
    assert tra.classify_subtype(bar, burst, l1) == 'GENERIC'
