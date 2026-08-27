"""尾盘拉升离线回测: 用 data/*_tos.csv (+ *_l1.csv) 验证收线前触发。
用法:
  python tail_rally_backtest.py --tos data/ODINE.TR_2026-08-25_tos.csv \
      --l1 data/ODINE.TR_2026-08-25_l1.csv --symbol ODINE.TR
"""
import csv, sys, argparse, importlib.util, pathlib
from zoneinfo import ZoneInfo

ap = argparse.ArgumentParser()
ap.add_argument('--tos', required=True)
ap.add_argument('--l1', default=None, help='同日 l1 CSV, 用于 asof 补 bid/ask')
ap.add_argument('--book', default=None, help='同日 book CSV, 用于 asof 补 L2 卖墙')
ap.add_argument('--symbol', required=True)
ap.add_argument('--tz', default='Europe/Istanbul')
ap.add_argument('--eval-every', type=float, default=1.0, help='每多少秒评估一次')
ap.add_argument('--all-hits', action='store_true', help='列出全部命中(默认只首次+统计)')
bt, passthru = ap.parse_known_args()

# 用伪造 argv 加载被测模块, 剩余参数原样透传给它的 argparse(阈值扫参靠这个)
sys.argv = ['tail_rally_alert_tr.py', '--file', 'TR.txt'] + passthru
spec = importlib.util.spec_from_file_location(
    'tra', pathlib.Path(__file__).resolve().parent / 'tail_rally_alert_tr.py')
tra = importlib.util.module_from_spec(spec); spec.loader.exec_module(tra)

TZ = ZoneInfo(bt.tz)


def mkt_secs(ts_ms):
    """UTC epoch 毫秒 -> 交易所(伊斯坦布尔)日内秒数。"""
    d = tra.datetime.fromtimestamp(ts_ms / 1000.0, TZ)
    return d.hour * 3600 + d.minute * 60 + d.second + d.microsecond / 1e6


def _hhmmss(s):
    s = int(s) % 86400
    return f"{s // 3600:02d}:{s % 3600 // 60:02d}:{s % 60:02d}"


def load_l1(path):
    if not path:
        return []
    with open(path, newline='', encoding='utf-8') as f:
        return [(int(r['ts_ms']), float(r['bid'] or 0), float(r['ask'] or 0),
                 float(r['bid_size'] or 0), float(r['ask_size'] or 0))
                for r in csv.DictReader(f)]


def load_book(path):
    """book CSV -> [(ts_ms, [(level, (price, vol)), ...])], 只取 ask 侧。
    表头 ts_ms,side,level,price,volume。"""
    if not path:
        return []
    snap = {}
    with open(path, newline='', encoding='utf-8') as f:
        for r in csv.DictReader(f):
            if (r.get('side') or '').strip().lower() != 'ask':
                continue
            try:
                ts = int(r['ts_ms']); lv = int(r['level'])
                p = float(r['price']); v = int(r['volume'])
            except (ValueError, TypeError, KeyError):
                continue
            snap.setdefault(ts, {})[lv] = (p, v)
    return [(ts, sorted(snap[ts].items())) for ts in sorted(snap)]


def _book_wall(asks, last_price, levels):
    """现价上方最近 levels 档累计卖压。
    不以 level 序号为准(快照滞后时现价上方档可能是 level 8+),
    而以价格为准: 筛出 price >= last_price 的档, 取最近 levels 档求和。"""
    wall = 0.0
    got = 0
    for _lv, (p, v) in asks:            # asks 按 level 升序
        if p < last_price:
            continue
        wall += v
        got += 1
        if got >= levels:
            break
    return wall


_last_report = (0, 0, 0)        # (n_rows, n_asof, n_unknown)


def run(tos_path, l1_path, symbol, eval_every=1.0, book=None, **override):
    """回放 tos CSV (+ l1 asof 补 bid/ask, + book asof 补 L2 卖墙)。
    override: 临时覆盖被测模块阈值参数(如 require_breakout=False), 结束后恢复。"""
    saved = {}
    for k, v in override.items():
        saved[k] = getattr(tra.args, k)
        setattr(tra.args, k, v)
    try:
        return _run_impl(tos_path, l1_path, symbol, eval_every, book)
    finally:
        for k, v in saved.items():
            setattr(tra.args, k, v)


def _run_impl(tos_path, l1_path, symbol, eval_every, book_path):
    # 重置被测模块状态, 保证多次调用互不污染
    tra._cur.clear(); tra._minbars.clear(); tra._hod.clear()
    tra._day.clear(); tra._ticks.clear(); tra._last_alert.clear()
    tra._prev_price.clear(); tra._stats.clear()

    l1 = load_l1(l1_path)
    book = load_book(book_path)
    li = 0
    bi = 0
    cur_l1 = (0, 0.0, 0.0, 0.0, 0.0)
    cur_book = []
    sym = symbol.upper()
    prev_price = 0.0
    next_eval = None
    hits = []
    n_rows = n_asof = n_unknown = 0

    with open(tos_path, newline='', encoding='utf-8') as f:
        for r in csv.DictReader(f):
            try:
                ts_ms = int(r['ts_ms']); price = float(r['price']); size = int(r['size'] or 0)
            except (ValueError, TypeError, KeyError):
                continue
            if price <= 0:
                continue
            n_rows += 1
            while li < len(l1) and l1[li][0] <= ts_ms:      # asof: 最后一条 <= 成交时刻
                cur_l1 = l1[li]; li += 1
            while bi < len(book) and book[bi][0] <= ts_ms:
                cur_book = book[bi]; bi += 1
            bid, ask = cur_l1[1], cur_l1[2]
            if bid > 0 or ask > 0:
                n_asof += 1
            d = tra._classify(price, bid, ask, (r.get('side') or '').strip().upper(),
                              '', prev_price)
            if d == 0:
                n_unknown += 1
            prev_price = price
            ts = ts_ms / 1000.0
            mt = mkt_secs(ts_ms)
            tra.on_tick(sym, ts, mt, price, size, d)
            # 注入盘口给 THIN_SWEEP 判定 + L2 卖墙(只记录)
            l1d = {'bid': bid, 'ask': ask, 'bid_size': cur_l1[3], 'ask_size': cur_l1[4],
                   'spread_pct': ((ask - bid) / ((ask + bid) / 2)) if bid > 0 and ask > 0 else 0.0}
            l2d = ({'l2_ask_wall': _book_wall(cur_book[1], price, tra.args.l2_wall_levels)}
                   if cur_book else {})
            if next_eval is None or ts >= next_eval:
                next_eval = ts + eval_every
                h = tra.evaluate(sym, ts, l1=l1d, l2=l2d)
                if h and tra.passes_cooldown(sym, ts):
                    hits.append(h)
    global _last_report
    _last_report = (n_rows, n_asof, n_unknown)
    return hits


def main():
    hits = run(bt.tos, bt.l1, bt.symbol, bt.eval_every, book=bt.book)
    n_rows, n_asof, n_unknown = _last_report
    print(f"rows={n_rows:,}  asof命中={100.0 * n_asof / max(n_rows, 1):.1f}%  "
          f"方向未知={100.0 * n_unknown / max(n_rows, 1):.1f}%")
    for h in (hits if bt.all_hits else hits[:1]):
        b, u = h['bar'], h['burst']
        print(f"HIT {_hhmmss(b['mt_last'])}  {h['subtype']:<11} score={h['score']:.0f}  "
              f"ret={b['bar_ret'] * 100:+.2f}%  volrate={b['vol_rate_mult']:.1f}x  "
              f"volmult={b['vol_mult']:.1f}x  ΔR={u['delta_ratio']:+.2f}  "
              f"cnt={b['cnt']}  body={b['body_ratio'] * 100:.0f}%  "
              f"bigR={b['big_lot_ratio'] * 100:.0f}%  "
              f"收线前 {h['secs_to_close']:.1f}s")
    print(f"总命中 {len(hits)} 次")


if __name__ == '__main__':
    main()
