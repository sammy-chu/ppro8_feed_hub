"""尾盘离线回测: 用 data/*_tos.csv 快照全量 K 线指标, 不做门槛过滤。
输出逐分钟指标表(终端 + CSV 可选)。

用法:
  python tail_rally_backtest.py --tos data/PASEU.TR_2026-08-27_tos.csv \
      --l1 data/PASEU.TR_2026-08-27_l1.csv --symbol PASEU.TR --csv output.csv
"""
import csv, sys, argparse, importlib.util, pathlib

ap = argparse.ArgumentParser()
ap.add_argument('--tos', required=True)
ap.add_argument('--l1', default=None, help='同日 l1 CSV, 用于 asof 补 bid/ask')
ap.add_argument('--book', default=None, help='同日 book CSV, 用于 asof 补 L2 卖墙')
ap.add_argument('--symbol', required=True)
ap.add_argument('--tz', default='Europe/Istanbul')
ap.add_argument('--csv', default=None, help='输出 CSV 路径(可选)')
ap.add_argument('--every', type=float, default=5.0, help='每多少秒 snapshot 一次(默认5)')
bt, passthru = ap.parse_known_args()

# 用伪造 argv 加载被测模块
sys.argv = ['tail_rally_alert_tr.py', '--file', 'TR.txt'] + passthru
spec = importlib.util.spec_from_file_location(
    'tra', pathlib.Path(__file__).resolve().parent / 'tail_rally_alert_tr.py')
tra = importlib.util.module_from_spec(spec)
spec.loader.exec_module(tra)

from zoneinfo import ZoneInfo
TZ = ZoneInfo(bt.tz)


def mkt_secs(ts_ms):
    d = tra.datetime.fromtimestamp(ts_ms / 1000.0, TZ)
    return d.hour * 3600 + d.minute * 60 + d.second + d.microsecond / 1e6


def _hhmmss(s):
    s = int(s) % 86400
    return f"{s // 3600:02d}:{s % 3600 // 60:02d}:{s % 60:02d}"


def _minute_hhmm(minute: int) -> str:
    minute = minute % (24 * 60)
    return f"{minute // 60:02d}:{minute % 60:02d}"


def load_l1(path):
    if not path:
        return []
    with open(path, newline='', encoding='utf-8') as f:
        return [(int(r['ts_ms']), float(r['bid'] or 0), float(r['ask'] or 0),
                 float(r['bid_size'] or 0), float(r['ask_size'] or 0))
                for r in csv.DictReader(f)]


def load_book(path):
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
    wall = 0.0
    got = 0
    for _lv, (p, v) in asks:
        if p < last_price:
            continue
        wall += v
        got += 1
        if got >= levels:
            break
    return wall


def run(tos_path, l1_path, symbol, every=5.0, book=None, **override):
    """回放 tos CSV, 每 every 秒 snapshot 一次全量指标。
    override: 临时覆盖被测模块参数, 结束后恢复。"""
    saved = {}
    for k, v in override.items():
        saved[k] = getattr(tra.args, k)
        setattr(tra.args, k, v)
    try:
        return _run_impl(tos_path, l1_path, symbol, every, book)
    finally:
        for k, v in saved.items():
            setattr(tra.args, k, v)


def _run_impl(tos_path, l1_path, symbol, every, book_path):
    tra._cur.clear(); tra._minbars.clear(); tra._hod.clear()
    tra._day.clear(); tra._ticks.clear(); tra._just_closed.clear()
    tra._prev_price.clear(); tra._stats.clear()

    l1 = load_l1(l1_path)
    book = load_book(book_path)
    li = 0
    bi = 0
    cur_l1 = (0, 0.0, 0.0, 0.0, 0.0)
    cur_book = []
    sym = symbol.upper()
    prev_price = 0.0
    next_snap = None
    snapshots = []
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
            while li < len(l1) and l1[li][0] <= ts_ms:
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
            # 盘口
            spread = ((ask - bid) / ((ask + bid) / 2)) if bid > 0 and ask > 0 else None
            l1d = {'bid': bid, 'ask': ask, 'bid_size': cur_l1[3], 'ask_size': cur_l1[4],
                   'spread_pct': spread}
            l2d = ({'l2_ask_wall': _book_wall(cur_book[1], price, tra.args.l2_wall_levels)}
                   if cur_book else {})
            if next_snap is None or ts >= next_snap:
                next_snap = ts + every
                h = tra.snapshot(sym, ts, l1=l1d, l2=l2d)
                if h:
                    snapshots.append(h)
    return snapshots, n_rows, n_asof, n_unknown


def main():
    snaps, n_rows, n_asof, n_unknown = run(bt.tos, bt.l1, bt.symbol, bt.every, book=bt.book)
    print(f"逐笔 {n_rows:,}  asof命中 {100.0 * n_asof / max(n_rows, 1):.1f}%  "
          f"方向未知 {100.0 * n_unknown / max(n_rows, 1):.1f}%")
    print(f"快照 {len(snaps)} 条")
    print()
    # 表头
    hdr = f"{'分钟':>5} {'状态':>6} {'O':>9} {'H':>9} {'L':>9} {'C':>9} " \
          f"{'涨跌幅':>7} {'量':>8} {'量倍':>5} {'评分':>5}"
    print(hdr)
    print('-' * len(hdr))
    for h in snaps:
        b = h['bar']
        vm = b.get('vol_mult')
        vol_mult_str = 'NA' if vm is None else f'{vm:.1f}x'
        print(f"{_minute_hhmm(b['minute']):>5} {h['status']:>6} "
              f"{b['open']:>9.2f} {b['high']:>9.2f} {b['low']:>9.2f} {b['last']:>9.2f} "
              f"{b['bar_ret'] * 100:>+6.2f}% {b['vol']:>8} "
              f"{vol_mult_str:>5} "
              f"{h['score']:>5.0f}")
    if bt.csv:
        with open(bt.csv, 'w', newline='', encoding='utf-8') as f:
            w = csv.writer(f)
            w.writerow(['minute', 'status', 'open', 'high', 'low', 'close',
                        'ret_pct', 'vol', 'vol_mult', 'score'])
            for h in snaps:
                b = h['bar']
                w.writerow([_minute_hhmm(b['minute']), h['status'],
                           round(b['open'], 4), round(b['high'], 4),
                           round(b['low'], 4), round(b['last'], 4),
                           round(b['bar_ret'] * 100, 2), b['vol'],
                           b.get('vol_mult'), round(h['score'], 2)])
        print(f"\nCSV 已写入 {bt.csv}")


if __name__ == '__main__':
    main()