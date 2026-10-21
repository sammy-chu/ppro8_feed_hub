# -*- coding: utf-8 -*-
"""replay_session_writer 三流对齐校验脚本。

直接读 spool/<date>/<SYMBOL>.ndjson（不依赖 DB），输出对齐质量报告。

用法:
    # 单只详细报告（含三流首末/穿越/去重率/src分组/bars偶数特征/l1间隔）
    python verify_replay_alignment.py --spool-dir spool_bl --date 2026-08-27 --symbol SNDK.BL

    # 全目录聚合（book 同 ts 股票数分布 / 各流全局计数 / l1 间隔全局分布）
    python verify_replay_alignment.py --spool-dir spool_bl --date 2026-08-27

行格式（兼容新旧两种版本）:
    t: ['t', ts_ms, price, size, side, bid, ask, mmid, condition, market_time, src]
       旧版本只有前 5 项（Step 3 之前，无内联报价）
    b: ['b', ts_ms, 'bid'|'ask', level, price, vol, mmid]
    l: ['l', ts_ms, bid, ask, bid_size, ask_size, market_time]  (旧版无 market_time)

DoD: 在旧数据上能复现全部已知问题（tos 首条远早于 book/l1、side 全空、
     book 同 ts 多股票、l1 间隔~1.1-1.4s 批扫周期），在新采数据上各项通过。
"""
import argparse, json, os, collections, statistics

# ──────────────────────────────────────────────
# 解析
# ──────────────────────────────────────────────

def _iter_rows(path):
    """逐行产出 (tag, row)，崩溃残留的半行跳过。"""
    try:
        f = open(path, 'r', encoding='utf-8-sig')
    except FileNotFoundError:
        return
    with f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                r = json.loads(line)
            except ValueError:
                continue
            if not isinstance(r, list) or not r:
                continue
            yield r[0], r[1:]


def _num(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _ms(v):
    """10 位=秒，13 位=毫秒。"""
    n = float(v)
    return int(n * 1000) if n < 1e11 else int(n)


# ──────────────────────────────────────────────
# 单只详细分析
# ──────────────────────────────────────────────

def _analyze_symbol(path, sym):
    tos, book, l1 = [], [], []
    for tag, row in _iter_rows(path):
        if   tag == 't': tos.append(row)
        elif tag == 'b': book.append(row)
        elif tag == 'l': l1.append(row)

    print(f"\n{'='*64}\n[{sym}]  spool 行数: t={len(tos)}  b={len(book)}  l={len(l1)}\n{'='*64}")

    if not tos:
        print("  无成交 (t=0)，跳过单只详细检查。")
        return

    tos.sort(key=lambda r: r[0])
    book.sort(key=lambda r: r[0])
    l1.sort(key=lambda r: r[0])

    def _span(rows, idx=0):
        if not rows:
            return (None, None, 0)
        ts = [r[idx] for r in rows]
        return (min(ts), max(ts), len(ts))

    # ── 1. 三流首末 ts ─────────────────────────
    t0, t1, _ = _span(tos)
    b0, b1, _ = _span(book)
    l0, l1t, _ = _span(l1)
    print("[1] 首末 ts (ms)")
    print(f"    tos : {t0} .. {t1}")
    print(f"    book: {b0} .. {b1}")
    print(f"    l1  : {l0} .. {l1t}")
    if t0 and b0:
        print(f"    tos首 - book首 = {(t0 - b0):+,.0f} ms   (旧数据预期 ~+64500, 修复后 < 5000)")
    if t0 and l0:
        print(f"    tos首 - l1首   = {(t0 - l0):+,.0f} ms")

    # ── 2. 每笔 tos 的 price 相对自带 bid/ask ──
    #      旧数据无 bid/ask (Step 3 前) → 提示无法检查
    has_quote = any(len(r) > 5 for r in tos)
    if has_quote:
        up = dn = inb = nq = 0
        for r in tos:
            bid, ask = _num(r[4]) if len(r) > 4 else None, _num(r[5]) if len(r) > 5 else None
            if bid is None or ask is None or bid <= 0 or ask <= 0:
                nq += 1
                continue
            p = r[1]
            if p > ask: up += 1      # 主动买，price 高于卖价
            elif p < bid: dn += 1    # 主动卖，price 低于买价
            else: inb += 1
        tot = up + dn + inb + nq
        print(f"[2] 成交内联报价: 落在价差内 {inb} / 上穿 {up} / 下穿 {dn} / 无报价 {nq}"
              f"  (穿越比例 {(up+dn)/tot*100:.1f}% 若 tot)")
    else:
        print("[2] 成交内联报价: 本 spool 为旧格式 (Step 3 前, 无 bid/ask), 无法检查")

    # ── 3. tos 按 (ts, price, size, mmid, condition) 重复率 ──
    seen, dup = set(), 0
    for r in tos:
        key = (r[0], r[1], r[2],
               r[6] if len(r) > 6 else '',
               r[7] if len(r) > 7 else '')
        if key in seen:
            dup += 1
            continue
        seen.add(key)
    rate = 100.0 * dup / len(tos) if tos else 0
    flag = "  ← 约50%=双写入者, 远低于50%要警惕误删真实成交" if 40 < rate < 60 else ""
    print(f"[3] tos 重复率: {dup}/{len(tos)} ({rate:.1f}%){flag}")

    # ── 4. 按 src 分组 ──────────────────────────
    has_src = any(len(r) > 9 for r in tos)
    if has_src:
        by_src = collections.defaultdict(list)
        for r in tos:
            by_src[r[9]].append(r[0])
        print("[4] 按 src 分组 (条目数 / 首末 ts):")
        for src, ts in sorted(by_src.items()):
            print(f"    {src:<24} n={len(ts):>5}  {min(ts)} .. {max(ts)}")
    else:
        print("[4] 按 src 分组: 本 spool 为旧格式 (Step 6 前, 无 src 字段)")

    # ── 5. bars 的 trade_count/volume 偶数特征 ──
    #      MVP: 直接对 tos 做分钟聚合，统计 trade_count 奇偶分布
    bars = collections.OrderedDict()
    for r in tos:
        k = (r[0] // 60000) * 60000
        b = bars.setdefault(k, [0, 0])          # [trade_count, volume]
        b[0] += 1
        b[1] += r[2]
    even_tc = sum(1 for b in bars.values() if b[0] % 2 == 0 and b[0] > 0)
    even_vol = sum(1 for b in bars.values() if b[1] % 2 == 0 and b[1] > 0)
    print(f"[5] bars 分钟聚合: {len(bars)} 根, trade_count 全偶数的根 {even_tc}, "
          f"volume 全偶数的根 {even_vol}   (旧数据双写→多为偶数)")

    # ── 7. l1 相邻行时间间隔分布 ────────────────
    if len(l1) > 1:
        gaps = [l1[i][0] - l1[i-1][0] for i in range(1, len(l1))]
        gaps = [g for g in gaps if g > 0]
        if gaps:
            avg = sum(gaps) / len(gaps)
            med = statistics.median(gaps)
            gt1000 = sum(1 for g in gaps if g > 1000)
            print(f"[7] l1 间隔: n={len(gaps)}  avg={avg:.0f}ms  med={med:.0f}ms  "
                  f">1s 的 {gt1000} 条 ({100.0*gt1000/len(gaps):.1f}%)  "
                  f"(旧数据固定在~1100-1400ms批扫周期)")
    else:
        print("[7] l1 间隔: l 行不足 2 条")


# ──────────────────────────────────────────────
# 全目录聚合
# ──────────────────────────────────────────────

def _aggregate_dir(spool_dir, td, max_files=200):
    d = os.path.join(spool_dir, td.isoformat())
    if not os.path.isdir(d):
        print(f"目录不存在: {d}")
        return
    files = sorted(f for f in os.listdir(d) if f.endswith('.ndjson'))
    if len(files) > max_files:
        print(f"\n扫描 {len(files)} 个 spool 文件中的前 {max_files} 个 @ {d} (采样)")
        files = files[:max_files]
    else:
        print(f"\n扫描 {len(files)} 个 spool 文件 @ {d}")

    book_ts_syms = collections.defaultdict(set)   # ts -> set(symbols)  检查项6
    l1_gaps_all = []
    t_n = b_n = l_n = 0
    n_src = collections.Counter()

    for name in files:
        sym = name[:-len('.ndjson')]
        path = os.path.join(d, name)
        for tag, row in _iter_rows(path):
            if tag == 't':
                t_n += 1
                if len(row) > 9:
                    n_src[row[9]] += 1
            elif tag == 'b':
                b_n += 1
                book_ts_syms[row[0]].add(sym)      # 同一 ts 出现的股票集合
            elif tag == 'l':
                l_n += 1
                l1_gaps_all.append(row[0])

    # ── 6. book 同一 ts 的股票数分布 ────────────
    dist = collections.Counter(len(s) for s in book_ts_syms.values())
    print(f"\n{'='*64}\n[全目录] t={t_n}  b={b_n}  l={l_n}\n{'='*64}")
    print("[6] book 同一 ts 涉及的股票数分布:")
    for n_syms in sorted(dist):
        pct = 100.0 * dist[n_syms] / len(book_ts_syms) if book_ts_syms else 0
        bar = '#' * min(int(pct / 2), 50)
        print(f"    {n_syms} 只: {dist[n_syms]:>8} ({pct:5.1f}%) {bar}")
    if book_ts_syms:
        max_syms = max(len(s) for s in book_ts_syms.values())
        note = ("修复后应绝大多数=1 只；旧数据一轮几千只共用同一 ts" if max_syms > 1
                else "单 ts 均只对应 1 只股票 ✓")
        print(f"    最大共用股票数 {max_syms}   {note}")

    # src 全局
    if n_src:
        print("[4] src 全局分布:", dict(n_src))
    else:
        print("[4] src 全局分布: 无 src 字段 (Step 6 前数据)")

    # l1 间隔全局
    if len(l1_gaps_all) > 1:
        gaps = [l1_gaps_all[i] - l1_gaps_all[i-1] for i in range(1, len(l1_gaps_all))]
        # 跨股票混合 → 不严格排序，只给整体尺度
        pos = [g for g in gaps if g > 0]
        if pos:
            med = statistics.median(pos)
            avg = sum(pos) / len(pos)
            gt1000 = sum(1 for g in pos if g > 1000)
            print(f"[7] l1 间隔(全局混合): avg={avg:.0f}ms  med={med:.0f}ms  >1s {100.0*gt1000/len(pos):.1f}%")


# ──────────────────────────────────────────────
# main
# ──────────────────────────────────────────────

def main():
    ap = argparse.ArgumentParser(description='replay_session_writer 三流对齐校验')
    ap.add_argument('--spool-dir', default='spool_bl', help='spool 根目录')
    ap.add_argument('--date', required=True, help='交易日期 YYYY-MM-DD')
    ap.add_argument('--symbol', default=None, help='单只 symbol（缺省=全目录聚合）')
    args = ap.parse_args()

    td = __import__('datetime').date.fromisoformat(args.date)
    d = os.path.join(args.spool_dir, td.isoformat())
    if not os.path.isdir(d):
        print(f"目录不存在: {d}")
        return 1

    if args.symbol:
        path = os.path.join(d, f"{args.symbol}.ndjson")
        if not os.path.exists(path):
            print(f"文件不存在: {path}")
            return 1
        _analyze_symbol(path, args.symbol)
    else:
        _aggregate_dir(args.spool_dir, td)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
