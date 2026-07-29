"""
L2 订单簿快照打印器
===================
从 Redis 读取 ppro8_feed_hub.py 写入的 L2 数据，
在终端打印每只股票的完整买卖盘订单簿。

用法:
    python l2_book_printer.py --symbol AAPL.BL TSLA.BL --watch 1
    python l2_book_printer.py --symbol AAPL TSLA --suffix .BL --watch 1
    python l2_book_printer.py --file BL.txt --watch 2 --levels 10
    python l2_book_printer.py --symbol AAPL.BL --no-color > book.txt

依赖:
    pip install redis
    需要 ppro8_feed_hub.py 已在运行并写入同一 Redis 实例。
"""

import os
import sys
import time
import signal
import argparse
import datetime
import threading
from typing import Dict, List, Optional

try:
    import redis
except ImportError:
    print("错误: 未找到 redis 库。pip install redis")
    sys.exit(1)

# ══════════════════════════════════════════════════════════════════
# 1. 参数
# ══════════════════════════════════════════════════════════════════

parser = argparse.ArgumentParser(description='L2 订单簿快照打印器（读 Redis）')
grp = parser.add_mutually_exclusive_group(required=True)
grp.add_argument('--file',   type=str,        help='股票白名单 txt 文件')
grp.add_argument('--symbol', type=str, nargs='+', help='股票代码（空格分隔，可带或不带后缀）')

parser.add_argument('--suffix',   type=str, default='',
                    help='自动追加后缀，如 .BL（代码已含后缀时无需填）')
parser.add_argument('--redis-host',     type=str, default=os.getenv('REDIS_HOST', '127.0.0.1'))
parser.add_argument('--redis-port',     type=int, default=int(os.getenv('REDIS_PORT', '6379')))
parser.add_argument('--redis-db',       type=int, default=0)
parser.add_argument('--redis-password', type=str, default=os.getenv('REDIS_PASSWORD', None))
parser.add_argument('--key-prefix',     type=str, default='ppro8')

parser.add_argument('--levels',   type=int,   default=10,  help='每侧显示档数（默认 10）')
parser.add_argument('--watch',    type=float, default=0,
                    help='刷新间隔秒（0=单次打印，>0=持续刷新）')
parser.add_argument('--no-color', action='store_true', help='禁用 ANSI 颜色')
parser.add_argument('--show-mm',  action='store_true', help='展开每档的做市商明细')
parser.add_argument('--mm-only', type=str, nargs='+', default=None,
                    help='只显示做市商全部在此列表内的股票（如 --mm-only BRUC MOON 则排除含BLUE等其他MM的股票）')

args = parser.parse_args()

# 做市商白名单：只保留 L2 中所有做市商都在此集合内的股票（None=不过滤）
MM_ONLY = set(m.upper() for m in args.mm_only) if args.mm_only else None

PFX       = args.key_prefix
LEVELS    = args.levels
USE_COLOR = not args.no_color and sys.stdout.isatty()

# ══════════════════════════════════════════════════════════════════
# 2. 颜色工具
# ══════════════════════════════════════════════════════════════════

class C:
    RESET  = '\033[0m'
    BOLD   = '\033[1m'
    DIM    = '\033[2m'
    RED    = '\033[91m'
    GREEN  = '\033[92m'
    CYAN   = '\033[96m'
    WHITE  = '\033[97m'
    GRAY   = '\033[90m'


def c(text: str, *codes: str) -> str:
    if not USE_COLOR:
        return text
    return ''.join(codes) + text + C.RESET


# ══════════════════════════════════════════════════════════════════
# 3. Redis
# ══════════════════════════════════════════════════════════════════

_r: Optional[redis.Redis] = None


def get_redis() -> redis.Redis:
    global _r
    if _r is None:
        _r = redis.Redis(
            host=args.redis_host, port=args.redis_port,
            db=args.redis_db, password=args.redis_password,
            decode_responses=True, socket_timeout=3,
        )
    return _r


# ══════════════════════════════════════════════════════════════════
# 4. 白名单
# ══════════════════════════════════════════════════════════════════

def _apply_suffix(sym: str) -> str:
    """若 sym 尚未含后缀则追加；后缀为空则原样返回。"""
    sfx = args.suffix
    if not sfx:
        return sym
    return sym if sym.upper().endswith(sfx.upper()) else sym + sfx


def load_symbols() -> List[str]:
    if args.symbol:
        return [_apply_suffix(s.upper()) for s in args.symbol]
    path = args.file
    if not os.path.exists(path):
        print(f"错误: 文件不存在: {path}"); sys.exit(1)
    for enc in ('utf-8-sig', 'utf-8', 'gbk'):
        try:
            with open(path, 'r', encoding=enc) as f:
                return [
                    _apply_suffix(line.strip().split(',')[0].strip().upper())
                    for line in f
                    if line.strip() and not line.startswith('#')
                ]
        except UnicodeDecodeError:
            continue
    print(f"错误: 无法识别文件编码: {path}"); sys.exit(1)


# ══════════════════════════════════════════════════════════════════
# 5. 数据拉取
# ══════════════════════════════════════════════════════════════════

def fetch_books(symbols: List[str]) -> Dict[str, dict]:
    """
    pipeline 批量拉取，返回:
      { sym: { 'l1': {bid,ask,last,ts},
               'bids': [[price, total_vol, {mmid:vol}], ...],  # 价格降序
               'asks': [[price, total_vol, {mmid:vol}], ...],  # 价格升序
             } }
    """
    r = get_redis()
    BATCH = 200
    out: Dict[str, dict] = {}

    for start in range(0, len(symbols), BATCH):
        batch = symbols[start:start + BATCH]
        pipe = r.pipeline(transaction=False)
        for sym in batch:
            pipe.hgetall(f"{PFX}:l1:{sym}")
            pipe.hgetall(f"{PFX}:l2:{sym}:bids")
            pipe.hgetall(f"{PFX}:l2:{sym}:asks")
        try:
            results = pipe.execute()
        except Exception as e:
            print(f"Redis pipeline 失败: {e}")
            continue

        for i, sym in enumerate(batch):
            l1_raw   = results[i * 3]
            bids_raw = results[i * 3 + 1]
            asks_raw = results[i * 3 + 2]

            def _f(d, k):
                v = (d or {}).get(k)
                try: return float(v) if v else 0.0
                except: return 0.0

            l1 = {
                'bid':  _f(l1_raw, 'bid'),
                'ask':  _f(l1_raw, 'ask'),
                'last': _f(l1_raw, 'last'),
                'ts':   _f(l1_raw, 'ts'),
            }

            def _parse(raw: dict, is_bid: bool) -> List[list]:
                # pm 结构: { price: { mmid: (vol, seq) } }
                pm: Dict[float, Dict[str, tuple]] = {}
                for field, val in (raw or {}).items():
                    try:
                        price_s, mmid = field.split('|', 1)
                        parts = val.split(',')
                        price = float(price_s)
                        vol   = int(parts[0])
                        seq   = int(parts[1]) if len(parts) > 1 else 0
                        ltime = parts[2] if len(parts) > 2 else ''
                        mtime = parts[3] if len(parts) > 3 else ''
                    except (ValueError, AttributeError, IndexError):
                        continue
                    if vol <= 0:
                        continue
                    # 过滤掉以 +++ 开头的汇总层数据
                    if mmid == '+++':
                        continue
                    pm.setdefault(price, {})[mmid] = (vol, seq, ltime, mtime)
                # 计算每一档的汇总 vol、保留 mmid 详情，并计算 Depth（该价格下有多少个不同的MM挂单）
                levels = [[p, sum(info[0] for info in mm.values()), mm, len(mm)] for p, mm in pm.items()]
                levels.sort(key=lambda x: x[0], reverse=is_bid)
                return levels[:LEVELS]

            out[sym] = {
                'l1':   l1,
                'bids': _parse(bids_raw, is_bid=True),
                'asks': _parse(asks_raw, is_bid=False),
            }

    return out


def filter_by_mm_only(symbols: List[str]) -> List[str]:
    """
    当 --mm-only 指定时，直接从 Redis 原始 L2 hash 中提取所有做市商 ID，
    只保留做市商全部在白名单内的股票（不受 --levels 截断影响）。
    """
    if not MM_ONLY:
        return symbols

    r = get_redis()
    BATCH = 200
    passed = []

    for start in range(0, len(symbols), BATCH):
        batch = symbols[start:start + BATCH]
        pipe = r.pipeline(transaction=False)
        for sym in batch:
            pipe.hkeys(f"{PFX}:l2:{sym}:bids")
            pipe.hkeys(f"{PFX}:l2:{sym}:asks")
        try:
            results = pipe.execute()
        except Exception:
            continue

        for i, sym in enumerate(batch):
            bid_keys = results[i * 2] or []
            ask_keys = results[i * 2 + 1] or []
            all_mmids: set = set()
            for key in bid_keys + ask_keys:
                # key 格式: "price|MMID"
                parts = key.split('|', 1)
                if len(parts) == 2:
                    all_mmids.add(parts[1].upper())
            # 没有任何挂单数据则跳过
            if not all_mmids:
                continue
            # 所有做市商都必须在白名单内
            if all_mmids <= MM_ONLY:
                passed.append(sym)

    return passed


# ══════════════════════════════════════════════════════════════════
# 6. 打印
# ══════════════════════════════════════════════════════════════════

try:
    _TW = os.get_terminal_size().columns
except Exception:
    _TW = 100


def _bar(vol: int, max_vol: int, width: int = 12) -> str:
    if max_vol <= 0:
        return ' ' * width
    n = max(1, round(vol / max_vol * width))
    return '█' * n + ' ' * (width - n)


def _fmt_ts(ts: float) -> str:
    if ts <= 0:
        return '--:--:--'
    return datetime.datetime.fromtimestamp(ts).strftime('%H:%M:%S')


def _spread(bid: float, ask: float) -> str:
    if bid <= 0 or ask <= 0:
        return 'N/A'
    sp  = ask - bid
    pct = sp / bid * 100
    return f"{sp:.4f} ({pct:.3f}%)"


def print_book(sym: str, book: dict):
    l1   = book['l1']
    bids = book['bids']
    asks = book['asks']

    bid_p  = l1['bid']
    ask_p  = l1['ask']
    last_p = l1['last']
    ts_str = _fmt_ts(l1['ts'])

    all_vols = [lv[1] for lv in bids] + [lv[1] for lv in asks]
    max_vol  = max(all_vols) if all_vols else 1

    col_bar = 12
    col_vol = 10
    col_p   = 10

    # 标题
    print()
    meta = (f"bid={bid_p:.4f}  ask={ask_p:.4f}  last={last_p:.4f}"
            f"  spread={_spread(bid_p, ask_p)}  @{ts_str}")
    print(c('┌' + '─' * (_TW - 2) + '┐', C.CYAN))
    print(c('│', C.CYAN)
          + c(f" {sym} ", C.BOLD + C.WHITE)
          + c(meta, C.GRAY)
          + c(' │', C.CYAN))
    print(c('├' + '─' * (_TW - 2) + '┤', C.CYAN))

    # 表头
    hdr = (
        c(f"  {'量条':<{col_bar}} {'挂单量':>{col_vol}} {'D':>2} {'价格':>{col_p}}", C.BOLD + C.GREEN)
        + c('  ║  ', C.CYAN)
        + c(f"{'价格':<{col_p}} {'D':<2} {'挂单量':<{col_vol}} {'量条'}", C.BOLD + C.RED)
    )
    print(c('│', C.CYAN) + hdr + c('  │', C.CYAN))
    print(c('│', C.CYAN)
          + c('  ' + '─' * (col_bar + col_vol + col_p + 6)
              + '─║─'
              + '─' * (col_bar + col_vol + col_p + 6), C.GRAY)
          + c(' │', C.CYAN))

    # 档位行
    n_rows = max(len(bids), len(asks))
    for idx in range(n_rows):
        b_stale = False
        if idx < len(bids):
            bp, bv, bmm, bd = bids[idx]
            if bid_p > 0 and bp > bid_p:
                b_stale = True
                b_bar = c(_bar(bv, max_vol, col_bar), C.GRAY)
                b_vol = c(f"{bv:>{col_vol},}", C.GRAY)
                b_d   = c(f"{bd:>2}", C.GRAY)
                b_p   = c(f"{bp:>{col_p}.4f}", C.GRAY)
            else:
                b_bar = c(_bar(bv, max_vol, col_bar), C.GREEN)
                b_vol = c(f"{bv:>{col_vol},}", C.GREEN)
                b_d   = c(f"{bd:>2}", C.GREEN)
                b_p   = c(f"{bp:>{col_p}.4f}", C.BOLD + C.GREEN if bp == bid_p else C.GREEN)
        else:
            b_bar = ' ' * col_bar
            b_vol = ' ' * col_vol
            b_d   = ' ' * 2
            b_p   = ' ' * col_p

        a_stale = False
        if idx < len(asks):
            ap, av, amm, ad = asks[idx]
            if ask_p > 0 and ap < ask_p:
                a_stale = True
                a_p   = c(f"{ap:<{col_p}.4f}", C.GRAY)
                a_d   = c(f"{ad:<2}", C.GRAY)
                a_vol = c(f"{av:<{col_vol},}", C.GRAY)
                a_bar = c(_bar(av, max_vol, col_bar), C.GRAY)
            else:
                a_p   = c(f"{ap:<{col_p}.4f}", C.BOLD + C.RED if ap == ask_p else C.RED)
                a_d   = c(f"{ad:<2}", C.RED)
                a_vol = c(f"{av:<{col_vol},}", C.RED)
                a_bar = c(_bar(av, max_vol, col_bar), C.RED)
        else:
            a_p   = ' ' * col_p
            a_d   = ' ' * 2
            a_vol = ' ' * col_vol
            a_bar = ' ' * col_bar

        row = (f"  {b_bar} {b_vol} {b_d} {b_p}"
               + c('  ║  ', C.CYAN)
               + f"{a_p} {a_d} {a_vol} {a_bar}")
        print(c('│', C.CYAN) + row + c('  │', C.CYAN))

        if args.show_mm:
            def _mm_str(mm: dict) -> str:
                def _one(mid, v):
                    base = f"{mid}:{v[0]:,}#{v[1]}" if v[1] > 0 else f"{mid}:{v[0]:,}"
                    lt = v[2] if len(v) > 2 else ''
                    mt = v[3] if len(v) > 3 else ''
                    tparts = []
                    if lt:
                        tparts.append(f"L{lt}")
                    if mt and mt != '00:00:00.000':
                        tparts.append(f"M{mt}")
                    return base + (' ' + ' '.join(tparts) if tparts else '')
                return '  '.join(
                    _one(mid, v)
                    for mid, v in sorted(mm.items(), key=lambda x: -x[1][0])
                )
            b_mm = _mm_str(bmm) if idx < len(bids) else ''
            a_mm = _mm_str(amm) if idx < len(asks) else ''
            if b_mm or a_mm:
                b_mm_color = C.DIM + C.GRAY if b_stale else C.DIM + C.GREEN
                a_mm_color = C.DIM + C.GRAY if a_stale else C.DIM + C.RED
                mm_row = (
                    c(f"  {' ':{col_bar}} {' ':{col_vol}} {' ':{2}} {b_mm:>{col_p}}", b_mm_color)
                    + c('       ', C.CYAN)
                    + c(f"{a_mm}", a_mm_color)
                )
                print(c('│', C.CYAN) + mm_row + c('  │', C.CYAN))

    print(c('└' + '─' * (_TW - 2) + '┘', C.CYAN))


def print_all(books: Dict[str, dict], symbols: List[str], elapsed: float,
              total_count: int = 0):
    now_str = datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    print(c('═' * _TW, C.CYAN))
    filter_info = ''
    if MM_ONLY:
        filter_info = f"  (MM筛选: {'+'.join(sorted(MM_ONLY))} → {len(symbols)}/{total_count})"
    print(c(f"  L2 订单簿快照  {now_str}  "
            f"{len(symbols)} 只股票  耗时 {elapsed*1000:.0f}ms{filter_info}", C.BOLD + C.WHITE))
    print(c('═' * _TW, C.CYAN))

    for sym in symbols:
        book = books.get(sym)
        if book is None:
            print(c(f"\n  {sym}: Redis 中暂无数据", C.GRAY))
            continue
        if not book['bids'] and not book['asks']:
            print(c(f"\n  {sym}: 订单簿为空", C.GRAY))
            continue
        print_book(sym, book)

    # 当 mm-only 筛选后无结果时，显示被排除的原因
    if MM_ONLY and len(symbols) == 0 and total_count > 0:
        print(c(f"\n  所有 {total_count} 只股票都含有白名单外的做市商，未通过筛选。", C.GRAY))

    if args.watch > 0:
        print(c(f"\n  [每 {args.watch}s 刷新  Ctrl+C 退出]", C.GRAY))


# ══════════════════════════════════════════════════════════════════
# 7. 主循环
# ══════════════════════════════════════════════════════════════════

_stop = threading.Event()


def _handle_signal(signum, _frame):
    _stop.set()


import threading
signal.signal(signal.SIGTERM, _handle_signal)
signal.signal(signal.SIGINT,  _handle_signal)


def main():
    symbols = load_symbols()
    if not symbols:
        print("错误: 股票列表为空"); sys.exit(1)

    try:
        get_redis().ping()
    except Exception as e:
        print(f"错误: Redis 连接失败 ({args.redis_host}:{args.redis_port}): {e}")
        sys.exit(1)

    def run_once():
        t0 = time.monotonic()

        # --mm-only: 先用全量 Redis keys 筛选股票，再拉取通过的订单簿
        if MM_ONLY:
            filtered_syms = filter_by_mm_only(symbols)
            books = fetch_books(filtered_syms)
        else:
            filtered_syms = symbols
            books = fetch_books(symbols)

        elapsed = time.monotonic() - t0

        if args.watch > 0 and USE_COLOR:
            print('\033[2J\033[H', end='')
        print_all(books, filtered_syms, elapsed, total_count=len(symbols))

    if args.watch <= 0:
        run_once()
    else:
        while not _stop.is_set():
            run_once()
            _stop.wait(args.watch)


if __name__ == '__main__':
    main()