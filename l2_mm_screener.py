"""
L2 做市商筛选器
===============
从 Redis 读取所有股票的 L2 数据，屏蔽含有 BLUE 挂单的股票，
持续打印只有非 BLUE 做市商（如 BRUC、MOON）的股票列表。

用法:
    python l2_mm_screener.py --file BL.txt
    python l2_mm_screener.py --file BL.txt --watch 5
    python l2_mm_screener.py --file BL.txt --exclude BLUE INCA
    python l2_mm_screener.py --file BL.txt --require BRUC MOON
    python l2_mm_screener.py --file BL.txt --require BRUC MOON --show-mm
    python l2_mm_screener.py --file BL.txt --watch 5 --show-mm

依赖:
    pip install redis
"""

import os
import sys
import time
import signal
import argparse
import datetime
import threading
from typing import Dict, List, Set

try:
    import redis
except ImportError:
    print("错误: 未找到 redis 库。pip install redis")
    sys.exit(1)

# ══════════════════════════════════════════════════════════════════
# 参数
# ══════════════════════════════════════════════════════════════════

parser = argparse.ArgumentParser(description='L2 做市商筛选器 - 屏蔽含指定MM的股票')
grp = parser.add_mutually_exclusive_group(required=True)
grp.add_argument('--file',   type=str, help='股票白名单 txt 文件')
grp.add_argument('--symbol', type=str, nargs='+', help='股票代码（空格分隔）')

parser.add_argument('--suffix', type=str, default='',
                    help='自动追加后缀，如 .BL')
parser.add_argument('--exclude', type=str, nargs='+', default=['BLUE'],
                    help='要屏蔽的做市商（默认: BLUE）')
parser.add_argument('--require', type=str, nargs='+', default=None,
                    help='要求必须同时含有的做市商（如 --require BRUC MOON）')
parser.add_argument('--watch', type=float, default=0,
                    help='刷新间隔秒（0=单次打印，>0=持续监测）')
parser.add_argument('--show-mm', action='store_true',
                    help='显示每只通过股票的做市商列表')
parser.add_argument('--redis-host', type=str, default=os.getenv('REDIS_HOST', '127.0.0.1'))
parser.add_argument('--redis-port', type=int, default=int(os.getenv('REDIS_PORT', '6379')))
parser.add_argument('--redis-db', type=int, default=0)
parser.add_argument('--redis-password', type=str, default=os.getenv('REDIS_PASSWORD', None))
parser.add_argument('--key-prefix', type=str, default='ppro8')

args = parser.parse_args()

EXCLUDE_MM = set(m.upper() for m in args.exclude)
REQUIRE_MM = set(m.upper() for m in args.require) if args.require else set()
PFX = args.key_prefix

# ══════════════════════════════════════════════════════════════════
# Redis
# ══════════════════════════════════════════════════════════════════

_r = None


def get_redis():
    global _r
    if _r is None:
        _r = redis.Redis(
            host=args.redis_host, port=args.redis_port,
            db=args.redis_db, password=args.redis_password,
            decode_responses=True, socket_timeout=3,
        )
    return _r


# ══════════════════════════════════════════════════════════════════
# 股票列表
# ══════════════════════════════════════════════════════════════════

def _apply_suffix(sym: str) -> str:
    sfx = args.suffix
    if not sfx:
        return sym
    return sym if sym.upper().endswith(sfx.upper()) else sym + sfx


def load_symbols() -> List[str]:
    if args.symbol:
        return [_apply_suffix(s.upper()) for s in args.symbol]
    path = args.file
    if not os.path.exists(path):
        print(f"错误: 文件不存在: {path}")
        sys.exit(1)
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
    print(f"错误: 无法识别文件编码: {path}")
    sys.exit(1)


# ══════════════════════════════════════════════════════════════════
# 筛选逻辑
# ══════════════════════════════════════════════════════════════════

def scan_mm(symbols: List[str]) -> Dict[str, Set[str]]:
    """
    批量读取每只股票 L2 的全部做市商 ID。
    返回 {symbol: {mmid1, mmid2, ...}}
    """
    r = get_redis()
    BATCH = 200
    result: Dict[str, Set[str]] = {}

    for start in range(0, len(symbols), BATCH):
        batch = symbols[start:start + BATCH]
        pipe = r.pipeline(transaction=False)
        for sym in batch:
            pipe.hkeys(f"{PFX}:l2:{sym}:bids")
            pipe.hkeys(f"{PFX}:l2:{sym}:asks")
        try:
            responses = pipe.execute()
        except Exception as e:
            print(f"Redis pipeline 失败: {e}")
            continue

        for i, sym in enumerate(batch):
            bid_keys = responses[i * 2] or []
            ask_keys = responses[i * 2 + 1] or []
            mmids: Set[str] = set()
            for key in bid_keys + ask_keys:
                parts = key.split('|', 1)
                if len(parts) == 2:
                    mmids.add(parts[1].upper())
            result[sym] = mmids

    return result


def classify(symbols: List[str], mm_data: Dict[str, Set[str]]):
    """
    分类为: passed（不含屏蔽MM且含有全部必需MM）, blocked（含屏蔽MM或缺少必需MM）, empty（无数据）
    """
    passed = []
    blocked = []
    empty = []

    for sym in symbols:
        mmids = mm_data.get(sym, set())
        if not mmids:
            empty.append(sym)
        elif mmids & EXCLUDE_MM:
            blocked.append(sym)
        elif REQUIRE_MM and not REQUIRE_MM <= mmids:
            blocked.append(sym)
        else:
            passed.append((sym, mmids))

    return passed, blocked, empty


# ══════════════════════════════════════════════════════════════════
# 打印
# ══════════════════════════════════════════════════════════════════

USE_COLOR = sys.stdout.isatty()


class C:
    RESET = '\033[0m'
    BOLD = '\033[1m'
    DIM = '\033[2m'
    RED = '\033[91m'
    GREEN = '\033[92m'
    CYAN = '\033[96m'
    WHITE = '\033[97m'
    GRAY = '\033[90m'
    YELLOW = '\033[93m'


def c(text: str, *codes: str) -> str:
    if not USE_COLOR:
        return text
    return ''.join(codes) + text + C.RESET


def print_results(passed, blocked, empty, elapsed: float, total: int):
    now_str = datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')

    print(c('═' * 80, C.CYAN))
    print(c(f"  L2 做市商筛选  {now_str}  耗时 {elapsed*1000:.0f}ms", C.BOLD + C.WHITE))
    require_info = f"  必需: {'+'.join(sorted(REQUIRE_MM))}" if REQUIRE_MM else ''
    print(c(f"  屏蔽: {'+'.join(sorted(EXCLUDE_MM))}{require_info}  "
            f"总计 {total} 只 → 通过 {len(passed)} / 屏蔽 {len(blocked)} / 无数据 {len(empty)}",
            C.GRAY))
    print(c('═' * 80, C.CYAN))

    if passed:
        cond_parts = [f"不含 {'+'.join(sorted(EXCLUDE_MM))}"]
        if REQUIRE_MM:
            cond_parts.append(f"含 {'+'.join(sorted(REQUIRE_MM))}")
        cond_str = '，'.join(cond_parts)
        print(c(f"\n  [OK] 通过筛选（{len(passed)} 只，{cond_str}）：",
                C.BOLD + C.GREEN))
        print(c('  ' + '─' * 76, C.GREEN))

        for i, (sym, mmids) in enumerate(passed, 1):
            mm_str = ''
            if args.show_mm:
                mm_str = c(f"  [{', '.join(sorted(mmids))}]", C.DIM + C.GREEN)
            print(c(f"  {i:>4}.  {sym:<16}", C.GREEN) + mm_str)
    else:
        print(c(f"\n  无通过筛选的股票。", C.YELLOW))

    if args.watch > 0:
        print(c(f"\n  [每 {args.watch}s 刷新  Ctrl+C 退出]", C.GRAY))


# ══════════════════════════════════════════════════════════════════
# 主循环
# ══════════════════════════════════════════════════════════════════

_stop = threading.Event()


def _handle_signal(signum, _frame):
    _stop.set()


signal.signal(signal.SIGTERM, _handle_signal)
signal.signal(signal.SIGINT, _handle_signal)


def main():
    symbols = load_symbols()
    if not symbols:
        print("错误: 股票列表为空")
        sys.exit(1)

    try:
        get_redis().ping()
    except Exception as e:
        print(f"错误: Redis 连接失败 ({args.redis_host}:{args.redis_port}): {e}")
        sys.exit(1)

    print(c(f"  已加载 {len(symbols)} 只股票，屏蔽做市商: {', '.join(sorted(EXCLUDE_MM))}",
            C.GRAY))

    def run_once():
        t0 = time.monotonic()
        mm_data = scan_mm(symbols)
        elapsed = time.monotonic() - t0

        passed, blocked, empty = classify(symbols, mm_data)

        if args.watch > 0 and USE_COLOR:
            print('\033[2J\033[H', end='')

        print_results(passed, blocked, empty, elapsed, len(symbols))

    if args.watch <= 0:
        run_once()
    else:
        while not _stop.is_set():
            run_once()
            _stop.wait(args.watch)


if __name__ == '__main__':
    main()
