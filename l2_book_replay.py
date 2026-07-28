"""
l2_book_replay.py — 历史订单簿终端回放
从 market_data.l2_order_book_tr 读取指定股票/时间范围的聚合盘口快照，
按 snapshot_at 时序在终端画买/卖阶梯，按真实时间差 × speed 倍速播放。
纯读库：不连 Redis、不碰 PPro8、不写任何表。

用法:
  python l2_book_replay.py --symbol AKBNK.TR \
      --start "2026-07-27 14:00:00" --end "2026-07-27 14:10:00" --speed 5

时区: snapshot_at 为 timestamptz(UTC)，--start/--end 按 DB 会话时区解释。
"""
import os
import sys
import time
import signal
import argparse
from typing import List, Dict

try:
    import psycopg2
except ImportError:
    print("错误: pip install psycopg2-binary")
    sys.exit(1)

parser = argparse.ArgumentParser(description='历史订单簿终端回放 (l2_order_book_tr)')
parser.add_argument('--symbol',  type=str, required=True, help='股票代码，如 AKBNK.TR')
parser.add_argument('--start',   type=str, required=True, help='起始 "YYYY-MM-DD HH:MM:SS"')
parser.add_argument('--end',     type=str, required=True, help='结束 "YYYY-MM-DD HH:MM:SS"')
parser.add_argument('--speed',   type=float, default=1.0, help='播放倍速(默认1.0)')
parser.add_argument('--levels',  type=int,   default=10,  help='每侧显示档数(默认10)')
parser.add_argument('--max-gap', type=float, default=5.0, help='单帧最长等待秒(默认5)')
parser.add_argument('--table',   type=str,   default='market_data.l2_order_book_tr')
args = parser.parse_args()

DB_CONFIG = {
    'host':     os.getenv('DB_HOST', 'localhost'),
    'port':     int(os.getenv('DB_PORT', '5432')),
    'dbname':   os.getenv('DB_NAME', 'ppro8_market_data'),
    'user':     os.getenv('DB_USER', 'postgres'),
    'password': os.getenv('DB_PASSWORD', 'postgres'),
    'connect_timeout': 10,
}
SYMBOL = args.symbol.upper()
_stop = False

def _handle_signal(signum, _frame):
    global _stop
    _stop = True

signal.signal(signal.SIGINT, _handle_signal)
signal.signal(signal.SIGTERM, _handle_signal)

def get_db_conn():
    try:
        conn = psycopg2.connect(**DB_CONFIG)
        conn.autocommit = True
        return conn
    except Exception as e:
        print(f"DB 连接失败: {e}")
        sys.exit(1)

def count_frames(conn):
    sql = (f"SELECT count(DISTINCT snapshot_at), min(snapshot_at), max(snapshot_at) "
           f"FROM {args.table} WHERE symbol=%s AND snapshot_at BETWEEN %s AND %s")
    with conn.cursor() as cur:
        cur.execute(sql, (SYMBOL, args.start, args.end))
        return cur.fetchone()

def load_frames(conn) -> List[Dict]:
    sql = (f"SELECT snapshot_at, side, level, price, volume, mmid_count, l1_bid, l1_ask "
           f"FROM {args.table} "
           f"WHERE symbol=%s AND snapshot_at BETWEEN %s AND %s "
           f"ORDER BY snapshot_at, side, level")
    frames: List[Dict] = []
    cur_ts = None
    frame = None
    with conn.cursor() as cur:
        cur.execute(sql, (SYMBOL, args.start, args.end))
        for ts, side, level, price, vol, mmids, l1b, l1a in cur:
            if ts != cur_ts:
                frame = {'ts': ts, 'bids': [], 'asks': [], 'l1_bid': l1b, 'l1_ask': l1a}
                frames.append(frame)
                cur_ts = ts
            row = (int(level), float(price), int(vol), int(mmids))
            (frame['bids'] if side == 'bid' else frame['asks']).append(row)
    for f in frames:
        f['bids'].sort(key=lambda r: r[0])   # level 升序，1=best
        f['asks'].sort(key=lambda r: r[0])
    return frames

def _bar(vol: int, max_vol: int, width: int = 20) -> str:
    if max_vol <= 0:
        return ''
    n = int(round(width * vol / max_vol))
    return '█' * max(0, min(width, n))

def render_frame(frame: Dict, idx: int, total: int, max_vol: int) -> str:
    l1b, l1a = frame['l1_bid'], frame['l1_ask']
    spread = (float(l1a) - float(l1b)) if (l1a is not None and l1b is not None) else None
    out = [f"{SYMBOL}   {frame['ts']}   帧 {idx}/{total}   speed={args.speed}x",
           "─" * 60,
           f" ASK  L  {'price':>10}  {'volume':>10}  mmids"]
    for level, price, vol, mmids in reversed(frame['asks'][:args.levels]):
        out.append(f"      {level:>2}  {price:>10.4f}  {vol:>10}  ({mmids})  {_bar(vol, max_vol)}")
    if spread is not None:
        out.append(f"──────  L1 {float(l1b):.4f} / {float(l1a):.4f}   spread {spread:.4f}  ──────")
    else:
        out.append("─" * 60)
    for level, price, vol, mmids in frame['bids'][:args.levels]:
        out.append(f" BID  {level:>2}  {price:>10.4f}  {vol:>10}  ({mmids})  {_bar(vol, max_vol)}")
    out.append("─" * 60)
    return "\n".join(out)

def clear_screen():
    os.system('cls' if os.name == 'nt' else 'clear')

def max_volume(frames) -> int:
    m = 0
    for f in frames:
        for _l, _p, v, _c in f['bids'][:args.levels]:
            m = max(m, v)
        for _l, _p, v, _c in f['asks'][:args.levels]:
            m = max(m, v)
    return m

def play(frames):
    total = len(frames)
    mv = max_volume(frames)
    for i, frame in enumerate(frames):
        if _stop:
            break
        clear_screen()
        print(render_frame(frame, i + 1, total, mv))
        if i + 1 < total:
            dt = (frames[i + 1]['ts'] - frame['ts']).total_seconds() / args.speed
            dt = max(0.0, min(dt, args.max_gap))
            slept = 0.0
            while slept < dt and not _stop:      # 分段 sleep，Ctrl+C 及时响应
                step = min(0.1, dt - slept)
                time.sleep(step)
                slept += step

def main():
    conn = get_db_conn()
    frames = load_frames(conn)
    if not frames:
        print(f"区间内无数据: {SYMBOL} {args.start} ~ {args.end}")
        sys.exit(0)
    print(f"载入 {len(frames)} 帧，开始回放... Ctrl+C 停止")
    time.sleep(1.0)
    play(frames)
    
    if frames:
        span = (frames[-1]['ts'] - frames[0]['ts']).total_seconds()
        print(f"\n回放结束: 共 {len(frames)} 帧, 跨度 {span:.1f}s")

if __name__ == '__main__':
    main()
