# 开发步骤 - l2_book_replay.py 历史订单簿终端回放

## 目标

从 `market_data.l2_order_book_tr` 读取指定股票、指定时间范围的聚合盘口快照，
按 `snapshot_at` 时序在终端画买/卖档位阶梯，每帧清屏重绘，按相邻快照的**真实时间差 ×
--speed 倍速**推进。

**纯读库**：不连 Redis、不碰 PPro8、不写任何表 —— 对现有系统零副作用。

## 数据结构（已确认）

一帧 = 同一 `(symbol, snapshot_at)` 下所有行。列：
`symbol, side('bid'/'ask'), level(1=最优), price, volume(该价位汇总), mmid_count,
l1_bid, l1_ask, snapshot_at(timestamptz, UTC)`。

## 涉及文件

- 新增 `l2_book_replay.py`（唯一文件）
- 不改动任何现有文件、不改 `start_all.py`（按需手动运行的工具）

## 时区提醒

`snapshot_at` 是 UTC。`--start/--end` 按数据库会话时区解释，显示也用库返回的时区。
输入本地时间请自行换算（MVP 不做时区转换）。

---

## Step 0 — Git 准备

**要做什么**
```bash
cd f:\TradingPlatform\ppro8-feed-hub
git status
git checkout -b feat/l2-book-replay
```

**如何验证**
```bash
git status
git branch --show-current
```

**DoD**
- 切分支前工作区 `clean`；当前分支为 `feat/l2-book-replay`。
- 失败可随时 `git checkout main && git branch -D feat/l2-book-replay` 重来。

---

## Step 1 — 骨架：参数 + DB 连接 + 帧数统计

**要做什么**
新建 `l2_book_replay.py`，写入下述内容（参数、DB、帧数统计、main 先只打印统计）。

```python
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

def main():
    conn = get_db_conn()
    frames, t0, t1 = count_frames(conn)
    if not frames:
        print(f"区间内无数据: {SYMBOL} {args.start} ~ {args.end}")
        sys.exit(0)
    print(f"symbol={SYMBOL}  帧数={frames}  范围={t0} ~ {t1}  speed={args.speed}x")

if __name__ == '__main__':
    main()
```

**如何验证**
```bash
python -m py_compile l2_book_replay.py
python l2_book_replay.py --symbol AKBNK.TR --start "2026-07-27 14:00:00" --end "2026-07-27 14:05:00"
```
再用 SQL 核对帧数一致：
```sql
SELECT count(DISTINCT snapshot_at) FROM market_data.l2_order_book_tr
WHERE symbol='AKBNK.TR' AND snapshot_at BETWEEN '2026-07-27 14:00:00' AND '2026-07-27 14:05:00';
```

**DoD**
- `py_compile` 通过。
- 打印的帧数与 SQL 一致；区间为空时友好提示并退出（不报错）。

---

## Step 2 — 加载并分帧

**要做什么**
新增 `load_frames()`，把区间全部行按 `snapshot_at` 分组成有序帧列表。

```python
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
```
临时在 `main()` 里加验证打印：
```python
    fr = load_frames(conn)
    print(f"载入 {len(fr)} 帧；首帧 ts={fr[0]['ts']} bids={len(fr[0]['bids'])} asks={len(fr[0]['asks'])}")
```

**如何验证**
```bash
python l2_book_replay.py --symbol AKBNK.TR --start "2026-07-27 14:00:00" --end "2026-07-27 14:05:00"
```
用 SQL 核对首帧那个 `snapshot_at` 的行数/档位：
```sql
SELECT side, level, price, volume, mmid_count FROM market_data.l2_order_book_tr
WHERE symbol='AKBNK.TR' AND snapshot_at='<首帧ts>' ORDER BY side, level;
```

**DoD**
- 载入帧数与 Step 1 一致；每帧 bids/asks 按 level 有序；数据与 SQL 吻合。
- 验证后删掉临时打印。

---

## Step 3 — 单帧渲染器（静态）

**要做什么**
新增量条与渲染函数，先只画第一帧。

```python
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
```
临时在 `main()` 里画首帧后退出：
```python
    fr = load_frames(conn)
    print(render_frame(fr[0], 1, len(fr), max(v for _l,_p,v,_c in fr[0]['bids']+fr[0]['asks'])))
    return
```

**如何验证**
```bash
python l2_book_replay.py --symbol AKBNK.TR --start "2026-07-27 14:00:00" --end "2026-07-27 14:05:00"
```
肉眼核对：ASK 在上（level 大在上、1 贴近中间）、BID 在下、价差正确、列对齐、量条比例合理，与 Step 2 的 SQL 数据一致。

**DoD**
- 阶梯方向/排序/价差正确，列对齐美观，量条比例合理。
- 验证后删掉临时画首帧的代码。

---

## Step 4 — 播放循环：真实间隔 + 倍速 + 清屏

**要做什么**
新增清屏、全程最大量、播放循环，并把 `main()` 改成正式回放。

```python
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
```
`main()` 改为：
```python
def main():
    conn = get_db_conn()
    frames = load_frames(conn)
    if not frames:
        print(f"区间内无数据: {SYMBOL} {args.start} ~ {args.end}")
        sys.exit(0)
    print(f"载入 {len(frames)} 帧，开始回放... Ctrl+C 停止")
    time.sleep(1.0)
    play(frames)
```

**如何验证**
```bash
python l2_book_replay.py --symbol AKBNK.TR --start "2026-07-27 14:00:00" --end "2026-07-27 14:05:00" --speed 5
```
观察：阶梯随时间刷新；5 倍速下 5 分钟数据约 1 分钟播完；`--speed 1` 与 `--speed 10` 节奏差异明显；Ctrl+C 能立即中断。

**DoD**
- 按真实间隔/倍速平滑播放；清屏无严重残影；`--max-gap` 截断长空档；可随时中断。

---

## Step 5 — 收尾打磨（边界 + 汇总）

**要做什么**
在 `main()` 末尾加结束汇总，并确认边界不崩：
```python
    if frames:
        span = (frames[-1]['ts'] - frames[0]['ts']).total_seconds()
        print(f"\n回放结束: 共 {len(frames)} 帧, 跨度 {span:.1f}s")
```
边界检查（无需额外改动，逐一确认）：
- 空区间：Step 4 已提前退出。
- 单帧：`play` 中 `i+1 < total` 为假，不 sleep，画完即结束。
- 单边缺失：某帧 `bids` 或 `asks` 为空列表时，渲染循环自然跳过，不报错。

**如何验证**
```bash
# 空区间(友好提示)
python l2_book_replay.py --symbol AKBNK.TR --start "2000-01-01 00:00:00" --end "2000-01-01 00:01:00"
# 极短区间(可能单帧)
python l2_book_replay.py --symbol AKBNK.TR --start "2026-07-27 14:00:00" --end "2026-07-27 14:00:01"
# 正常区间(结束有汇总)
python l2_book_replay.py --symbol AKBNK.TR --start "2026-07-27 14:00:00" --end "2026-07-27 14:10:00" --speed 10
```

**DoD**
- 三种边界均不抛异常；正常区间结束打印"共 N 帧，跨度 X 秒"。

---

## Step 6 — 提交

**要做什么**
```bash
python -m py_compile l2_book_replay.py
git add l2_book_replay.py
git commit -m "feat: 新增 l2_book_replay 历史订单簿终端回放(纯读l2_order_book_tr,真实节奏+倍速)"
```

**如何验证**
```bash
git log --oneline -1
git status
```

**DoD**
- 编译通过、能回放；已提交；`git status` 干净；未改动任何现有文件。

**交付后运行示例**
```bash
python l2_book_replay.py --symbol AKBNK.TR ^
  --start "2026-07-27 14:00:00" --end "2026-07-27 14:10:00" ^
  --speed 5 --levels 10
```

---

## 失败回滚

纯新增文件、只读一张表、不写数据、不连 Redis/PPro8。任一步失败：
```bash
git checkout -- l2_book_replay.py        # 丢弃改动
# 或
git checkout main && git branch -D feat/l2-book-replay
```

## 注意点

- 只能回放已落库部分：book 采样默认每 1 秒一帧，且只记录 L1 中间价 ±3%/$5 内前
  `max-levels` 档，回放深度即当时被记录的深度。
- 时间戳为 UTC，`--start/--end` 与显示涉及时区，如需本地时区可后续加 `--tz`。
- 大区间一次性载入内存；超大区间的流式分页读取超出本次 MVP 范围。
