# replay_session_writer.py 开发步骤（MVP / 小步快跑）

> 目标：新增一个独立采集进程，盘中从 Redis 累积 TR 全市场成交/盘口/L1 到 per-symbol spool，
> 收盘时组装成 `session_export` 的 payload 形状 → gzip → upsert 进 `market_data.replay_session`
> （一只股票一天 = 一行）。
>
> **不碰 PPro8、不碰三张老表、不改任何现有采集进程、不依赖 l2ob 索引。**

---

## 0. 涉及文件一览

| 文件 | 动作 | 出现在步骤 |
|---|---|---|
| `replay_session_writer.py` | 新建（主程序，单文件自包含） | S1 起，逐步长大 |
| `tests/test_replay_bars.py` | 新建（纯函数单测） | S7 |
| `_compare_replay_payload.py` | 新建（对照验证脚本） | S10 |
| `dashboard.py` | 修改 1 处（`PROCESS_GROUPS`） | S11 |
| `docs/replay_session_writer_开发步骤.md` | 本文档 | — |

除 `dashboard.py` 的一行外，**不修改任何既有文件**。

---

## 1. 前置条件

```powershell
cd f:\TradingPlatform\ppro8-feed-hub

# 依赖（应该都已装）
python -c "import redis, psycopg2; print('deps ok')"
pip install pytest                     # S7 才需要

# hub 必须在跑，否则 Redis 里没数据
python -c "import redis,time; r=redis.Redis(decode_responses=True); hb=r.get('ppro8:hub:heartbeat'); print('hub alive' if hb and time.time()-float(hb)<30 else 'hub DOWN')"
```

**DoD**：`deps ok` + `hub alive` 都打印出来。hub 不在跑就先启 `ppro8_feed_hub.py`，
否则后面每一步的验证都会看到空数据，白白怀疑代码。

---

## 2. Git 约定

```powershell
git checkout -b feat/replay-session-writer      # 一次性
```

每个步骤走同一个循环：

```powershell
# 1) 开工前确认干净（只看本次要动的文件）
git status --short replay_session_writer.py dashboard.py

# 2) 写代码 → 按该步骤的"如何验证"跑一遍

# 3) 通过 → 提交（只 add 本步涉及的文件，不要 git add .）
git add replay_session_writer.py
git commit -m "feat(replay): S3 消费 ppro8:tos stream"

# 4) 失败且想放弃本步 → 只丢弃本步的改动
git checkout -- replay_session_writer.py
```

> ⚠️ **这个仓库不要跑 `git clean -fd`。** 根目录有大量未跟踪的调研产物
> （`_tmp_*.py`、`*.log`、`*.csv`、`rect_charts*/` 等），`clean` 会一次全删。
> 回退只用 `git checkout -- <file>`；确实要整棵树回退时用 `git reset --hard`
> （它不动未跟踪文件，是安全的那个）。

> ⚠️ 每步只提交一个功能。commit 信息带步骤号（`S1`~`S11`），出问题时
> `git revert <sha>` 就能精确摘掉一个功能。

---

## S0 — 摸清 Redis 里的真实数据（只读，不写代码）

### 要做什么
确认三件事，都是后面代码的硬前提：`tos` stream 的字段名和 **`ts` 的单位**、
`l1` hash 里到底有没有 `bid_size/ask_size`、`l2` hash 的 field 拼法。

### 如何验证
```powershell
python -c "import redis,json; r=redis.Redis(decode_responses=True); ks=[k for k in r.scan_iter('ppro8:tos:*',count=1000)][:3]; [print(k, r.xrevrange(k,count=1)) for k in ks]"

python -c "import redis; r=redis.Redis(decode_responses=True); k=next(r.scan_iter('ppro8:l1:*')); print(k, r.hgetall(k))"

python -c "import redis,itertools; r=redis.Redis(decode_responses=True); k=next(r.scan_iter('ppro8:l2:*:bids')); h=r.hgetall(k); print(k, dict(itertools.islice(h.items(),3)))"
```

### DoD
- 记下 tos 的字段名，并判定 `ts` 是**秒**还是**毫秒**（13 位=ms，10 位=s）。
- 记下 `l1` hash 实际有哪些 field（`bid_size/ask_size` 很可能不存在）。
- 确认 `l2` field 形如 `"10.52|MMID"`，value 形如 `"500,12345,...,..."`。

> 代码里会有 `_to_ms()` 兜底（`< 1e11` 视为秒并 ×1000），但**单位必须先看一眼**，
> 不要让兜底逻辑掩盖认知错误。

---

## S1 — 骨架 + 幂等 DDL

### 要做什么
新建 `replay_session_writer.py`：参数、白名单、Redis/DB 连接、建表、优雅退出。**此步不采集任何数据。**

参数命名对齐现有 writer（`--file` / `--sync-interval` / `--book-interval` / `--max-levels`）。

```python
"""
replay_session_writer.py — 回放专用会话采集程序（Redis 消费版）

一只股票一天 = market_data.replay_session 的一行，payload = gzip(JSON)。
盘中累积到 per-symbol spool 文件，收盘一次性组装 upsert。

数据流:
    ppro8_feed_hub.py
        ↓ Redis: ppro8:tos:{sym}(Stream) / ppro8:l1:{sym} / ppro8:l2:{sym}:{bids,asks}
    本程序（只读 Redis，不碰 PPro8）
        ↓ spool/<trade_date>/<SYMBOL>.ndjson  盘中追加
        ↓ 收盘组装 → gzip → upsert
    PostgreSQL  market_data.replay_session

payload 形状与 tr_replay/session_export.py 的 build_day() 严格一致（version=1）。
"""
import os, sys, gzip, json, time, signal, logging, argparse, threading, bisect
from datetime import datetime, date
from typing import Dict, Tuple, Optional
from collections import namedtuple

try:
    import redis
    HAS_REDIS = True
except ImportError:
    HAS_REDIS = False

try:
    import psycopg2
    HAS_PSYCOPG2 = True
except ImportError:
    HAS_PSYCOPG2 = False

try:
    from zoneinfo import ZoneInfo
except ImportError:
    print("需要 Python 3.9+ 的 zoneinfo"); sys.exit(1)

p = argparse.ArgumentParser(description='回放会话采集程序（Redis消费版）')
p.add_argument('--file',           type=str,   required=True, help='股票白名单 txt')
p.add_argument('--table',          type=str,   default='market_data.replay_session')
p.add_argument('--tz',             type=str,   default='Europe/Istanbul', help='市场本地时区')
p.add_argument('--session-end',    type=str,   default='18:15', help='收盘 flush 时刻 HH:MM（本地）')
p.add_argument('--sync-interval',  type=float, default=0.5,  help='从 Redis 同步 OrderBook 间隔秒')
p.add_argument('--book-interval',  type=float, default=1.0,  help='盘口快照采样间隔秒')
p.add_argument('--tos-interval',   type=float, default=0.3,  help='TOS stream 轮询间隔秒')
p.add_argument('--spool-interval', type=float, default=30.0, help='内存缓冲落 spool 间隔秒')
p.add_argument('--max-levels',     type=int,   default=10,   help='每侧保留档数')
p.add_argument('--spool-dir',      type=str,   default='spool')
p.add_argument('--once-flush',     action='store_true', help='只做一次 flush 后退出（手工补写）')
p.add_argument('--flush-date',     type=str,   default=None, help='配合 --once-flush 指定日期')
p.add_argument('--dry-run',        action='store_true', help='不建表不写库')
p.add_argument('--redis-host',     type=str,   default=os.getenv('REDIS_HOST', '127.0.0.1'))
p.add_argument('--redis-port',     type=int,   default=int(os.getenv('REDIS_PORT', '6379')))
p.add_argument('--redis-db',       type=int,   default=0)
p.add_argument('--redis-password', type=str,   default=os.getenv('REDIS_PASSWORD', None))
p.add_argument('--key-prefix',     type=str,   default='ppro8')
args = p.parse_args()

PFX    = args.key_prefix
TZ     = ZoneInfo(args.tz)
BAR_MS = 60_000
_stop  = threading.Event()

DB_CONFIG = {
    'host':     os.getenv('DB_HOST', 'localhost'),
    'port':     int(os.getenv('DB_PORT', '5432')),
    'dbname':   os.getenv('DB_NAME', 'ppro8_market_data'),
    'user':     os.getenv('DB_USER', 'postgres'),
    'password': os.getenv('DB_PASSWORD', 'postgres'),
    'connect_timeout': 10,
}
```

DDL（幂等，重复启动安全）：

```python
DDL_SQL = f"""
CREATE SCHEMA IF NOT EXISTS market_data;
CREATE TABLE IF NOT EXISTS {args.table} (
    trade_date  DATE        NOT NULL,
    symbol      TEXT        NOT NULL,
    first_ms    BIGINT      NOT NULL,
    last_ms     BIGINT      NOT NULL,
    tos_count   INTEGER     NOT NULL,
    book_count  INTEGER     NOT NULL,
    bar_count   INTEGER     NOT NULL,
    payload     BYTEA       NOT NULL,
    bytes       INTEGER     NOT NULL,
    version     SMALLINT    NOT NULL DEFAULT 1,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (trade_date, symbol)
);
CREATE INDEX IF NOT EXISTS idx_replay_session_date
    ON {args.table} (trade_date, tos_count DESC);
"""
# payload 已 gzip，禁止 TOAST 再压一遍（单独执行，ALTER 没有 IF NOT EXISTS）
ALTER_SQL = f"ALTER TABLE {args.table} ALTER COLUMN payload SET STORAGE EXTERNAL;"

def ensure_table(conn) -> bool:
    try:
        with conn.cursor() as cur:
            cur.execute(DDL_SQL)
            cur.execute(ALTER_SQL)       # 重复设同一值是幂等的
        conn.commit()
        logger.info("表已就绪: %s", args.table)
        return True
    except Exception as e:
        conn.rollback()
        logger.error("建表失败: %s", e)
        return False
```

白名单加载直接照抄 `l1_quote_writer.py` 的多编码版本（`utf-8-sig` / `utf-8` / `gbk`，
按 `,` 取第一列，跳过 `#` 开头）。

信号处理：

```python
def _on_signal(signum, _frame):
    logger.info("收到信号 %s，准备退出并 flush", signum)
    _stop.set()

signal.signal(signal.SIGINT,  _on_signal)
signal.signal(signal.SIGTERM, _on_signal)
```

`main()` 此步只做：加载白名单 → 连 Redis → `check_hub_alive()` → 连 DB → `ensure_table()`
→ 打印就绪信息 → `_stop.wait()` 空转。

### 如何验证
```powershell
python replay_session_writer.py --file TR.txt --dry-run
# Ctrl+C，应干净退出，且库里没有新表

python replay_session_writer.py --file TR.txt
# 另开一个窗口查表结构和 storage
python -c "import psycopg2,os; c=psycopg2.connect(host='localhost',dbname='ppro8_market_data',user='postgres',password=os.getenv('DB_PASSWORD','postgres')); cur=c.cursor(); cur.execute(\"SELECT attname, attstorage FROM pg_attribute WHERE attrelid='market_data.replay_session'::regclass AND attnum>0\"); print(cur.fetchall())"
```

### DoD
- 打印 `白名单 N 只 / hub 存活 / 表已就绪`。
- `payload` 的 `attstorage` = `e`（external）。
- 连跑两次不报错（幂等）。
- `--dry-run` 不产生表。
- Ctrl+C 立即干净退出，无 traceback。

**commit**：`feat(replay): S1 骨架+幂等DDL`

---

## S2 — 盘口镜像（复制 OrderBook）

### 要做什么
把 `l2_orderbook_writer.py` 里的 `PriceLevel` / `SortedPriceLevels` / `OrderBook` /
`_parse_l2_hash` / `_sync_one_batch` / `_sync_from_redis_loop` **复制**进来。

> ❗ **不能 `import l2_orderbook_writer`**：那个模块在模块级执行 `args = parser.parse_args()`
> 且 `--file` 是 `required=True`，import 会去解析本程序的 argv 然后报错退出。
> 文件头必须写清"复制自 l2_orderbook_writer.py，改动 N 处"，方便将来对齐。

唯一的改动：`snapshot()` 里的 `args.max_levels` 指向本程序的参数（同名，实际零改动）。
聚合口径原样保留 —— 锚点取 L1 中间价，退化到 `last`，都没有则**返回空**；
带宽 `off = min(anchor*0.03, 5.0)`；每侧前 N 档，每档汇总所有 mmid volume。

本步再加一个临时的调试打印线程（下一步会删）：

```python
def _debug_print_loop(symbols):
    while not _stop.is_set():
        _stop.wait(5.0)
        sym = symbols[0]
        bids, asks = _get_book(sym).snapshot()
        logger.info("%s bids=%s asks=%s", sym, bids[:3], asks[:3])
```

### 如何验证
```powershell
python replay_session_writer.py --file TR.txt

# 对照现有的盘口打印，肉眼比同一只股票
python l2_book_printer.py --file TR.txt

# 对照生产表（把 SYM 换成活跃股）
python -c "import psycopg2,os; c=psycopg2.connect(host='localhost',dbname='ppro8_market_data',user='postgres',password=os.getenv('DB_PASSWORD','postgres')); cur=c.cursor(); cur.execute(\"SELECT side,level,price,volume FROM market_data.l2_order_book_tr WHERE symbol='AKBNK.TR' ORDER BY snapshot_at DESC, side, level LIMIT 20\"); [print(r) for r in cur.fetchall()]"
```

### DoD
- 调试打印的 price/volume 与 `l2_order_book_tr` 最新快照一致（容忍一个采样间隔的错位）。
- 档位顺序：bids 第一条是最高买价，asks 第一条是最低卖价。
- 还没收到 L1 的股票打印 `bids=[] asks=[]`（不是乱档位）。

**commit**：`feat(replay): S2 复制 OrderBook 盘口镜像`

---

## S3 — 消费 TOS stream

### 要做什么
一次 `XREAD` 带上全部白名单 stream key + 各自游标（游标用 stream entry id，重启不重不丢），
解析成 `[ts_ms, price, size, side]`。

```python
def _to_ms(v) -> int:
    """ts 单位兜底：10 位=秒，13 位=毫秒。S0 已人工确认过实际单位。"""
    n = float(v)
    return int(n * 1000) if n < 1e11 else int(n)

_TOS_SIDE = {'B': 'B', 'S': 'S', 'BUY': 'B', 'SELL': 'S'}

def _norm_tos_side(v) -> str:
    if not v:
        return ''
    return _TOS_SIDE.get(str(v).strip().upper(), str(v).strip().upper())

_tos_cursor: Dict[str, str] = {}     # symbol -> last stream id

def _tos_read_loop(symbols):
    r = get_redis()
    keys = {f"{PFX}:tos:{s}": s for s in symbols}
    for k in keys:
        _tos_cursor[k] = '$'          # 只要新数据；重启后从当前位置继续
    while not _stop.is_set():
        t0 = time.monotonic()
        try:
            streams = {k: _tos_cursor[k] for k in keys}
            resp = r.xread(streams, count=500, block=200)
            for key, entries in (resp or []):
                sym = keys[key]
                for entry_id, f in entries:
                    _tos_cursor[key] = entry_id
                    try:
                        row = [_to_ms(f['ts']), float(f['price']),
                               int(float(f['size'])), _norm_tos_side(f.get('side'))]
                    except (KeyError, ValueError, TypeError):
                        continue                       # 脏值跳过，不中断
                    _buf_append(sym, 't', row)         # S4 实现
        except Exception as e:
            logger.error("[TOS] 读取失败: %s", e)
        _stop.wait(max(0.0, args.tos_interval - (time.monotonic() - t0)))
```

本步 `_buf_append` 先用 `logger.info` 顶替。

> ⚠️ hub 给 stream 设了 maxlen。轮询间隔必须远短于淘汰窗口，否则会丢成交。
> 单轮读到 `count=500` 上限时打 warning（说明本程序在滞后）。

### 如何验证
```powershell
python replay_session_writer.py --file TR.txt
# 盘中跑 5 分钟，看是否持续打印成交

# 与生产表对账（同一 5 分钟窗口）
python -c "import psycopg2,os; c=psycopg2.connect(host='localhost',dbname='ppro8_market_data',user='postgres',password=os.getenv('DB_PASSWORD','postgres')); cur=c.cursor(); cur.execute(\"SELECT symbol, count(*) FROM market_data.tos_trades_tr WHERE received_at > NOW() - interval '5 min' GROUP BY 1 ORDER BY 2 DESC LIMIT 10\"); [print(r) for r in cur.fetchall()]"
```

### DoD
- 打印的 `ts_ms` 是 13 位毫秒。
- side 只出现 `'B'` / `'S'`（或明确的未知原值），**不是** `'bid'/'ask'`。
- 活跃股 5 分钟笔数与 `tos_trades_tr` 同窗口 count 量级一致（边界差一两笔可接受）。
- 无 `count=500` 上限告警。

**commit**：`feat(replay): S3 消费 ppro8:tos stream`

---

## S4 — spool 写入层

### 要做什么
内存缓冲 + 定时批量落盘。**每股一个文件**、每行一条带类型标签的 JSON 数组
（单文件避免 600×3 个句柄；定时批量 open 避免每秒上千次 syscall）。

```
spool/2026-08-07/AKSA.TR.ndjson
["t",1786085728914,12.71,100,"B"]
["b",1786085729000,"bid",1,12.70,500]
["l",1786085729000,12.70,12.72,null,null]
```

```python
_buf: Dict[str, list] = {}
_buf_lock = threading.Lock()

def _buf_append(sym: str, tag: str, row: list):
    with _buf_lock:
        _buf.setdefault(sym, []).append([tag] + row)

def _spool_path(trade_date: date, sym: str) -> str:
    d = os.path.join(args.spool_dir, trade_date.isoformat())
    os.makedirs(d, exist_ok=True)
    return os.path.join(d, f"{sym}.ndjson")

def _spool_flush(trade_date: date) -> int:
    """把内存缓冲写进各自 spool 文件。每股 open 一次，追加后立即关闭。"""
    with _buf_lock:
        pending, _buf_local = _buf, {}
        _buf.clear()
        pending = {k: v for k, v in pending.items() if v}
    n = 0
    for sym, rows in pending.items():
        try:
            with open(_spool_path(trade_date, sym), 'a', encoding='utf-8') as f:
                for row in rows:
                    f.write(json.dumps(row, ensure_ascii=False,
                                       separators=(',', ':')) + '\n')
            n += len(rows)
        except Exception as e:
            logger.error("[spool] 写入失败 %s: %s（%d 行丢弃）", sym, e, len(rows))
    return n

def _spool_loop():
    while not _stop.is_set():
        _stop.wait(args.spool_interval)
        td = _current_trade_date()
        n = _spool_flush(td)
        logger.info("[spool] 落盘 %d 行", n)

def _current_trade_date() -> date:
    return datetime.now(TZ).date()
```

启动时检查孤儿 spool：

```python
def check_orphan_spool():
    """前一天的 spool 还在 → 上次收盘 upsert 没成功。告警，不静默删。"""
    if not os.path.isdir(args.spool_dir):
        return
    today = _current_trade_date().isoformat()
    for name in sorted(os.listdir(args.spool_dir)):
        if name < today:
            logger.warning("发现遗留 spool 目录 %s —— 上次收盘可能未成功入库，"
                           "可用 --once-flush --flush-date %s 手工补写", name, name)
```

### 如何验证
```powershell
python replay_session_writer.py --file TR.txt --spool-interval 5
# 等 15 秒后 Ctrl+C
dir spool\*
python -c "import glob;f=sorted(glob.glob('spool/*/*.ndjson'))[0];print(f);print(open(f,encoding='utf-8').read()[:400])"
```

### DoD
- `spool/<今天>/` 下出现多个 `.ndjson`。
- 每行都是合法 JSON，首元素是 `"t"`。
- 落盘后内存缓冲清空（连续两轮日志的行数不累积增长）。
- 手工造一个 `spool/2020-01-01/` 目录后重启，能看到孤儿告警。

**commit**：`feat(replay): S4 spool 缓冲落盘层`

---

## S5 — 盘口采样 + 整张去重

### 要做什么
每 `--book-interval` 秒对每股 `snapshot()`，展开成 `[ts_ms, side, level, price, volume]`，
整张签名与上一张比对，完全相同则**整张丢弃**。

> ❗ side 必须映射成 `'bid'/'ask'`（`session_export` 是从 `l2_order_book_tr` 读的，
> 那张表存的是 `bid`/`ask`；前端也是按这个写的）。`OrderBook` 内部用的 `'B'/'A'`
> **不能直接透传**。`level` 从 1 起，1 = best。

```python
_book_sig: Dict[str, tuple] = {}     # symbol -> 上一张快照签名

def _book_sample_loop(symbols):
    stat_sampled = stat_kept = 0
    while not _stop.is_set():
        t0 = time.monotonic()
        ts = int(time.time() * 1000)
        for sym in symbols:
            bids, asks = _get_book(sym).snapshot()
            if not bids and not asks:
                continue                       # 无锚点，不落
            stat_sampled += 1
            sig = (tuple((p, v) for p, v, _mm in bids),
                   tuple((p, v) for p, v, _mm in asks))
            if _book_sig.get(sym) == sig:
                continue                       # 整张未变，整张丢弃
            _book_sig[sym] = sig
            stat_kept += 1
            for lv, (price, vol, _mm) in enumerate(bids, start=1):
                _buf_append(sym, 'b', [ts, 'bid', lv, price, vol])
            for lv, (price, vol, _mm) in enumerate(asks, start=1):
                _buf_append(sym, 'b', [ts, 'ask', lv, price, vol])
        if stat_sampled and stat_sampled % 5000 < len(symbols):
            logger.info("[book] 采样 %d 张 / 落盘 %d 张 / 去重率 %.1f%%",
                        stat_sampled, stat_kept,
                        100.0 * (1 - stat_kept / stat_sampled))
        _stop.wait(max(0.0, args.book_interval - (time.monotonic() - t0)))
```

### 如何验证
```powershell
python replay_session_writer.py --file TR.txt --spool-interval 10
# 盘中跑 30 分钟，观察去重率日志

python -c "import json,glob,collections; f=sorted(glob.glob('spool/*/*.ndjson'))[0]; rows=[json.loads(l) for l in open(f,encoding='utf-8')]; b=[r for r in rows if r[0]=='b']; print('book行',len(b),'快照张数',len({r[1] for r in b})); print('side取值',{r[2] for r in b}); print('level范围',min(r[3] for r in b),max(r[3] for r in b))"
```

### DoD
- 去重率接近 **90%**（与你之前实测一致）。
- `side` 取值集合恰好是 `{'bid','ask'}`。
- `level` 范围 `1..max_levels`。
- 盘口静止的股票在多轮采样后 book 行数不增长。
- 单股全天 book 行数在 **3~4 万**量级（JANTS.TR 35,489 为参照）。

**commit**：`feat(replay): S5 盘口采样+整张去重`

---

## S6 — L1 采样

### 要做什么
复用 `_sync_one_batch` 已经拉到的 L1，变化才落，组装 `[ts_ms, bid, ask, bid_size, ask_size]`。

> ❗ `bid_size/ask_size` 在 Redis 里**可能不存在**（`l1_quote_writer.py` 已注明"若缺失则为 NULL"）。
> 缺失必须写 `None` → JSON `null`，**不能写 0** —— `0` 会被前端当成真实的"零挂单"。

最省事的做法是让 `_sync_one_batch` 在更新 `OrderBook` 的同时顺手投一条 L1 记录，
避免第二次 `HGETALL`：

```python
_l1_last: Dict[str, tuple] = {}

def _maybe_append_l1(sym: str, l1_raw: dict):
    def _f(k):
        v = l1_raw.get(k)
        try:
            return float(v) if v not in (None, '') else None
        except (ValueError, TypeError):
            return None
    bid, ask = _f('bid'), _f('ask')
    if bid is None and ask is None:
        return
    bsz, asz = _f('bid_size'), _f('ask_size')
    cur = (bid, ask, bsz, asz)
    if _l1_last.get(sym) == cur:
        return                        # 未变不落
    _l1_last[sym] = cur
    _buf_append(sym, 'l', [int(time.time() * 1000), bid, ask, bsz, asz])
```

### 如何验证
```powershell
python -c "import json,glob; f=sorted(glob.glob('spool/*/*.ndjson'))[0]; rows=[json.loads(l) for l in open(f,encoding='utf-8')]; l=[r for r in rows if r[0]=='l']; print('l1行',len(l)); [print(r) for r in l[:5]]"
```

### DoD
- L1 行数 < 采样轮数（证明去重生效）。
- `bid_size/ask_size` 缺失时是 `null`，不是 `0`。
- 每行 arity 恰好 6（tag + 5 个字段）。

**commit**：`feat(replay): S6 L1 变化采样`

---

## S7 — bars 现算（纯函数 + 单测）

### 要做什么
把 `_bars_from_tos` **原样照抄**，`BAR_MS = 60000`。

```python
def _bars_from_tos(trows):
    """从 tos 行现算 1m K线（口径同 ReplayAggregator：ms 分钟界、pv/volume 出 vwap）。
    trows: [(ts_ms, price, size, side), ...] 已按 ts 升序。

    ⚠️ 按【连续段】分组，不是按 key 聚合 —— 输入必须严格 ts 升序，
       否则同一分钟会被切成多根 bar。调用方负责排序。"""
    out, cur = [], None
    for ts, price, size, _side in trows:
        k = (ts // BAR_MS) * BAR_MS
        p, s = float(price), int(size)
        if cur is None or cur["time"] != k:
            if cur:
                out.append(cur)
            cur = {"time": k, "open": p, "high": p, "low": p, "close": p,
                   "volume": 0, "trade_count": 0, "_pv": 0.0}
        cur["high"] = max(cur["high"], p)
        cur["low"]  = min(cur["low"], p)
        cur["close"] = p
        cur["volume"] += s
        cur["trade_count"] += 1
        cur["_pv"] += p * s
    if cur:
        out.append(cur)
    for b in out:
        pv = b.pop("_pv")
        v  = b["volume"]
        b["vwap"] = (pv / v) if v else None
    return out
```

新建 `tests/test_replay_bars.py`：

```python
import importlib.util, sys, types, pathlib

# 主程序在模块级 parse_args，import 前先伪造 argv
sys.argv = ['replay_session_writer.py', '--file', 'TR.txt', '--dry-run']
spec = importlib.util.spec_from_file_location(
    'rsw', pathlib.Path(__file__).resolve().parents[1] / 'replay_session_writer.py')
rsw = importlib.util.module_from_spec(spec)
spec.loader.exec_module(rsw)

def test_single_minute():
    rows = [(60000, 10.0, 100, 'B'), (60500, 11.0, 100, 'S'), (60900, 9.0, 200, 'B')]
    bars = rsw._bars_from_tos(rows)
    assert len(bars) == 1
    b = bars[0]
    assert (b['time'], b['open'], b['high'], b['low'], b['close']) == (60000, 10.0, 11.0, 9.0, 9.0)
    assert b['volume'] == 400 and b['trade_count'] == 3
    assert abs(b['vwap'] - (10*100 + 11*100 + 9*200) / 400) < 1e-9

def test_minute_boundary_and_gap():
    rows = [(0, 10.0, 1, 'B'), (59_999, 12.0, 1, 'B'), (180_000, 13.0, 1, 'B')]
    bars = rsw._bars_from_tos(rows)
    assert [b['time'] for b in bars] == [0, 180_000]      # 空分钟不补

def test_key_order_and_fields():
    bars = rsw._bars_from_tos([(0, 10.0, 1, 'B')])
    assert list(bars[0].keys()) == ['time', 'open', 'high', 'low', 'close',
                                    'volume', 'trade_count', 'vwap']
    assert '_pv' not in bars[0]

def test_unsorted_input_must_be_sorted_first():
    """乱序会把一分钟切成多根 —— 这是必须先排序的证明。"""
    rows = [(0, 10.0, 1, 'B'), (120_000, 12.0, 1, 'B'), (30_000, 11.0, 1, 'B')]
    assert len(rsw._bars_from_tos(rows)) == 3                       # 坏结果
    assert len(rsw._bars_from_tos(sorted(rows, key=lambda r: r[0]))) == 2   # 好结果
```

### 如何验证
```powershell
python -m pytest tests/test_replay_bars.py -v
```

### DoD
- 4 个测试全绿。
- `test_unsorted_input_must_be_sorted_first` 明确固定住"调用前必须排序"这条契约。
- bars 字段序恰好 `time/open/high/low/close/volume/trade_count/vwap`，无 `_pv` 泄漏。

**commit**：`feat(replay): S7 bars 现算+单测`

---

## S8 — flush 组装 + gzip + upsert

### 要做什么
读 spool → 按 tag 拆分 → **tos 排序** → 现算 bars → 组装 payload → gzip → upsert。

> ❗ payload 键序必须与 `session_export` 一致：
> `symbol / day / first_ms / last_ms / tos / l1 / book / bars`。
> payload 内部**没有** `v`/`version` 键（那是将来 v2 列式格式才有的），版本信息只在表的 `version` 列。

```python
UPSERT_SQL = f"""
INSERT INTO {args.table}
    (trade_date, symbol, first_ms, last_ms, tos_count, book_count, bar_count,
     payload, bytes, version, updated_at)
VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,NOW())
ON CONFLICT (trade_date, symbol) DO UPDATE SET
    first_ms   = EXCLUDED.first_ms,
    last_ms    = EXCLUDED.last_ms,
    tos_count  = EXCLUDED.tos_count,
    book_count = EXCLUDED.book_count,
    bar_count  = EXCLUDED.bar_count,
    payload    = EXCLUDED.payload,
    bytes      = EXCLUDED.bytes,
    version    = EXCLUDED.version,
    updated_at = NOW()
"""

def _read_spool(path):
    tos, l1, book = [], [], []
    with open(path, 'r', encoding='utf-8') as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                r = json.loads(line)
            except ValueError:
                continue                       # 半行（崩溃残留）跳过
            tag = r[0]
            if   tag == 't': tos.append(r[1:])
            elif tag == 'b': book.append(r[1:])
            elif tag == 'l': l1.append(r[1:])
    return tos, l1, book

def build_payload(sym: str, trade_date: date, path: str):
    """返回 (payload_gz, meta) 或 None（无成交则不建行）。"""
    tos, l1, book = _read_spool(path)
    if not tos:
        return None                            # 没有成交 = 不可回放，不占一行
    tos.sort(key=lambda r: r[0])               # ❗ _bars_from_tos 的前提
    bars = _bars_from_tos([(r[0], r[1], r[2], r[3]) for r in tos])
    payload = {
        "symbol":   sym,
        "day":      trade_date.isoformat(),
        "first_ms": tos[0][0],
        "last_ms":  tos[-1][0],
        "tos":      tos,
        "l1":       l1,
        "book":     book,
        "bars":     bars,
    }
    raw = json.dumps(payload, ensure_ascii=False, separators=(',', ':'))
    gz  = gzip.compress(raw.encode('utf-8'), compresslevel=6)
    meta = {
        'first_ms':   payload['first_ms'],
        'last_ms':    payload['last_ms'],
        'tos_count':  len(tos),
        'book_count': len({r[0] for r in book}),   # 去重后【快照张数】，不是展开行数
        'bar_count':  len(bars),
        'bytes':      len(gz),
    }
    return gz, meta

def flush_day(trade_date: date, symbols=None) -> tuple:
    """逐股组装并 upsert。单股失败只记日志，不中断整批；成功才删 spool。"""
    d = os.path.join(args.spool_dir, trade_date.isoformat())
    if not os.path.isdir(d):
        logger.warning("无 spool 目录: %s", d)
        return 0, 0
    _spool_flush(trade_date)                  # 先把内存剩余写盘
    conn = get_db_conn()
    ok = fail = 0
    files = sorted(f for f in os.listdir(d) if f.endswith('.ndjson'))
    for i, name in enumerate(files, 1):
        sym  = name[:-len('.ndjson')]
        path = os.path.join(d, name)
        try:
            built = build_payload(sym, trade_date, path)
            if built is None:
                logger.info("[flush] %s 无成交，跳过", sym)
                continue
            gz, meta = built
            if args.dry_run:
                logger.info("[flush][dry] %s bytes=%d %s", sym, meta['bytes'], meta)
                ok += 1
                continue
            with conn.cursor() as cur:
                cur.execute(UPSERT_SQL, (
                    trade_date, sym, meta['first_ms'], meta['last_ms'],
                    meta['tos_count'], meta['book_count'], meta['bar_count'],
                    psycopg2.Binary(gz), meta['bytes'], 1))
            if i % 50 == 0:
                conn.commit()                 # 分批提交
            ok += 1
            os.remove(path)                   # upsert 成功才删
        except Exception as e:
            conn.rollback()
            fail += 1
            logger.error("[flush] %s 失败: %s", sym, e)
    if not args.dry_run:
        conn.commit()
    logger.info("[flush] %s 完成: 成功 %d / 失败 %d", trade_date, ok, fail)
    return ok, fail
```

### 如何验证
```powershell
# 先积累一段数据（盘中跑 10 分钟即可）
python replay_session_writer.py --file TR.txt

# 手工 flush（先 dry-run 看体积）
python replay_session_writer.py --file TR.txt --once-flush --dry-run
python replay_session_writer.py --file TR.txt --once-flush

# 查表
python -c "import psycopg2,os; c=psycopg2.connect(host='localhost',dbname='ppro8_market_data',user='postgres',password=os.getenv('DB_PASSWORD','postgres')); cur=c.cursor(); cur.execute('SELECT trade_date,count(*),sum(bytes),max(bytes) FROM market_data.replay_session GROUP BY 1'); print(cur.fetchall()); cur.execute('SELECT symbol,tos_count,book_count,bar_count,bytes FROM market_data.replay_session ORDER BY tos_count DESC LIMIT 5'); [print(r) for r in cur.fetchall()]"

# round-trip：读回解压，检查结构
python -c "import psycopg2,gzip,json,os; c=psycopg2.connect(host='localhost',dbname='ppro8_market_data',user='postgres',password=os.getenv('DB_PASSWORD','postgres')); cur=c.cursor(); cur.execute('SELECT symbol,payload FROM market_data.replay_session ORDER BY tos_count DESC LIMIT 1'); sym,pl=cur.fetchone(); d=json.loads(gzip.decompress(bytes(pl))); print(sym, list(d.keys())); print('tos',len(d['tos']),d['tos'][0]); print('book',len(d['book']),d['book'][0]); print('bars',len(d['bars']),d['bars'][0])"
```

### DoD
- 表里出现当天的行，`bytes` 非 0。
- 解压后顶层键序恰好 `['symbol','day','first_ms','last_ms','tos','l1','book','bars']`。
- `tos[0]` arity 4 且 side ∈ `{B,S}`；`book[0]` arity 5 且 side ∈ `{bid,ask}`。
- `bars[0]` 的键序是那 8 个。
- `first_ms == tos[0][0]` 且 `last_ms == tos[-1][0]`。
- 连跑两次 `--once-flush`，行数不变（是 UPDATE 不是新增）。
- 成功入库的股票，其 spool 文件已删除。
- 无成交的股票**不在表里**。

**commit**：`feat(replay): S8 payload组装+gzip+upsert`

---

## S9 — 收盘自动触发

### 要做什么
`--session-end HH:MM`（市场本地时区）到点自动 flush；SIGTERM 兜底 flush；
`--once-flush [--flush-date YYYY-MM-DD]` 手工补写。

```python
def _session_end_dt(trade_date: date) -> datetime:
    hh, mm = (int(x) for x in args.session_end.split(':'))
    return datetime.combine(trade_date, datetime.min.time(),
                            tzinfo=TZ).replace(hour=hh, minute=mm)

def _scheduler_loop():
    """到点 flush；同一交易日只 flush 一次；跨日自动重置。"""
    flushed: set = set()
    while not _stop.is_set():
        _stop.wait(20.0)
        now = datetime.now(TZ)
        td  = now.date()
        if td not in flushed and now >= _session_end_dt(td):
            logger.info("到达收盘时刻 %s，开始 flush", args.session_end)
            flush_day(td)
            flushed.add(td)
            _book_sig.clear(); _l1_last.clear()      # 跨日状态重置
```

`main()` 的收尾（SIGTERM / Ctrl+C 兜底）：

```python
    # ...启动各线程后
    _stop.wait()
    logger.info("退出中，flush 当日数据...")
    try:
        flush_day(_current_trade_date())
    except Exception as e:
        logger.error("退出 flush 失败: %s（spool 已保留，可用 --once-flush 补写）", e)
```

`--once-flush` 分支要在启动线程**之前**短路掉：

```python
    if args.once_flush:
        td = (date.fromisoformat(args.flush_date) if args.flush_date
              else _current_trade_date())
        flush_day(td)
        return
```

### 如何验证
```powershell
# 把 session-end 设成 2 分钟后，观察自动 flush
python replay_session_writer.py --file TR.txt --session-end 14:32

# SIGTERM 兜底：跑起来后 Ctrl+C，看退出日志里有 flush
python replay_session_writer.py --file TR.txt

# 补写指定日期
python replay_session_writer.py --file TR.txt --once-flush --flush-date 2026-08-07
```

### DoD
- 到点自动 flush，日志有"到达收盘时刻"。
- flush 后继续运行不重复 flush 同一天。
- Ctrl+C 退出时执行了 flush，spool 被清空、表里有数据。
- flush 抛异常时 spool **保留**（不能丢数据）。
- `--once-flush --flush-date` 能补写历史 spool。

**commit**：`feat(replay): S9 收盘自动触发+退出兜底`

---

## S10 — 对照验证（关键验收）

### 要做什么
新建 `_compare_replay_payload.py`：把本程序产出的 payload 与 tr_replay 侧
`build_day()` 的 `.json.gz` 逐项比对。容忍采样时刻带来的行数差，
但**结构、字段名、side 取值、level 编号、bars 口径必须一致**。

```python
"""_compare_replay_payload.py — 校验 replay_session 的 payload 与 session_export 同构。

用法:
  python _compare_replay_payload.py --date 2026-08-07 --symbol JANTS.TR \
      [--file path/to/JANTS.TR.json.gz]
"""
EXPECT_TOP  = ['symbol', 'day', 'first_ms', 'last_ms', 'tos', 'l1', 'book', 'bars']
EXPECT_BAR  = ['time', 'open', 'high', 'low', 'close', 'volume', 'trade_count', 'vwap']

def check(d, label):
    errs = []
    if list(d.keys()) != EXPECT_TOP:
        errs.append(f"顶层键序不符: {list(d.keys())}")
    if d['tos']:
        if len(d['tos'][0]) != 4:
            errs.append(f"tos arity={len(d['tos'][0])} 应为 4")
        bad = {r[3] for r in d['tos']} - {'B', 'S', ''}
        if bad:
            errs.append(f"tos side 异常取值: {bad}")
        ts = [r[0] for r in d['tos']]
        if ts != sorted(ts):
            errs.append("tos 未按 ts 升序 —— bars 会被切碎")
        if d['first_ms'] != ts[0] or d['last_ms'] != ts[-1]:
            errs.append("first_ms/last_ms 与 tos 首尾不一致")
    if d['book']:
        if len(d['book'][0]) != 5:
            errs.append(f"book arity={len(d['book'][0])} 应为 5")
        bad = {r[1] for r in d['book']} - {'bid', 'ask'}
        if bad:
            errs.append(f"book side 异常取值: {bad}（必须是 bid/ask）")
        if min(r[2] for r in d['book']) != 1:
            errs.append("book level 未从 1 开始")
    if d['bars'] and list(d['bars'][0].keys()) != EXPECT_BAR:
        errs.append(f"bars 键序不符: {list(d['bars'][0].keys())}")
    for b in d['bars']:
        if b['volume'] and b['vwap'] is None:
            errs.append(f"bar {b['time']} volume>0 但 vwap 为 None")
        if b['time'] % 60000 != 0:
            errs.append(f"bar time {b['time']} 未对齐分钟界")
    print(f"[{label}] {'结构一致 ✓' if not errs else '发现 %d 个问题' % len(errs)}")
    for e in errs:
        print("  ✗", e)
    return not errs
```

有 `.json.gz` 文件时额外做交叉比对：顶层键序相同、bars 分钟界集合高度重合、
同一分钟的 `o/h/l/c` 差异在 tick 级以内。

### 如何验证
```powershell
python _compare_replay_payload.py --date 2026-08-07 --symbol JANTS.TR
python _compare_replay_payload.py --date 2026-08-07 --symbol JANTS.TR --file "path\to\JANTS.TR.json.gz"
```

### DoD
- 表里产出的 payload 输出 `结构一致 ✓`。
- 有文件对照时，两侧顶层键序相同、bars 分钟界高度重合。
- 拿 tr_replay 现有的读取路径打开这一天，前端回放表现与文件版无差异。

**commit**：`test(replay): S10 payload 同构对照脚本`

---

## S11 — 运维接线

### 要做什么

**1) `dashboard.py`** —— 在 `PROCESS_GROUPS["入库程序"]` 里加一条（此步唯一的既有文件改动）：

```python
    ("回放会话采集", ["python", "replay_session_writer.py", "--file"], True),
```

**2) 监控 SQL**（写进本文档附录，日常巡检用）：

```sql
-- 每天覆盖情况
SELECT trade_date, count(*) AS symbols,
       pg_size_pretty(sum(bytes)::bigint) AS total,
       pg_size_pretty(max(bytes)::bigint) AS max_one
FROM market_data.replay_session
GROUP BY 1 ORDER BY 1 DESC LIMIT 10;

-- 某日最活跃（列表查询本体，注意：绝不 SELECT *）
SELECT symbol, first_ms, last_ms, tos_count, book_count, bar_count, bytes
FROM market_data.replay_session
WHERE trade_date = '2026-08-07'
ORDER BY tos_count DESC LIMIT 20;

-- 异常行：体积过小 / bars 过少
SELECT symbol, tos_count, bar_count, bytes
FROM market_data.replay_session
WHERE trade_date = '2026-08-07' AND (bytes < 10000 OR bar_count < 30)
ORDER BY bytes;
```

```powershell
# spool 残留检查（收盘后应为空）
dir spool
```

### 如何验证
```powershell
streamlit run dashboard.py
# 在"入库程序"里启停"回放会话采集"，看日志窗口有输出
```

### DoD
- dashboard 里能启停该进程，`--file` 参数按侧边栏选择传入。
- 三条监控 SQL 都能跑出结果。
- 收盘 flush 成功后 `spool/` 下当日目录为空。
- 列表查询 `EXPLAIN` 显示走 `idx_replay_session_date`，不读 `payload`。

**commit**：`feat(replay): S11 dashboard接线+监控SQL`

---

## 3. 合并

```powershell
python -m pytest tests/test_replay_bars.py -v
python _compare_replay_payload.py --date <某完整交易日> --symbol <活跃股>
git log --oneline feat/replay-session-writer     # 应有 S1~S11 共 11 个提交
git push -u origin feat/replay-session-writer
```

---

## 附录 A：参数速查

| 参数 | 默认 | 说明 |
|---|---|---|
| `--file` | 必填 | 白名单，如 `TR.txt` |
| `--tz` | `Europe/Istanbul` | 市场本地时区，决定 `trade_date` |
| `--session-end` | `18:15` | 收盘 flush 时刻（本地） |
| `--sync-interval` | `0.5` | Redis → OrderBook 同步间隔 |
| `--book-interval` | `1.0` | 盘口快照采样间隔 |
| `--tos-interval` | `0.3` | TOS stream 轮询间隔 |
| `--spool-interval` | `30.0` | 内存缓冲落 spool 间隔 |
| `--max-levels` | `10` | 每侧档数 |
| `--spool-dir` | `spool` | spool 根目录 |
| `--once-flush` | off | 只 flush 一次后退出 |
| `--flush-date` | 当天 | 配合 `--once-flush` |
| `--dry-run` | off | 不建表不写库 |

## 附录 B：三条不能违反的纪律

1. **只读 Redis，绝不向 PPro8 发订阅命令。** `tos_trades_writer.py` 文件头记录了
   上一版直连导致 hub 断流 65 分钟的事故。
2. **三个 side 取值不能混**：`tos` → `'B'/'S'`；`book` → `'bid'/'ask'`；
   `OrderBook` 内部 → `'B'/'A'`（不可透传）。
3. **`_bars_from_tos` 调用前必须排序**。它按连续段分组，乱序输入会把一分钟切成多根。

## 附录 C：已知遗留

- 复制来的 `OrderBook` 会随时间与 `l2_orderbook_writer.py` 漂移，S2 的对照验证是唯一防线，
  建议纳入日常巡检。
- 表结构严格按原 DDL，没有 `l1_count` 列 —— 列表查询看不到 L1 规模。
  需要时是一行 `ALTER TABLE ... ADD COLUMN l1_count INTEGER NOT NULL DEFAULT 0`。
- tr_replay 侧 `/api/replay/session` 的"先查表"分支不在本次范围。
  payload 严格对齐的意义就是那边只需加一个分支，不需要理解格式。
- 硬崩溃最多丢 `--spool-interval`（30 秒）的数据。要更严就把它调小，
  代价是 spool 的 open 次数上升。
