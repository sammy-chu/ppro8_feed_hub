# MES\U26.CM 实时 K 线独立程序 — 开发步骤 (MVP)

> 目标：一个**完全独立的单进程程序**（不与 `ppro8_feed_hub.py` 同时运行），直连 PPro8
> 只订阅 `MES\U26.CM`，自行合成多周期 K 线、计算各项指标、落独立库，并用 Web 页面
> 实时展示 K 线（含指标叠加 + 盘口 + 逐笔）。

## 开发原则
- **MVP**：每步只做一个最小可用功能，能验证即提交。
- **小步快跑**：一次只实现一个功能点。
- **善用 Git**：每个功能从干净状态开始 (`git status` 干净)；失败果断 `git reset --hard` 回到上一个提交重来。
- 每步都含：要做什么 / 如何验证 / DoD（完成定义）。

## 技术选型
- 后端：Python + FastAPI + uvicorn；直连 PPro8 复用仓库现有 `ppro8_client.py`。
- 存储：PostgreSQL 独立表 `market_data.mes_minute_bars`（1m 基准，高周期重采样派生）。
- 前端：**KLineChart**（内置 MA/EMA/BOLL/MACD/RSI/VOL/ATR，多周期、指标叠加开箱即用）。
- 实时：进程内 WebSocket 直推（forming bar + 收盘 bar + 盘口 + 逐笔），不依赖 Redis。

## 前置条件
- Python 3.10+；`pip install fastapi "uvicorn[standard]" psycopg2-binary requests`
- PPro8 客户端已开启 API：`PPro8.exe -pproapi_port=8080`
- 可访问 PostgreSQL（默认 `ppro8_market_data` 库，`market_data` schema）
- **确认 `ppro8_feed_hub.py` 未运行**（避免与本程序抢占 PPro8 订阅）

## 目录结构（最终形态）
```text
mes_live/
├── __init__.py
├── config.py            # 配置 + 环境变量
├── symbols.py           # 符号安全化 (MES\U26.CM <-> MES_U26.CM)
├── db.py                # 连接 + 建表 + 分区
├── setup_db.py          # 一次性建表脚本
├── feed.py              # PPro8 订阅 + UDP 解析 (TOS/L1/L2)
├── events.py            # Tick/Quote/BookDelta 事件模型
├── aggregator.py        # 1m 聚合 + forming bar (market_time 对齐)
├── store.py             # 落库 + 重启恢复
├── resample.py          # 1m -> 5m/15m/30m/1h 重采样
├── orderbook.py         # 内存订单簿
├── server.py            # FastAPI: REST + WebSocket + 静态托管
├── bridge.py            # 线程 -> asyncio 事件桥
├── app.py               # 统一入口 (启动订阅+聚合+落库+Web)
└── static/
    └── index.html       # KLineChart 前端页面
```

## 安全提示
本程序会启动本地 Web 服务，**默认绑定 `127.0.0.1` 且无鉴权，仅供本机访问**。
若需暴露到局域网/公网，必须自行补充鉴权与访问控制。

---

## 阶段 0：初始化目录与 Git 基线

### 要做什么
创建 `mes_live/` 目录与空 `__init__.py`，确保工作区干净后作为起点。

```bash
mkdir mes_live mes_live/static
ni mes_live/__init__.py   # PowerShell 新建空文件；bash 用 touch
```

### 如何验证
```bash
git status
```
能看到 `mes_live/` 为未跟踪目录。

### DoD
- [ ] 目录结构建立。
- [ ] Git 提交：`git add mes_live && git commit -m "chore(mes): init mes_live scaffold"`

---

## 阶段 1：配置 + 符号安全化

### 要做什么
`mes_live/config.py`：集中配置。

```python
# mes_live/config.py
import os

# PPro8
PPRO8_HOST = os.getenv("PPRO8_HOST", "127.0.0.1")
PPRO8_PORT = int(os.getenv("PPRO8_PORT", "8080"))

# 订阅目标（唯一合约）
SYMBOL = os.getenv("MES_SYMBOL", "MES\\U26.CM")

# 本地 UDP 端口（本进程独占，避免与 hub 的 7000/7100 冲突）
UDP_TOS_PORT = int(os.getenv("MES_UDP_TOS", "7500"))
UDP_L2L1_PORT = int(os.getenv("MES_UDP_L2L1", "7600"))

# 数据库
DB_CONFIG = {
    "host": os.getenv("DB_HOST", "192.168.31.177"),
    "port": int(os.getenv("DB_PORT", "5432")),
    "dbname": os.getenv("DB_NAME", "ppro8_market_data"),
    "user": os.getenv("DB_USER", "postgres"),
    "password": os.getenv("DB_PASSWORD", "postgres"),
    "connect_timeout": 10,
}
BAR_TABLE = os.getenv("MES_BAR_TABLE", "market_data.mes_minute_bars")

# K 线
BAR_SECS = 60          # 1m 基准
GRACE_SECS = 5.0       # 关账容忍窗口
TIMEFRAMES = {"1m": 60, "5m": 300, "15m": 900, "30m": 1800, "1h": 3600}

# Web
WEB_HOST = os.getenv("MES_WEB_HOST", "127.0.0.1")  # 仅本机
WEB_PORT = int(os.getenv("MES_WEB_PORT", "8770"))

# 内存保留 bar 数
MAX_BARS_IN_MEM = 5000
```

`mes_live/symbols.py`：安全化。

```python
# mes_live/symbols.py
def safe_symbol(sym: str) -> str:
    """MES\\U26.CM -> MES_U26.CM，用于 URL / key / 文件名"""
    return sym.replace("\\", "_").replace("/", "_")

def to_raw(safe: str, ref: str) -> str:
    """给定安全形式，若与参考合约匹配则还原成原始形式"""
    from mes_live.config import SYMBOL
    return SYMBOL if safe == safe_symbol(SYMBOL) else safe
```

### 如何验证
```bash
python -c "from mes_live.symbols import safe_symbol; from mes_live.config import SYMBOL; print(SYMBOL, '->', safe_symbol(SYMBOL))"
```
期望输出：`MES\U26.CM -> MES_U26.CM`

### DoD
- [ ] 配置可导入，符号双向转换正确。
- [ ] Git 提交：`git commit -am "feat(mes): config and symbol sanitization"`

---

## 阶段 2：数据库连接 + 独立表建表

### 要做什么
`mes_live/db.py`：连接与建表。

```python
# mes_live/db.py
import logging
import psycopg2
from mes_live.config import DB_CONFIG, BAR_TABLE

logger = logging.getLogger("mes.db")

def connect():
    conn = psycopg2.connect(**DB_CONFIG)
    conn.autocommit = False
    return conn

def _split(table):
    return table.split(".", 1) if "." in table else ("public", table)

BAR_COLUMNS_SQL = """
    symbol      TEXT          NOT NULL,
    trade_date  DATE          NOT NULL,
    bar_time    TIMESTAMP     NOT NULL,
    open        NUMERIC(18,6),
    high        NUMERIC(18,6),
    low         NUMERIC(18,6),
    close       NUMERIC(18,6),
    volume      BIGINT        DEFAULT 0,
    trade_count INTEGER       DEFAULT 0,
    vwap        NUMERIC(18,6),
    synthetic   BOOLEAN       DEFAULT FALSE,
    created_at  TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    PRIMARY KEY (symbol, trade_date, bar_time)
"""

def ensure_tables(conn):
    schema, name = _split(BAR_TABLE)
    with conn.cursor() as cur:
        cur.execute(f'CREATE SCHEMA IF NOT EXISTS "{schema}"')
        cur.execute(f'CREATE TABLE IF NOT EXISTS "{schema}"."{name}" ({BAR_COLUMNS_SQL})')
        cur.execute(
            f'CREATE INDEX IF NOT EXISTS idx_mes_bars_symbol_time '
            f'ON "{schema}"."{name}" (symbol, bar_time)'
        )
    conn.commit()
    logger.info("表已就绪: %s", BAR_TABLE)
```

`mes_live/setup_db.py`：

```python
# mes_live/setup_db.py
import logging
from mes_live.db import connect, ensure_tables

logging.basicConfig(level=logging.INFO)
if __name__ == "__main__":
    conn = connect()
    ensure_tables(conn)
    conn.close()
    print("OK: mes_minute_bars ready")
```

### 如何验证
```bash
python -m mes_live.setup_db
# 再连库检查
psql -h <host> -U postgres -d ppro8_market_data -c "\d market_data.mes_minute_bars"
```
期望：表存在，含主键与 `idx_mes_bars_symbol_time`。

### DoD
- [ ] 建表脚本幂等（重复运行不报错）。
- [ ] Git 提交：`git commit -am "feat(mes): db connection and mes_minute_bars table"`

---

## 阶段 3：PPro8 订阅 + UDP 解析

### 要做什么
`mes_live/events.py`：事件模型。

```python
# mes_live/events.py
from dataclasses import dataclass
from typing import Optional

@dataclass
class Tick:
    symbol: str; ts: float; price: float; size: int
    market_time: str; condition: str; tick: str; mmid: str; side: str
    bid: float = 0.0; ask: float = 0.0

@dataclass
class Quote:
    symbol: str; bid: Optional[float]; ask: Optional[float]; last: Optional[float]

@dataclass
class BookDelta:
    symbol: str; side: str; mmid: str; price: float; volume: int; seq: int
```

`mes_live/feed.py`：订阅 + 解析（口径移植自 `ppro8_feed_hub._on_tos` / `_on_l2_l1`，**严格丢弃 `Type!=0`**）。

```python
# mes_live/feed.py
import time, logging, threading
from ppro8_client import PPro8Client
from ppro8_models import FeedType, OutputStatus, RegisterRequest, SetOutputRequest
from mes_live.config import PPRO8_HOST, PPRO8_PORT, SYMBOL, UDP_TOS_PORT, UDP_L2L1_PORT
from mes_live.events import Tick, Quote, BookDelta

logger = logging.getLogger("mes.feed")

class Feed:
    def __init__(self, on_tick, on_quote, on_book):
        self.client = PPro8Client(host=PPRO8_HOST, port=PPRO8_PORT)
        self.on_tick, self.on_quote, self.on_book = on_tick, on_quote, on_book
        self._l1 = {"bid": 0.0, "ask": 0.0}

    def start(self):
        self.client.start_udp_listener(UDP_TOS_PORT, self._parse_tos)
        self.client.start_udp_listener(UDP_L2L1_PORT, self._parse_l2l1)
        # TOS
        self.client.register_feed(RegisterRequest(symbol=SYMBOL, feedtype=FeedType.TOS, region=None))
        self.client.set_output(SetOutputRequest(symbol=SYMBOL, feedtype=FeedType.TOS,
                               output=UDP_TOS_PORT, status=OutputStatus.ON, region=None))
        # L2 + L1
        for ft in (FeedType.L2, FeedType.L1):
            self.client.register_feed(RegisterRequest(symbol=SYMBOL, feedtype=ft, region=None))
            self.client.set_output(SetOutputRequest(symbol=SYMBOL, feedtype=ft,
                                   output=UDP_L2L1_PORT, status=OutputStatus.ON, region=None))
        logger.info("已订阅 %s (TOS:%d, L2L1:%d)", SYMBOL, UDP_TOS_PORT, UDP_L2L1_PORT)

    def stop(self):
        self.client.close()

    def _parse_tos(self, raw_text: str):
        for line in raw_text.strip().split("\n"):
            if ",Message=TOS" not in line:
                continue
            try:
                p = dict(kv.split("=", 1) for kv in line.split(",") if "=" in kv)
                price = float(p.get("Price", 0) or 0)
                if price <= 0:
                    continue
                if int(p.get("Type", 0) or 0) != 0:   # 丢弃快照回放
                    continue
                self.on_tick(Tick(
                    symbol=p.get("Symbol", "").strip(), ts=time.time(), price=price,
                    size=int(float(p.get("Size", 0) or 0)),
                    market_time=p.get("MarketTime", "").strip(),
                    condition=p.get("Condition", "").strip(),
                    tick=p.get("Tick", "").strip(),
                    mmid=(p.get("MmId") or p.get("Mmid") or "").strip(),
                    side=p.get("Side", "").strip(),
                    bid=self._l1["bid"], ask=self._l1["ask"],
                ))
            except Exception:
                pass

    def _parse_l2l1(self, raw_text: str):
        for line in raw_text.strip().split("\n"):
            line = line.strip()
            if not line or ",Message=L" not in line:
                continue
            try:
                p = dict(kv.split("=", 1) for kv in line.split(",") if "=" in kv)
            except Exception:
                continue
            msg, sym = p.get("Message", ""), p.get("Symbol", "")
            if not sym:
                continue
            if msg == "L2":
                try:
                    self.on_book(BookDelta(sym, p["Side"], p["Mmid"], float(p["Price"]),
                                           int(p["Volume"]), int(p["SequenceNumber"])))
                except (KeyError, ValueError):
                    pass
            elif msg in ("L1", "L1DB"):
                def fp(k):
                    v = p.get(k)
                    try: return float(v) if v else None
                    except Exception: return None
                bid = fp("BidPrice") or fp("Bid")
                ask = fp("AskPrice") or fp("Ask")
                last = fp("LastPrice") or fp("Last")
                if bid is not None: self._l1["bid"] = bid
                if ask is not None: self._l1["ask"] = ask
                if bid is not None or ask is not None or last is not None:
                    self.on_quote(Quote(sym, bid, ask, last))
```

### 如何验证
临时脚本 `mes_live/_probe_feed.py`（验证后删除）：
```python
from mes_live.feed import Feed
import time
Feed(
    on_tick=lambda t: print("TICK", t.price, t.size, t.market_time),
    on_quote=lambda q: print("QUOTE", q.bid, q.ask, q.last),
    on_book=lambda b: print("BOOK", b.side, b.price, b.volume),
).start()
time.sleep(30)
```
```bash
python -m mes_live._probe_feed
```
期望：控制台实时打印 TICK/QUOTE/BOOK（盘中时段）。

### DoD
- [ ] 能收到并解析实时行情，`Type!=0` 被过滤。
- [ ] 删除临时探针脚本。
- [ ] Git 提交：`git commit -am "feat(mes): ppro8 subscription and udp parsing"`

---

## 阶段 4：1m 聚合器 + forming bar（market_time 对齐）

### 要做什么
`mes_live/aggregator.py`：口径移植自 `cm_market_recorder`（market_time 分钟对齐 + 时区偏移 + synthetic 平盘），并额外维护"当前 forming bar"。

```python
# mes_live/aggregator.py
import time, threading, logging
from datetime import datetime
from collections import deque, defaultdict
from mes_live.config import BAR_SECS, GRACE_SECS, MAX_BARS_IN_MEM

logger = logging.getLogger("mes.agg")

def _mt_to_secs(mt: str) -> float:
    if not mt: return -1.0
    try:
        head, *frac = mt.split(".")
        h, m, s = (int(x) for x in head.split(":")[:3])
        return h*3600 + m*60 + s + (float("0." + frac[0]) if frac else 0.0)
    except Exception:
        return -1.0

class Aggregator:
    """1m 基准聚合。closed bar 追加到 self.bars；forming bar 在 self.forming。"""
    def __init__(self, on_closed=None, on_forming=None):
        self.bars = deque(maxlen=MAX_BARS_IN_MEM)   # 已收盘 1m bar
        self.forming = None                          # 当前形成中的 bar dict
        self._lock = threading.Lock()
        self._tz_off = None
        self._cur_start = None      # 当前 forming 的 market_time 分钟边界
        self._acc = []              # 当前分钟成交 [(mt, price, size)]
        self._last_close = None
        self.on_closed, self.on_forming = on_closed, on_forming

    def _align(self, sec): return sec - (sec % BAR_SECS)

    def _mt_bar_to_ts(self, mt_bar, ref_ts):
        if self._tz_off is None:
            return ref_ts - (ref_ts % BAR_SECS)
        ref = datetime.fromtimestamp(ref_ts)
        day = (mt_bar + self._tz_off) % 86400
        return ref.replace(hour=int(day//3600), minute=int(day%3600//60),
                           second=int(day%60), microsecond=0).timestamp()

    def add_tick(self, tick):
        mt = _mt_to_secs(tick.market_time)
        now = time.time()
        with self._lock:
            if self._tz_off is None and mt >= 0:
                ld = datetime.fromtimestamp(tick.ts)
                raw = (ld.hour*3600+ld.minute*60+ld.second) - mt
                self._tz_off = round(raw/3600*2)/2*3600
                logger.info("时区偏移=%.0fs", self._tz_off)
            if mt < 0:
                return
            bs = self._align(mt)
            if self._cur_start is None:
                self._cur_start = bs
            if bs > self._cur_start:
                self._close_bar(self._cur_start, now)
                # synthetic 补齐中间空缺分钟
                t = self._cur_start + BAR_SECS
                while t < bs:
                    self._emit_synth(t, now)
                    t += BAR_SECS
                self._cur_start = bs
                self._acc = []
            self._acc.append((mt, tick.price, tick.size))
            self._update_forming(now)

    def _build(self, start, trades, synth, ref_ts):
        if synth:
            c = self._last_close
            return {"t": start, "o": c, "h": c, "l": c, "c": c,
                    "vol": 0, "trades": 0, "vwap": None, "synthetic": True, "_ref": ref_ts}
        trades = sorted(trades, key=lambda x: x[0])
        prices = [p for _, p, _ in trades]; vol = sum(s for _, _, s in trades)
        vwap = sum(p*s for _, p, s in trades)/vol if vol else prices[0]
        return {"t": start, "o": prices[0], "h": max(prices), "l": min(prices),
                "c": prices[-1], "vol": vol, "trades": len(trades),
                "vwap": round(vwap, 6), "synthetic": False, "_ref": ref_ts}

    def _update_forming(self, ref_ts):
        self.forming = self._build(self._cur_start, self._acc, False, ref_ts)
        if self.on_forming: self.on_forming(self._public(self.forming))

    def _close_bar(self, start, ref_ts):
        bar = self._build(start, self._acc, False, ref_ts)
        self._last_close = bar["c"]
        self.bars.append(bar)
        if self.on_closed: self.on_closed(self._public(bar))

    def _emit_synth(self, start, ref_ts):
        if self._last_close is None: return
        bar = self._build(start, [], True, ref_ts)
        self.bars.append(bar)
        if self.on_closed: self.on_closed(self._public(bar))

    def _public(self, b):
        ts = self._mt_bar_to_ts(b["t"], b["_ref"])
        return {"time": int(ts), "open": b["o"], "high": b["h"], "low": b["l"],
                "close": b["c"], "volume": b["vol"], "trade_count": b["trades"],
                "vwap": b["vwap"], "synthetic": b["synthetic"]}
```
> 说明：`_close_bar` 由后续接入的 grace 定时器在无新 tick 时也能触发关账（阶段 12 整合时用后台线程按 `GRACE_SECS` 兜底调用 `add_tick` 之外的 flush）。MVP 先做"跨分钟由新 tick 触发关账"。

### 如何验证
临时脚本喂构造 tick：
```python
from mes_live.aggregator import Aggregator
from mes_live.events import Tick
agg = Aggregator(on_closed=lambda b: print("CLOSED", b), on_forming=lambda b: print("FORM", b["close"]))
for mt, px in [("09:30:01.0",100),("09:30:30.0",101),("09:31:02.0",102)]:
    agg.add_tick(Tick("MES","",px,1,mt,"","","","",0,0))
```
期望：跨到 09:31 时打印 09:30 的 CLOSED bar（o=100,h=101,l=100,c=101）。

### DoD
- [ ] 1m bar 边界、OHLCV、VWAP、synthetic 正确。
- [ ] Git 提交：`git commit -am "feat(mes): 1m aggregator with forming bar"`

---

## 阶段 5：落库 + 重启恢复

### 要做什么
`mes_live/store.py`：批量 UPSERT 收盘 bar + 启动恢复。

```python
# mes_live/store.py
import logging
from datetime import datetime, timezone, date
import psycopg2.extras
from mes_live.db import connect
from mes_live.config import BAR_TABLE, SYMBOL

logger = logging.getLogger("mes.store")

UPSERT = f"""
INSERT INTO {BAR_TABLE}
  (symbol, trade_date, bar_time, open, high, low, close, volume, trade_count, vwap, synthetic, created_at)
VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
ON CONFLICT (symbol, trade_date, bar_time) DO UPDATE SET
  open=EXCLUDED.open, high=EXCLUDED.high, low=EXCLUDED.low, close=EXCLUDED.close,
  volume=EXCLUDED.volume, trade_count=EXCLUDED.trade_count, vwap=EXCLUDED.vwap,
  synthetic=EXCLUDED.synthetic, created_at=EXCLUDED.created_at
"""

class Store:
    def __init__(self):
        self.conn = connect()

    def save_bars(self, bars: list):
        if not bars: return
        now = datetime.now(timezone.utc)
        rows = []
        for b in bars:
            dt = datetime.fromtimestamp(b["time"])
            rows.append((SYMBOL, dt.date(), dt, b["open"], b["high"], b["low"],
                         b["close"], b["volume"], b["trade_count"], b["vwap"],
                         b["synthetic"], now))
        try:
            with self.conn.cursor() as cur:
                psycopg2.extras.execute_batch(cur, UPSERT, rows)
            self.conn.commit()
        except Exception as e:
            self.conn.rollback(); logger.error("落库失败: %s", e)

    def load_today(self):
        """恢复当日已有 1m bar（升序）"""
        with self.conn.cursor() as cur:
            cur.execute(f"""
                SELECT extract(epoch from bar_time)::bigint, open, high, low, close,
                       volume, trade_count, vwap, synthetic
                FROM {BAR_TABLE}
                WHERE symbol=%s AND trade_date=%s ORDER BY bar_time
            """, (SYMBOL, date.today()))
            return [dict(zip(
                ("time","open","high","low","close","volume","trade_count","vwap","synthetic"),
                r)) for r in cur.fetchall()]
```

聚合器接入：`Aggregator.on_closed` 累积到缓冲，`Store` 定时/批量落库；启动时 `load_today()` 回灌 `agg.bars` 与 `_last_close`。

### 如何验证
```bash
python -c "from mes_live.store import Store; s=Store(); s.save_bars([{'time':1893456000,'open':1,'high':2,'low':1,'close':2,'volume':10,'trade_count':3,'vwap':1.5,'synthetic':False}]); print(s.load_today())"
```
再次运行不应报主键冲突（UPSERT 幂等）。

### DoD
- [ ] bar 落库、重复运行幂等、`load_today` 能读回。
- [ ] Git 提交：`git commit -am "feat(mes): persistence and restart recovery"`

---

## 阶段 6：高周期重采样

### 要做什么
`mes_live/resample.py`：把 1m bar 聚合到任意周期。

```python
# mes_live/resample.py
def resample(bars_1m: list, tf_secs: int) -> list:
    """bars_1m: 升序 [{time,open,high,low,close,volume,trade_count,vwap,synthetic}]"""
    if tf_secs <= 60:
        return bars_1m
    buckets = {}
    order = []
    for b in bars_1m:
        k = b["time"] - (b["time"] % tf_secs)
        if k not in buckets:
            buckets[k] = {"time": k, "open": b["open"], "high": b["high"],
                          "low": b["low"], "close": b["close"], "volume": 0,
                          "trade_count": 0, "_pv": 0.0, "synthetic": True}
            order.append(k)
        g = buckets[k]
        g["high"] = max(g["high"], b["high"]); g["low"] = min(g["low"], b["low"])
        g["close"] = b["close"]; g["volume"] += b["volume"]; g["trade_count"] += b["trade_count"]
        if b["vwap"] is not None: g["_pv"] += b["vwap"] * b["volume"]
        if not b["synthetic"]: g["synthetic"] = False
    out = []
    for k in order:
        g = buckets[k]
        g["vwap"] = round(g["_pv"]/g["volume"], 6) if g["volume"] else None
        g.pop("_pv")
        out.append(g)
    return out
```

### 如何验证
```bash
python -c "from mes_live.resample import resample; b=[{'time':t*60,'open':t,'high':t+1,'low':t-1,'close':t,'volume':1,'trade_count':1,'vwap':t,'synthetic':False} for t in range(0,10)]; print(len(resample(b,300)))"
```
期望：10 根 1m → 2 根 5m。

### DoD
- [ ] 各周期 OHLCV/VWAP/边界正确。
- [ ] Git 提交：`git commit -am "feat(mes): higher timeframe resampling"`

---

## 阶段 7：内存订单簿

### 要做什么
`mes_live/orderbook.py`：消费 `BookDelta` 维护当前盘口，输出前 N 档聚合快照。

```python
# mes_live/orderbook.py
import threading
from collections import defaultdict

class OrderBook:
    def __init__(self):
        self.bids = defaultdict(dict)   # price -> {mmid: vol}
        self.asks = defaultdict(dict)
        self._lock = threading.Lock()

    def apply(self, d):  # d: BookDelta
        book = self.bids if d.side == "B" else self.asks
        with self._lock:
            if d.volume <= 0:
                book.get(d.price, {}).pop(d.mmid, None)
                if d.price in book and not book[d.price]:
                    del book[d.price]
            else:
                book[d.price][d.mmid] = d.volume

    def snapshot(self, levels=10):
        with self._lock:
            bids = sorted(self.bids.items(), key=lambda x: -x[0])[:levels]
            asks = sorted(self.asks.items(), key=lambda x: x[0])[:levels]
            return {
                "bids": [{"price": p, "volume": sum(m.values())} for p, m in bids],
                "asks": [{"price": p, "volume": sum(m.values())} for p, m in asks],
            }
```

### 如何验证
```bash
python -c "from mes_live.orderbook import OrderBook; from mes_live.events import BookDelta; ob=OrderBook(); ob.apply(BookDelta('MES','B','MM1',100.0,5,1)); ob.apply(BookDelta('MES','A','MM2',100.5,3,2)); print(ob.snapshot())"
```
期望：bids 含 100.0/5，asks 含 100.5/3。

### DoD
- [ ] 挂单增删、聚合、档位排序正确。
- [ ] Git 提交：`git commit -am "feat(mes): in-memory order book"`

---

## 阶段 8：线程→asyncio 事件桥

### 要做什么
`mes_live/bridge.py`：feed/聚合运行在 UDP 线程，Web 在 asyncio；用线程安全队列桥接并广播。

```python
# mes_live/bridge.py
import asyncio, logging
logger = logging.getLogger("mes.bridge")

class Hub:
    def __init__(self):
        self.loop = None
        self.clients = set()   # WebSocket 集合

    def bind_loop(self, loop):
        self.loop = loop

    def publish(self, msg: dict):
        """线程安全：任意线程调用，投递到 asyncio 广播"""
        if self.loop is None: return
        asyncio.run_coroutine_threadsafe(self._broadcast(msg), self.loop)

    async def _broadcast(self, msg):
        dead = []
        for ws in list(self.clients):
            try:
                await ws.send_json(msg)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.clients.discard(ws)

hub = Hub()
```

### 如何验证
```bash
python -c "from mes_live.bridge import hub; hub.publish({'type':'test'}); print('no crash when loop unbound')"
```
期望：无异常（loop 未绑定时安全跳过）。

### DoD
- [ ] 未绑定 loop 不崩，绑定后可广播。
- [ ] Git 提交：`git commit -am "feat(mes): thread-to-asyncio event bridge"`

---

## 阶段 9：FastAPI 后端（REST + WebSocket + 静态托管）

### 要做什么
`mes_live/server.py`：

```python
# mes_live/server.py
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Query, HTTPException
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse
import os, asyncio
from mes_live.config import TIMEFRAMES, SYMBOL, WEB_HOST, WEB_PORT
from mes_live.resample import resample
from mes_live.bridge import hub

app = FastAPI(title="MES Live Chart")

# 运行时注入（app.py 启动时赋值）
STATE = {"agg": None, "orderbook": None}

@app.get("/api/symbols")
async def symbols():
    return {"symbols": [SYMBOL]}

@app.get("/api/bars")
async def bars(timeframe: str = Query("1m"), limit: int = Query(1000, ge=10, le=5000)):
    if timeframe not in TIMEFRAMES:
        raise HTTPException(400, "bad timeframe")
    agg = STATE["agg"]
    base = [agg._public(b) for b in list(agg.bars)]
    out = resample(base, TIMEFRAMES[timeframe])
    return {"symbol": SYMBOL, "timeframe": timeframe, "bars": out[-limit:]}

@app.get("/api/orderbook")
async def orderbook(levels: int = Query(10, ge=1, le=50)):
    return STATE["orderbook"].snapshot(levels)

@app.websocket("/ws")
async def ws(websocket: WebSocket):
    await websocket.accept()
    hub.clients.add(websocket)
    try:
        while True:
            await websocket.receive_text()   # 保活/接收控制消息
    except WebSocketDisconnect:
        hub.clients.discard(websocket)

# 静态页面
_static = os.path.join(os.path.dirname(__file__), "static")
app.mount("/static", StaticFiles(directory=_static), name="static")

@app.get("/")
async def index():
    return FileResponse(os.path.join(_static, "index.html"))
```

> WebSocket 消息约定（服务端 `hub.publish`）：
> - `{"type":"bar","tf":"1m","closed":bool,"bar":{time,open,high,low,close,volume}}`
> - `{"type":"book","bids":[...],"asks":[...]}`
> - `{"type":"trade","price":..,"size":..,"side":..,"time":..}`
> MVP 阶段服务端只推 1m forming/closed；高周期由前端切换时走 REST 重新拉取，实时段前端用 1m 收盘触发局部刷新（阶段 12 可增强为服务端多周期推送）。

### 如何验证
先临时在 `server.py` 底部加 `if __name__=="__main__": import uvicorn; uvicorn.run(app, host=WEB_HOST, port=WEB_PORT)`，并临时把 STATE 用假数据填充；或直接进入阶段 12 整合后验证。快速验证：
```bash
uvicorn mes_live.server:app --host 127.0.0.1 --port 8770
curl "http://127.0.0.1:8770/api/symbols"
```
期望：返回 `{"symbols":["MES\\U26.CM"]}`。

### DoD
- [ ] `/api/symbols` 可访问，`/`、`/static` 可托管，WS 可连接。
- [ ] Git 提交：`git commit -am "feat(mes): fastapi rest + websocket + static"`

---

## 阶段 10：前端页面 — KLineChart 基础实时图

### 要做什么
`mes_live/static/index.html`：加载 KLineChart（用仓库已构建产物或 CDN UMD），拉历史 + WS 实时更新 + 周期切换。

```html
<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8"/>
<title>MES\U26.CM 实时K线</title>
<script src="https://unpkg.com/klinecharts/dist/umd/klinecharts.min.js"></script>
<style>
  body{margin:0;font-family:sans-serif;background:#0e0e14;color:#ddd}
  #bar{padding:8px}#bar button{margin-right:6px;padding:4px 10px;cursor:pointer}
  #bar button.active{background:#2962ff;color:#fff}
  #chart{width:100vw;height:80vh}
</style>
</head>
<body>
<div id="bar">
  <span id="title">MES\U26.CM</span>
  <span style="margin-left:20px">
    <button data-tf="1m" class="active">1m</button>
    <button data-tf="5m">5m</button>
    <button data-tf="15m">15m</button>
    <button data-tf="30m">30m</button>
    <button data-tf="1h">1h</button>
  </span>
</div>
<div id="chart"></div>
<script>
const API = location.origin;
let tf = "1m";
const chart = klinecharts.init("chart");
chart.createIndicator("VOL", false, { id: "candle_pane" }); // 成交量副图

async function loadHistory() {
  const r = await fetch(`${API}/api/bars?timeframe=${tf}&limit=1000`);
  const d = await r.json();
  chart.applyNewData(d.bars.map(b => ({
    timestamp: b.time * 1000, open: b.open, high: b.high,
    low: b.low, close: b.close, volume: b.volume
  })));
}

let ws;
function connectWS() {
  ws = new WebSocket(`${API.replace("http","ws")}/ws`);
  ws.onmessage = (ev) => {
    const m = JSON.parse(ev.data);
    if (m.type === "bar" && tf === "1m") {
      const b = m.bar;
      chart.updateData({ timestamp: b.time*1000, open: b.open, high: b.high,
        low: b.low, close: b.close, volume: b.volume });
    }
  };
  ws.onclose = () => setTimeout(connectWS, 2000);
}

document.querySelectorAll("#bar button").forEach(btn => {
  btn.onclick = () => {
    document.querySelectorAll("#bar button").forEach(b=>b.classList.remove("active"));
    btn.classList.add("active");
    tf = btn.dataset.tf;
    loadHistory();
  };
});

loadHistory();
connectWS();
</script>
</body>
</html>
```

### 如何验证
启动整合入口（阶段 12）或临时启动 server 后浏览器访问：
```text
http://127.0.0.1:8770/
```
期望：显示蜡烛图 + 成交量副图，盘中 1m 蜡烛实时跳动，点周期按钮切换历史。

### DoD
- [ ] 页面渲染蜡烛 + 量，实时更新，周期切换生效。
- [ ] Git 提交：`git commit -am "feat(mes): klinechart frontend base"`

---

## 阶段 11：前端指标叠加

### 要做什么
在 `index.html` 增加指标开关，用 KLineChart 内置指标：主图叠加 MA/EMA/BOLL/AVP(近似VWAP)，副图 MACD/RSI/ATR。

```html
<!-- #bar 内追加 -->
<span style="margin-left:20px">
  <button data-ind="MA" data-pane="main">MA</button>
  <button data-ind="EMA" data-pane="main">EMA</button>
  <button data-ind="BOLL" data-pane="main">BOLL</button>
  <button data-ind="AVP" data-pane="main">VWAP</button>
  <button data-ind="MACD" data-pane="sub">MACD</button>
  <button data-ind="RSI" data-pane="sub">RSI</button>
  <button data-ind="ATR" data-pane="sub">ATR</button>
</span>
<script>
const active = {};   // name -> paneId
document.querySelectorAll("#bar button[data-ind]").forEach(btn => {
  btn.onclick = () => {
    const name = btn.dataset.ind;
    if (active[name]) {
      chart.removeIndicator(active[name], name);
      delete active[name]; btn.classList.remove("active");
    } else {
      const paneId = btn.dataset.pane === "main"
        ? chart.createIndicator(name, true, { id: "candle_pane" })
        : chart.createIndicator(name, false);
      active[name] = paneId; btn.classList.add("active");
    }
  };
});
</script>
```
> 说明：KLineChart 内置 `MA/EMA/BOLL/MACD/RSI/VOL/ATR`；VWAP 用内置 `AVP`（均价）近似，若需严格日内成交量加权 VWAP，可在阶段 13 增加自定义指标（用 bar 的 `vwap` 字段）。

### 如何验证
浏览器点击各指标按钮，主图叠加 MA/EMA/BOLL/VWAP，副图出现 MACD/RSI/ATR，再点取消消失。

### DoD
- [ ] 全部指标可开关、随周期/实时联动。
- [ ] Git 提交：`git commit -am "feat(mes): indicator overlays"`

---

## 阶段 12：整合入口 + 优雅关闭

### 要做什么
`mes_live/app.py`：把订阅、聚合、落库、订单簿、Web 串起来；grace 关账兜底线程；优雅关闭。

```python
# mes_live/app.py
import asyncio, logging, threading, time, signal
import uvicorn
from mes_live.config import WEB_HOST, WEB_PORT, GRACE_SECS
from mes_live.feed import Feed
from mes_live.aggregator import Aggregator
from mes_live.orderbook import OrderBook
from mes_live.store import Store
from mes_live.bridge import hub
from mes_live import server

logging.basicConfig(level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger("mes.app")

def main():
    store = Store()
    ob = OrderBook()
    pending = []          # 待落库 closed bars
    plock = threading.Lock()

    def on_closed(bar):
        with plock: pending.append(bar)
        hub.publish({"type": "bar", "tf": "1m", "closed": True, "bar": bar})

    def on_forming(bar):
        hub.publish({"type": "bar", "tf": "1m", "closed": False, "bar": bar})

    agg = Aggregator(on_closed=on_closed, on_forming=on_forming)

    # 恢复当日历史
    for b in store.load_today():
        agg.bars.append({**b, "_ref": time.time(), "t": 0})  # 简化：仅回灌展示序列
    logger.info("恢复历史 bar: %d", len(agg.bars))

    def on_tick(t):
        agg.add_tick(t)
        hub.publish({"type": "trade", "price": t.price, "size": t.size,
                     "side": t.side, "time": int(t.ts)})

    def on_book(d):
        ob.apply(d)
        hub.publish({"type": "book", **ob.snapshot(10)})

    feed = Feed(on_tick=on_tick, on_quote=lambda q: None, on_book=on_book)

    # 注入 server 状态
    server.STATE["agg"] = agg
    server.STATE["orderbook"] = ob

    # 落库线程
    stop = threading.Event()
    def flush_loop():
        while not stop.is_set():
            stop.wait(5)
            with plock:
                batch = pending[:]; pending.clear()
            store.save_bars(batch)
    threading.Thread(target=flush_loop, daemon=True, name="flush").start()

    feed.start()

    # 启动 Web（asyncio），绑定 hub loop
    async def run_web():
        hub.bind_loop(asyncio.get_running_loop())
        config = uvicorn.Config(server.app, host=WEB_HOST, port=WEB_PORT, log_level="info")
        await uvicorn.Server(config).serve()

    try:
        asyncio.run(run_web())
    finally:
        stop.set()
        feed.stop()
        with plock:
            store.save_bars(pending)
        logger.info("已优雅关闭")

if __name__ == "__main__":
    main()
```
> 注：历史恢复的 bar 时间戳回灌需保留原 `time` 字段用于展示；上面为简化示意，实现时让 `Store.load_today()` 直接返回可展示结构并跳过 `_public` 转换（`/api/bars` 对已是 public 结构的 bar 直接使用）。整合时统一 bar 的内部/外部结构即可。

### 如何验证
```bash
python -m mes_live.app
# 浏览器
start http://127.0.0.1:8770/
```
期望：一条命令启动全部；页面显示实时多周期蜡烛 + 指标 + 成交量；`Ctrl+C` 后无端口残留、最后一批 bar 落库。

### DoD
- [ ] 单命令启动完整程序；关闭优雅。
- [ ] 与 `ppro8_feed_hub.py` 不同时运行。
- [ ] Git 提交：`git commit -am "feat(mes): integrate app entry and graceful shutdown"`

---

## 阶段 13：盘口 + 逐笔面板（前端）

### 要做什么
`index.html` 增加右侧盘口表与逐笔 tape，消费 WS 的 `book` / `trade` 消息。

```html
<div style="display:flex">
  <div id="chart" style="flex:1;height:80vh"></div>
  <div style="width:260px;height:80vh;overflow:auto;border-left:1px solid #333;padding:6px">
    <h4>盘口</h4><table id="book"></table>
    <h4>逐笔</h4><table id="tape"></table>
  </div>
</div>
<script>
function renderBook(m){
  const rows = [
    ...m.asks.slice().reverse().map(a=>`<tr style="color:#f66"><td>${a.price}</td><td>${a.volume}</td></tr>`),
    `<tr><td colspan=2 style="border-top:1px solid #555"></td></tr>`,
    ...m.bids.map(b=>`<tr style="color:#6f6"><td>${b.price}</td><td>${b.volume}</td></tr>`)
  ];
  document.getElementById("book").innerHTML = rows.join("");
}
const tape=[];
function renderTrade(m){
  tape.unshift(`<tr><td>${new Date(m.time*1000).toLocaleTimeString()}</td><td>${m.price}</td><td>${m.size}</td></tr>`);
  if(tape.length>50) tape.pop();
  document.getElementById("tape").innerHTML = tape.join("");
}
// 在 ws.onmessage 里追加分发：
// if (m.type==="book") renderBook(m);
// if (m.type==="trade") renderTrade(m);
</script>
```

### 如何验证
浏览器盘中查看：右侧盘口买卖档随行情跳动，逐笔滚动刷新，与主图同步。

### DoD
- [ ] 盘口 + 逐笔实时显示。
- [ ] Git 提交：`git commit -am "feat(mes): orderbook and tape panels"`

---

## 阶段 14（可选）：服务端 TR/ATR 指标落库

### 要做什么
复用 `minute_indicator_calculator.py` 的 TR/ATR 口径，对 1m/所选周期计算并写入独立表
`market_data.mes_indicators`，新增 `GET /api/indicators?timeframe&limit`。前端可选叠加，
用于与现有 TR 五合一告警引擎口径对齐。

### 如何验证
```bash
curl "http://127.0.0.1:8770/api/indicators?timeframe=1m&limit=100"
```
期望：返回带 `tr/atr` 的序列，与图上一致。

### DoD
- [ ] 指标计算 + 幂等落库 + 查询接口可用。
- [ ] Git 提交：`git commit -am "feat(mes): server-side TR/ATR indicators table"`

---

## 阶段 15：README 与收尾

### 要做什么
`mes_live/README.md`：依赖、环境变量、启动步骤、与 Hub 互斥提醒、Web 仅绑本机的安全说明、
故障排查（收不到数据先查 PPro8 是否运行 / API 端口 / 是否有其他进程占用同一 symbol 订阅）。

### 如何验证
按 README 从零启动一遍，页面正常。

### DoD
- [ ] 文档完整，新人可照做启动。
- [ ] Git 提交：`git commit -am "docs(mes): add README and ops notes"`

---

## 里程碑回顾
| 阶段 | 可演示成果 |
| --- | --- |
| 1-2 | 配置/符号/独立表就绪 |
| 3 | 实时行情解析打印 |
| 4-5 | 多周期 K 线合成 + 落库 + 重启恢复 |
| 6-9 | REST + WebSocket + 订单簿后端 |
| 10-13 | KLineChart 前端：实时蜡烛 + 指标 + 盘口/逐笔 |
| 14-15 | 服务端指标增强 + 文档 |
