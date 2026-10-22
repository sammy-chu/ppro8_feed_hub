"""
TOS 逐笔 → 1分钟K线 内存聚合器
============================================================

数据来源: Redis  ppro8:tos:{symbol}  Stream
    字段: price / size / ts / market_time / condition / tick / mmid / side / bid / ask
    (由 ppro8_feed_hub.py 写入, 与 tos_trades_writer.py 消费的是同一份数据)

设计参考 tos_trades_writer.py:
    - 纯读 Redis, 不向 PPro8 发任何订阅命令
    - 每只股票维护一个增量游标(上次读到的 entry-id), 用 XRANGE 只取新增成交
    - 批量 pipeline 读取, 避免逐股票串行往返

K线合成 (对齐 minute_bars_recorder.py):
    - 用逐笔的 unix 时间戳 ts 向下对齐到 bar_secs 秒作为 bar 起点
    - 同一分钟内: open=首笔价, high/low=极值, close=末笔价, volume=Σsize, trades=笔数
    - 只产生"有真实成交"的K线, 不做 synthetic 平盘填充
      (下游 pin / vol_down 检测本来就跳过 synthetic bar)
    - bar_start + bar_secs + grace_secs <= now 时才关账, 给迟到成交留容忍窗口

用法:
    feed = TosBarFeed(redis_client, symbols, key_prefix='ppro8')
    feed.poll()                      # 每轮扫描前调用一次, 增量拉取并关账
    bars = feed.recent_bars(sym, within_secs=240)   # 回看窗口内的已关账K线(升序)
    bar  = feed.latest_bar(sym, stale_secs=120)     # 最新一根已关账K线(可选新鲜度限制)
"""

import time
import threading
from collections import defaultdict, deque
from datetime import datetime


class TosBarFeed:
    def __init__(self, redis_client, symbols, key_prefix='ppro8',
                 bar_secs=60, grace_secs=3.0, max_bars=40,
                 batch_size=500, xrange_count=5000, backfill_secs=1800):
        self.r = redis_client
        self.symbols = list(symbols)
        self.pfx = key_prefix
        self.bar_secs = int(bar_secs)
        self.grace_secs = float(grace_secs)
        self.max_bars = int(max_bars)
        self.batch_size = int(batch_size)
        self.xrange_count = int(xrange_count)
        self.backfill_secs = float(backfill_secs)

        self._cursor = {}                                   # sym -> 上次读到的 entry-id
        self._acc = defaultdict(dict)                       # sym -> {bar_start: [o,h,l,c,vol,trades]}
        self._closed = defaultdict(lambda: deque(maxlen=self.max_bars))  # sym -> deque[bar dict] (升序)
        self._lock = threading.Lock()

        self.stats = {'entries': 0, 'bars_closed': 0}

    # ── 内部工具 ──────────────────────────────────────────
    def _bar_start(self, ts: float) -> int:
        return int(ts - (ts % self.bar_secs))

    def _init_cursor(self, sym: str):
        if sym not in self._cursor:
            ms = int((time.time() - self.backfill_secs) * 1000)
            self._cursor[sym] = f"{max(ms, 0)}-0"

    # ── 增量拉取 + 聚合 ───────────────────────────────────
    def poll(self):
        """增量读取所有股票的新成交, 更新聚合, 并滚动关账。每轮扫描前调用。"""
        for i in range(0, len(self.symbols), self.batch_size):
            self._poll_batch(self.symbols[i:i + self.batch_size])
        self._roll_close()

    def _poll_batch(self, syms):
        if not syms:
            return
        for s in syms:
            self._init_cursor(s)
        pipe = self.r.pipeline(transaction=False)
        for s in syms:
            last = self._cursor[s]
            start = '0' if last == '0' else f"{int(last.split('-')[0])}-{int(last.split('-')[1]) + 1}"
            pipe.xrange(f"{self.pfx}:tos:{s}", min=start, max='+', count=self.xrange_count)
        try:
            results = pipe.execute()
        except Exception:
            return

        for s, entries in zip(syms, results):
            if not entries:
                continue
            for _eid, fields in entries:
                try:
                    price = float(fields.get('price', 0) or 0)
                except (ValueError, TypeError):
                    continue
                if price <= 0:
                    continue
                try:
                    size = int(float(fields.get('size', 0) or 0))
                except (ValueError, TypeError):
                    size = 0
                try:
                    ts = float(fields.get('ts', 0) or 0)
                except (ValueError, TypeError):
                    ts = 0.0
                if ts <= 0:
                    ts = time.time()
                self._add_tick(s, ts, price, size)
                self.stats['entries'] += 1
            self._cursor[s] = entries[-1][0]

    def _add_tick(self, sym, ts, price, size):
        bs = self._bar_start(ts)
        acc = self._acc[sym]
        bar = acc.get(bs)
        if bar is None:
            acc[bs] = [price, price, price, price, size, 1]   # o,h,l,c,vol,trades
        else:
            if price > bar[1]:
                bar[1] = price
            if price < bar[2]:
                bar[2] = price
            bar[3] = price
            bar[4] += size
            bar[5] += 1

    def _roll_close(self):
        """把已过 grace 期的分钟从累加器移入 closed 队列(按时间升序)。"""
        now = time.time()
        cutoff = now - self.grace_secs
        with self._lock:
            for sym in list(self._acc.keys()):
                acc = self._acc[sym]
                if not acc:
                    continue
                ready = [bs for bs in acc if bs + self.bar_secs <= cutoff]
                if not ready:
                    continue
                for bs in sorted(ready):
                    o, h, l, c, vol, trades = acc.pop(bs)
                    bt = datetime.fromtimestamp(bs)
                    self._closed[sym].append({
                        'symbol': sym,
                        'bar_time': bt,
                        'trade_date': bt.date(),
                        'open': o, 'high': h, 'low': l, 'close': c,
                        'volume': vol, 'trades': trades,
                        'synthetic': False,
                        '_bs': bs,
                    })
                    self.stats['bars_closed'] += 1

    # ── 查询接口 ──────────────────────────────────────────
    def get_closed_bars(self, sym):
        with self._lock:
            dq = self._closed.get(sym)
            return list(dq) if dq else []

    def recent_bars(self, sym, within_secs):
        """回看窗口内(bar起点 >= now - within_secs)的已关账K线, 时间升序。"""
        floor = time.time() - within_secs
        with self._lock:
            dq = self._closed.get(sym)
            if not dq:
                return []
            return [b for b in dq if b['_bs'] >= floor]

    def latest_bar(self, sym, stale_secs=None):
        """最新一根已关账K线; stale_secs 非空时, 超龄则返回 None。"""
        with self._lock:
            dq = self._closed.get(sym)
            if not dq:
                return None
            bar = dq[-1]
        if stale_secs is not None and (time.time() - (bar['_bs'] + self.bar_secs)) > stale_secs:
            return None
        return bar

    def covered_symbols(self):
        with self._lock:
            return sum(1 for dq in self._closed.values() if dq)
