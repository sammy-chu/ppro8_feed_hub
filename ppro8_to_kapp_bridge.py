#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
PPro8 → kapp 桥接器 (ppro8_to_kapp_bridge)
==========================================

目的:
    把 ppro8_feed_hub.py 采集的逐笔成交数据接入 kapp 的 K 线流水线,
    使 kapp 的 kline_service.py / ws_server.py / index.html 无需任何改动
    即可直接消费 ppro8 的行情。

数据链路:
    ppro8_feed_hub.py
        └── XADD ppro8:tos:{symbol}   {price,size,ts,market_time,...}   (每只股票一条 Stream)
                    │
                    ▼   本程序 (桥接)
    ppro8_to_kapp_bridge.py
        └── XADD tos:ticks   {data, pub_ts}   (kapp 约定的单一 Stream)
                    │
                    ▼
    kapp/kline_service.py  (消费 tos:ticks → 聚合 K 线 + 指标 → 落库 + WebSocket 推送)

为什么用"桥接"而不是改 kapp:
    - kapp 的输入契约是 Redis Stream `tos:ticks`,字段 `data`(原始 TOS 文本,
      多行用 \\n 分隔) + `pub_ts`。见 kapp/kline_service.py 的 RedisTickSubscriber。
    - kapp 的每一行文本由 kline_engine._parse_tos_tick 解析,需要:
        · 含 ",Message=TOS"
        · Symbol= / Price= / Size=
        · 时间: MarketTime=(HH:MM:SS,需时区换算) 或 LocalTime=(unix秒,直接采用)
    - ppro8 的 Stream 已带精确的 unix 时间戳 `ts`,因此本桥用 LocalTime={ts}
      输出,K 线分桶直接用 ppro8 的逐笔时间,不涉及任何时区推断,最稳。
    - 两套系统完全解耦: kapp 一行代码不用改,ppro8 一行代码不用改。

符号命名:
    BL.txt 里的符号本身就带 .BL 后缀 (如 AAPL.BL),ppro8 的流键即
    ppro8:tos:AAPL.BL,与 kapp 现有的 .BL 约定完全一致,无需映射。

用法:
    # 先确保 ppro8_feed_hub.py 在跑(生产 ppro8:tos:*),
    # 然后用本桥代替 kapp 的 tos_core.py 作为 tos:ticks 的生产者:
    python ppro8_to_kapp_bridge.py
    python ppro8_to_kapp_bridge.py --backfill-secs 300   # 启动时回补最近5分钟
    python ppro8_to_kapp_bridge.py --dest-stream tos:ticks --dest-maxlen 2000000

依赖:
    pip install redis
    ppro8 与 kapp 需共用同一个 Redis 实例(默认都是 127.0.0.1:6379/0)。
"""

import os
import sys
import time
import threading
import argparse
import datetime
from collections import deque

try:
    import redis
except ImportError:
    print("错误: 未找到 redis 库。pip install redis")
    sys.exit(1)


# ══════════════════════════════════════════════════════════════════
# 参数
# ══════════════════════════════════════════════════════════════════

parser = argparse.ArgumentParser(description='PPro8 → kapp tos:ticks 桥接器')
# 源 (ppro8) Redis
parser.add_argument('--redis-host', type=str, default=os.getenv('REDIS_HOST', '127.0.0.1'))
parser.add_argument('--redis-port', type=int, default=int(os.getenv('REDIS_PORT', '6379')))
parser.add_argument('--redis-db', type=int, default=0)
parser.add_argument('--redis-password', type=str, default=os.getenv('REDIS_PASSWORD', None))
parser.add_argument('--key-prefix', type=str, default='ppro8',
                    help='ppro8 的 Redis key 前缀 (需与 ppro8_feed_hub.py 一致)')
# 目标 (kapp) Stream —— 默认同一个 Redis 实例
parser.add_argument('--dest-stream', type=str, default='tos:ticks',
                    help='kapp 消费的目标 Stream 名 (默认 tos:ticks)')
parser.add_argument('--dest-maxlen', type=int, default=1_000_000,
                    help='目标 Stream 的近似最大长度 (0=不限制)。kapp 靠消费组+PEL 兜底,'
                         '正常实时消费下裁剪不会丢未处理数据')
# 轮询与批量
parser.add_argument('--poll-interval', type=float, default=0.5,
                    help='源 Stream 轮询间隔秒 (越小越实时)')
parser.add_argument('--scan-interval', type=float, default=30.0,
                    help='重新扫描 ppro8:tos:* 发现新符号的间隔秒')
parser.add_argument('--backfill-secs', type=float, default=0.0,
                    help='新发现的符号从多少秒前开始读 (0=只读启动后的新成交)')
parser.add_argument('--read-count', type=int, default=5000,
                    help='单只符号单轮最多读取的成交条数')
parser.add_argument('--batch-lines', type=int, default=500,
                    help='单条 tos:ticks 消息最多打包多少行成交')
parser.add_argument('--status-interval', type=float, default=60.0,
                    help='状态摘要打印间隔秒')
parser.add_argument('--include-zero-size', action='store_true',
                    help='是否转发 size<=0 的成交 (默认跳过,kapp 本身也会丢弃)')
args = parser.parse_args()

PFX = args.key_prefix
SRC_MATCH = f"{PFX}:tos:*"
SRC_PREFIX = f"{PFX}:tos:"

_stop = threading.Event()

# 每个源 Stream 的读取游标: {stream_key: last_id}
_cursors: dict = {}
_cursors_lock = threading.Lock()

_stats = {
    'ticks_forwarded': 0,
    'msgs_published': 0,
    'streams_known': 0,
    'skipped_invalid': 0,
    'publish_errors': 0,
}
_stats_lock = threading.Lock()

_redis_client = None


# ══════════════════════════════════════════════════════════════════
# Redis
# ══════════════════════════════════════════════════════════════════

def get_redis() -> 'redis.Redis':
    global _redis_client
    if _redis_client is None:
        _redis_client = redis.Redis(
            host=args.redis_host, port=args.redis_port, db=args.redis_db,
            password=args.redis_password, decode_responses=True,
            socket_keepalive=True,
        )
    return _redis_client


def _cursor_from_lookback(lookback_secs: float) -> str:
    """构造一个基于时间戳的起始游标 (毫秒-序号)。"""
    ms = int((time.time() - max(0.0, lookback_secs)) * 1000)
    return f"{max(ms, 0)}-0"


# ══════════════════════════════════════════════════════════════════
# 符号发现
# ══════════════════════════════════════════════════════════════════

def _discover_streams():
    """SCAN 出所有 ppro8:tos:* 流,给新出现的流初始化游标。"""
    r = get_redis()
    found = []
    try:
        cursor = 0
        while True:
            cursor, keys = r.scan(cursor=cursor, match=SRC_MATCH, count=1000)
            found.extend(keys)
            if cursor == 0:
                break
    except Exception as e:
        print(f"[发现] SCAN 失败: {e}")
        return

    new_count = 0
    with _cursors_lock:
        for key in found:
            if key not in _cursors:
                # 新符号: 从 backfill 起点开始 (默认只读新成交)
                if args.backfill_secs > 0:
                    _cursors[key] = _cursor_from_lookback(args.backfill_secs)
                else:
                    _cursors[key] = _cursor_from_lookback(0.0)
                new_count += 1
        known = len(_cursors)

    with _stats_lock:
        _stats['streams_known'] = known
    if new_count:
        print(f"[发现] 新增 {new_count} 只符号流, 当前跟踪 {known} 只")


def _discover_loop():
    while not _stop.is_set():
        _discover_streams()
        _stop.wait(args.scan_interval)


# ══════════════════════════════════════════════════════════════════
# 成交行格式化 (匹配 kapp/kline_engine._parse_tos_tick)
# ══════════════════════════════════════════════════════════════════

def _symbol_from_key(stream_key: str) -> str:
    """ppro8:tos:AAPL.BL -> AAPL.BL"""
    if stream_key.startswith(SRC_PREFIX):
        return stream_key[len(SRC_PREFIX):]
    return stream_key


def _make_tos_line(symbol: str, price, size, ts) -> str:
    """输出 kapp 能解析的 TOS 文本行。

    要点:
      - 以 'Symbol=' 开头, kapp 的 _extract_symbol_fast 取到下一个逗号即符号
      - 含 ',Message=TOS' 触发 key=value 解析分支
      - 用 LocalTime={ts} 传精确 unix 秒, kapp 的 _parse_market_time 直接采用,
        避免 MarketTime 的时区换算,K 线分桶与 ppro8 逐笔时间完全一致
    """
    return f"Symbol={symbol},Message=TOS,Price={price},Size={size},LocalTime={ts}"


# ══════════════════════════════════════════════════════════════════
# 轮询源流 → 生成成交行
# ══════════════════════════════════════════════════════════════════

def _poll_once():
    """对所有已知源流做一次批量增量读取, 返回 [(line, ts), ...]。"""
    r = get_redis()
    with _cursors_lock:
        keys = list(_cursors.keys())
        starts = {k: _cursors[k] for k in keys}
    if not keys:
        return []

    try:
        pipe = r.pipeline(transaction=False)
        for key in keys:
            last_id = starts[key]
            start = '0' if last_id == '0' else f"{int(last_id.split('-')[0])}-{int(last_id.split('-')[1]) + 1}"
            pipe.xrange(key, min=start, max='+', count=args.read_count)
        results = pipe.execute()
    except Exception as e:
        print(f"[读取] 批量 XRANGE 失败: {e}")
        return []

    out = []
    skipped = 0
    cursor_updates = {}

    for key, entries in zip(keys, results):
        if not entries:
            continue
        symbol = _symbol_from_key(key)
        new_last = starts[key]
        for entry_id, fields in entries:
            new_last = entry_id
            try:
                price = float(fields.get('price', 0) or 0)
                size = int(float(fields.get('size', 0) or 0))
                ts = float(fields.get('ts', 0) or 0)
            except (ValueError, TypeError):
                skipped += 1
                continue
            if price <= 0:
                skipped += 1
                continue
            if size <= 0 and not args.include_zero_size:
                skipped += 1
                continue
            if ts <= 0:
                ts = time.time()
            # 用原始字符串保留精度(price/size 直接透传), ts 用解析后的浮点
            price_str = fields.get('price', price)
            size_str = fields.get('size', size)
            out.append((_make_tos_line(symbol, price_str, size_str, ts), ts))
        cursor_updates[key] = new_last

    if cursor_updates:
        with _cursors_lock:
            _cursors.update(cursor_updates)
    if skipped:
        with _stats_lock:
            _stats['skipped_invalid'] += skipped

    return out


# ══════════════════════════════════════════════════════════════════
# 发布到 kapp 的 tos:ticks
# ══════════════════════════════════════════════════════════════════

def _publish(lines_with_ts):
    """把成交行按 batch_lines 打包成 tos:ticks 消息批量 XADD。"""
    if not lines_with_ts:
        return
    r = get_redis()
    # 按时间排序,让每条消息内部时间大致有序 (每行仍自带 LocalTime, 顺序非强制)
    lines_with_ts.sort(key=lambda x: x[1])

    n = len(lines_with_ts)
    published_msgs = 0
    try:
        pipe = r.pipeline(transaction=False)
        for i in range(0, n, args.batch_lines):
            chunk = lines_with_ts[i:i + args.batch_lines]
            data = "\n".join(line for line, _ in chunk)
            pub_ts = chunk[-1][1]
            fields = {'data': data, 'pub_ts': repr(pub_ts)}
            if args.dest_maxlen and args.dest_maxlen > 0:
                pipe.xadd(args.dest_stream, fields,
                          maxlen=args.dest_maxlen, approximate=True)
            else:
                pipe.xadd(args.dest_stream, fields)
            published_msgs += 1
        pipe.execute()
    except Exception as e:
        print(f"[发布] XADD tos:ticks 失败: {e}")
        with _stats_lock:
            _stats['publish_errors'] += 1
        return

    with _stats_lock:
        _stats['ticks_forwarded'] += n
        _stats['msgs_published'] += published_msgs


def _bridge_loop():
    while not _stop.is_set():
        t0 = time.monotonic()
        try:
            lines = _poll_once()
            _publish(lines)
        except Exception as e:
            print(f"[桥接] 循环异常: {e}")
        elapsed = time.monotonic() - t0
        _stop.wait(max(0.0, args.poll_interval - elapsed))


# ══════════════════════════════════════════════════════════════════
# 状态
# ══════════════════════════════════════════════════════════════════

def _check_hub_alive() -> bool:
    try:
        hb = get_redis().get(f"{PFX}:hub:heartbeat")
        if hb is None:
            return False
        return (time.time() - float(hb)) < 30
    except Exception:
        return False


def _status_loop():
    last_fwd = 0
    while not _stop.is_set():
        _stop.wait(args.status_interval)
        if _stop.is_set():
            break
        with _stats_lock:
            fwd = _stats['ticks_forwarded']
            msgs = _stats['msgs_published']
            known = _stats['streams_known']
            skipped = _stats['skipped_invalid']
            errors = _stats['publish_errors']
        delta = fwd - last_fwd
        last_fwd = fwd
        hub = '在线' if _check_hub_alive() else '离线?'
        now_str = datetime.datetime.now().strftime('%H:%M:%S')
        print(f"[状态 {now_str}] hub={hub}  跟踪{known}只  "
              f"本周期转发+{delta}  累计成交{fwd}  消息{msgs}  "
              f"跳过{skipped}  发布错误{errors}")


# ══════════════════════════════════════════════════════════════════
# 入口
# ══════════════════════════════════════════════════════════════════

def main():
    print("=" * 60)
    print("  PPro8 → kapp 桥接器 (tos:ticks)")
    print(f"  源 Redis:     {args.redis_host}:{args.redis_port}/{args.redis_db}  前缀={PFX}")
    print(f"  源 Stream:    {SRC_MATCH}")
    print(f"  目标 Stream:  {args.dest_stream}  (maxlen≈{args.dest_maxlen or '不限'})")
    print(f"  轮询间隔:     {args.poll_interval}s   扫描间隔: {args.scan_interval}s")
    print(f"  回补窗口:     {args.backfill_secs}s   单消息行数: {args.batch_lines}")
    print("=" * 60)

    r = get_redis()
    try:
        r.ping()
        print("[Redis] 连接成功")
    except Exception as e:
        print(f"[Redis] 连接失败: {e}")
        sys.exit(1)

    if _check_hub_alive():
        print("[Redis] 检测到 ppro8_feed_hub 心跳正常")
    else:
        print("[警告] 未检测到 ppro8_feed_hub 心跳, ppro8:tos:* 可能暂时无新数据")

    # 首次同步发现符号, 避免启动初期空转
    _discover_streams()

    threads = [
        threading.Thread(target=_discover_loop, daemon=True, name='Discover'),
        threading.Thread(target=_bridge_loop, daemon=True, name='Bridge'),
        threading.Thread(target=_status_loop, daemon=True, name='Status'),
    ]
    for t in threads:
        t.start()

    print("桥接运行中, 按 Ctrl+C 停止...\n")
    try:
        while not _stop.is_set():
            time.sleep(1)
    except KeyboardInterrupt:
        print("\n停止中...")
        _stop.set()
        with _stats_lock:
            fwd = _stats['ticks_forwarded']
            msgs = _stats['msgs_published']
        print(f"{'='*60}")
        print(f"  累计转发成交: {fwd}  发布消息: {msgs}")
        print(f"{'='*60}")


if __name__ == '__main__':
    main()
