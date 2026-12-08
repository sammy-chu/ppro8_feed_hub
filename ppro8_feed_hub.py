"""
PPro8 Feed Hub — 唯一的 PPro8 订阅/数据采集进程
=====================================================

背景:
    market_monitor_clean.py / l2_alert_writer.py / ohlc_writer.py /
    volatility_tracker.py 这四个程序过去各自独立向 PPro8 发送
    Register / SetOutput / Deregister，且同时监控重叠的股票。

    PPro8 的这些命令只用 symbol+feedtype(+region) 定位，协议里没有任何
    客户端标识字段，无法证实服务端是否按"引用计数"管理多个调用者的
    注册状态。一旦不是引用计数(更可能是全局唯一状态)，多进程并发调用
    会出现以下问题:
      - 进程A的 SetOutput 把同一 symbol+feedtype 的推送目标静默改到
        自己的端口，进程B原来的端口收不到数据(无报错,纯粹断流)。
      - 任意进程退出时的 Deregister 会把其他还在运行的进程依赖的
        同一 symbol+feedtype 也注销掉。

    本进程是解决方案: 全局只有这一个进程对 PPro8 发订阅相关命令、
    只有这一个进程绑定 UDP 端口监听 TOS/L2/L1。所有数据写入 Redis，
    其他程序改为纯读 Redis，不再触碰 PPro8 的订阅状态。

数据写入 Redis 的结构(见 REDIS KEY 设计 一节):
    ppro8:l1:{symbol}        Hash    {bid, ask, last, ts}
    ppro8:l2:{symbol}:bids   Hash    {price}|{mmid} -> "volume,seq,localtime,markettime,recv"
    ppro8:l2:{symbol}:asks   Hash    同上 (recv=hub收包epoch, 第5段)
    ppro8:lv1:{symbol}       Hash    {open,high,low,last,volume,ts} (GetLv1快照)
    ppro8:tos:{symbol}       Stream  每条 {price,size,ts,market_time,
                                     condition,tick,mmid,side}
    ppro8:hub:heartbeat      String  本进程心跳时间戳(消费方可判断hub是否存活)
    ppro8:hub:symbols        Set     当前实际订阅的股票全集

用法:
    python ppro8_feed_hub.py --file BL.txt
    python ppro8_feed_hub.py --file BL.txt --redis-host 127.0.0.1 --redis-port 6379

依赖:
    pip install redis requests
    ppro8_client.py / ppro8_models.py 与本文件同目录
"""

import os
import sys
import time
import math
import signal
import socket
import logging
import argparse
import threading
import datetime
import xml.etree.ElementTree as ET
from urllib.parse import urlencode
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from typing import Optional
from l2_raw_recorder import L2RawRecorder
from recording_ipc import RecordingBridge
from callback_diagnostics import stage, timed_lock, measured
from hub_subscriptions import SubscriptionManager, load_active_volumes, subscription_allowed
from ppro8_request_control import RequestControl
from pathlib import Path
from historical_volume_priority import load_history
from volume_polling import VolumePolling
from volume_query_stats import VolumeQueryStats, QueryFailure, parse_volume_snapshot
from recording_ipc import atomic_json as write_volume_stats
_volume_stats = VolumeQueryStats()
from tos_snapshot_jobs import SnapshotWorker, queue_directory
from detection_common.quote_history import QuoteHistory

try:
    import redis
    HAS_REDIS = True
except ImportError:
    HAS_REDIS = False
    print("错误: 未找到 redis 库。pip install redis")

try:
    import requests
    def _http_get(url, timeout=5):
        try:
            r = requests.get(url, timeout=timeout)
            return r.text if r.status_code == 200 else None
        except Exception:
            return None
except ImportError:
    import urllib.request
    def _http_get(url, timeout=5):
        try:
            with urllib.request.urlopen(url, timeout=timeout) as r:
                return r.read().decode('utf-8', errors='replace')
        except Exception:
            return None

try:
    from ppro8_client import PPro8Client
    from ppro8_models import (
        FeedType, OutputStatus,
        RegisterRequest, SetOutputRequest, DeregisterRequest,
    )
    HAS_PPRO8 = True
except ImportError:
    HAS_PPRO8 = False
    print("错误: 未找到 ppro8_client.py，本进程无法运行")

# ══════════════════════════════════════════════════════════════════
# 1. 参数
# ══════════════════════════════════════════════════════════════════

parser = argparse.ArgumentParser(description='PPro8 Feed Hub(唯一订阅进程,数据写入Redis)')
parser.add_argument('--file',          type=str,   action='append', required=True,
                    help='股票白名单 txt 文件，可多次传入，例如 --file BL.txt --file TR.txt')
parser.add_argument('--host',          type=str,   default='127.0.0.1', help='PPro8 host')
parser.add_argument('--port',          type=int,   default=8080,   help='PPro8 HTTP port')
parser.add_argument('--udp-port',      type=int,   default=7000,   help='TOS UDP 起始端口；L2/L1 范围按股票数自动分配')
parser.add_argument('--subscription-retries', type=int, default=3, help='初轮后失败项补订轮数')
parser.add_argument('--subscription-workers', type=int, default=4, help='订阅工作线程数，每线程复用独立 HTTP Session')
parser.add_argument('--tr-subscription-start', default='14:50', help='TR 开始注册、推送和快照查询的北京时间 HH:MM')
parser.add_argument('--subscription-report-interval', type=float, default=5, help='异步订阅进度报告间隔秒')
parser.add_argument('--subscription-active-refresh', type=float, default=30, help='活跃股票优先级刷新间隔秒')
parser.add_argument('--subscription-active-burst', type=int, default=9, help='每派发此数量活跃任务后穿插一个普通任务')
parser.add_argument('--subscription-retry-delay', type=float, default=5, help='补订轮次间隔秒')
parser.add_argument('--subscription-request-interval', type=float, default=0.01, help='订阅 API 调用最小间隔秒')
parser.add_argument('--subscription-report', default=os.path.join(os.path.dirname(os.path.abspath(__file__)), 'logs', 'subscription_status.json'), help='订阅结果及失败清单 JSON')
parser.add_argument('--group-size',    type=int,   default=100,    help='每个 UDP 端口订阅的股票数')
parser.add_argument('--no-historical-priority', action='store_true', help='禁用历史成交量排名，回退原列表注册和查询优先级')
parser.add_argument('--lv1-interval',  type=int,   default=30,     help='同一股票两次 GetLv1 调度的最小间隔秒；实际受请求预算影响')
parser.add_argument('--lv1-workers',   type=int,   default=50,     help='GetLv1 并发线程数')
parser.add_argument('--max-levels',    type=int,   default=20,     help='L2 每侧最多保留档数(写入Redis前截断)')
parser.add_argument('--tos-stream-max',type=int,   default=2000,   help='每只股票 TOS Stream 最大保留条数')
parser.add_argument('--market-tz', default='Asia/Shanghai', help='PPro8 MarketTime timezone for historical L1 matching')
parser.add_argument('--record-backend', choices=('ipc', 'local'), default='ipc', help='Independent recorder handoff (default) or legacy in-process files')
parser.add_argument('--record-ipc-port', type=int, default=18786, help='Loopback recording worker TCP port')
parser.add_argument('--record-ipc-timeout', type=float, default=30, help='Durable recording ACK timeout in seconds')
parser.add_argument('--record-buffer-mb', type=int, default=128, help='Conservative Hub volatile handoff byte budget MiB')
parser.add_argument('--record-drain-timeout', type=float, default=10, help='Hub shutdown handoff drain timeout seconds')
parser.add_argument('--record-batch-size', type=int, default=2048, help='Maximum raw events drained per write batch')
parser.add_argument('--record-flush-interval', type=float, default=0.5, help='Raw file fsync interval seconds; larger values increase crash-loss exposure')
parser.add_argument('--record-shards', type=int, default=32, help='Raw file partitions per feed for --record-all; 0 keeps per-symbol files')
parser.add_argument('--record-queue-size', type=int, default=100000, help='Raw recording queue capacity')
parser.add_argument('--record-max-open-files', type=int, default=512, help='Raw recording file handle limit')
parser.add_argument('--record-all', action='store_true', help='Record received raw L1/L2/TOS with coverage reports; does not enable inactive subscriptions')
parser.add_argument('--subscription-order', choices=('file', 'volume'), default='file', help='Subscription order: whitelist file order (default) or dynamic volume priority')
parser.add_argument('--verify-suffix-file', default=None, help='After whitelist subscriptions complete, verify bare symbols against NQ/AM/NY using rate-limited L1 snapshots')
parser.add_argument('--stop-file', default=None, help='Exit cleanly when this file exists')
parser.add_argument('--subscribe-all', action='store_true', help='Explicitly subscribe inactive whitelist symbols too (high request volume)')
parser.add_argument('--api-subscription-rate', type=float, default=10, help='Subscription HTTP attempts per second')
parser.add_argument('--api-snapshot-rate', type=float, default=10, help='GetLv1 HTTP attempts per second')
parser.add_argument('--api-total-rate', type=float, default=20, help='Total PProApi HTTP attempts per second')
parser.add_argument('--api-queue-soft', type=int, default=500)
parser.add_argument('--api-queue-hard', type=int, default=1000)
parser.add_argument('--api-queue-resume', type=int, default=200)
parser.add_argument('--api-control-file', default=os.path.join(os.path.dirname(os.path.abspath(__file__)), 'logs', 'api_control.json'))
parser.add_argument('--priority-symbol', action='append', default=['NET.NY'], help='Highest subscription priority symbol; repeatable, default NET.NY')
parser.add_argument('--l2-raw-symbol', action='append', default=[],
                    help='逐条保存该股票的 L2 原始消息，可重复指定；默认不录制')
parser.add_argument('--l2-raw-output', default=os.path.join(os.path.dirname(os.path.abspath(__file__)), 'market_archive'),
                    help='L2 原始消息 JSONL 根目录')
parser.add_argument('--redis-host',    type=str,   default='127.0.0.1')
parser.add_argument('--redis-port',    type=int,   default=6379)
parser.add_argument('--redis-db',      type=int,   default=0)
parser.add_argument('--redis-password',type=str,   default=os.getenv('REDIS_PASSWORD', None))
parser.add_argument('--key-prefix',    type=str,   default='ppro8', help='Redis key 前缀')
parser.add_argument('--heartbeat-interval', type=float, default=2.0, help='心跳写入间隔秒')
parser.add_argument('--unsubscribe-workers', type=int, default=32, help='unsubscribe concurrency')
args = parser.parse_args()

if not HAS_PPRO8:
    sys.exit(1)
if not HAS_REDIS:
    sys.exit(1)

BASE_URL = f"http://{args.host}:{args.port}"
PFX = args.key_prefix

TOS_UDP_BASE = args.udp_port
L2_UDP_BASE  = args.udp_port + 100

# ══════════════════════════════════════════════════════════════════
# 2. 日志
# ══════════════════════════════════════════════════════════════════

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S',
    stream=sys.stdout,
)
logger = logging.getLogger('ppro8_feed_hub')

# ══════════════════════════════════════════════════════════════════
# 3. Redis 连接
# ══════════════════════════════════════════════════════════════════

_redis_pool = redis.ConnectionPool(
    host=args.redis_host, port=args.redis_port, db=args.redis_db,
    password=args.redis_password, decode_responses=True,
    max_connections=64,
)

def get_redis() -> 'redis.Redis':
    return redis.Redis(connection_pool=_redis_pool)

_stop = threading.Event()
_l2_raw_recorder = None
_snapshot_seen = set()
_snapshot_seen_lock = threading.Lock()


def _mark_snapshot_seen(symbol):
    if symbol and symbol not in _snapshot_seen:
        with _snapshot_seen_lock:
            _snapshot_seen.add(symbol)

def cleanup_redis_data():
    r = get_redis()
    patterns = (
        f"{PFX}:l1:*",
        f"{PFX}:l2:*",
        f"{PFX}:tos:*",
        f"{PFX}:hub:*",
    )
    deleted = 0
    try:
        pipe = r.pipeline(transaction=False)
        pending = 0
        for pattern in patterns:
            for key in r.scan_iter(match=pattern, count=1000):
                pipe.delete(key)
                pending += 1
                deleted += 1
                if pending >= 500:
                    pipe.execute()
                    pipe = r.pipeline(transaction=False)
                    pending = 0
        if pending:
            pipe.execute()
        logger.info("Redis cleanup done: %d keys", deleted)
    except Exception as e:
        logger.error("Redis cleanup failed: %s", e)

# ══════════════════════════════════════════════════════════════════
# 4. 白名单加载
# ══════════════════════════════════════════════════════════════════

def _load_one_file(path: str) -> list:
    """读取单个白名单文件，返回股票列表。"""
    if not os.path.exists(path):
        logger.error("白名单文件不存在: %s", path)
        sys.exit(1)
    for enc in ('utf-8-sig', 'utf-8', 'gbk'):
        try:
            with open(path, 'r', encoding=enc) as f:
                syms = [
                    line.strip().split(',')[0].strip().upper()
                    for line in f
                    if line.strip() and not line.startswith('#')
                ]
            logger.info("白名单: %s  %d 只", path, len(syms))
            return syms
        except UnicodeDecodeError:
            continue
    logger.error("无法识别白名单文件编码: %s", path)
    sys.exit(1)


def load_symbols() -> list:
    """加载所有白名单文件，合并去重（保留首次出现顺序）。"""
    all_syms: list = []
    for path in args.file:
        all_syms.extend(_load_one_file(path))
    merged = list(dict.fromkeys(all_syms))   # 保序去重
    if len(args.file) > 1:
        logger.info("合并后共 %d 只（去重前 %d 只，重复 %d 只）",
                    len(merged), len(all_syms), len(all_syms) - len(merged))
    return merged

# ══════════════════════════════════════════════════════════════════
# 5. PPro8 客户端
# ══════════════════════════════════════════════════════════════════

_client: Optional['PPro8Client'] = None

def get_client() -> 'PPro8Client':
    global _client
    if _client is None:
        _client = PPro8Client(host=args.host, port=args.port, timeout=5)
    return _client

# ══════════════════════════════════════════════════════════════════
# 6. TOS 回调 → 写入 Redis Stream
# ══════════════════════════════════════════════════════════════════
# 攒批写入: 累积到 _TOS_BUF_SIZE 条或每隔 _TOS_FLUSH_SECS 秒,
# 用一次 pipeline 批量 XADD,避免每条成交都单独往返 Redis。

_TOS_BUF_SIZE   = 50
_TOS_FLUSH_SECS = 0.5

# 进程级来源标识: 用于诊断同一 stream 是否被多个写入者写入。
# 同一笔成交出现两个不同 src → 两个 hub 进程（部署问题）
# 同一笔成交出现两次相同 src → 同进程内回调重复注册或 buf 重复 flush（代码问题）
_SRC = f"{socket.gethostname()}:{os.getpid()}"

_tos_buf: list = []          # [(sym, ts, price, size), ...]
_tos_buf_lock = threading.Lock()
_tos_last_flush = [time.monotonic()]

_quote_history = QuoteHistory(args.market_tz)

def _flush_tos_buf(buf: list):
    if not buf:
        return
    r = get_redis()
    try:
        pipe = r.pipeline(transaction=False)
        for sym, ts, price, size, market_time, condition, tick, mmid, side, bid, ask, bid_time, ask_time in buf:
            key = f"{PFX}:tos:{sym}"
            # price/size/ts 字段名和位置都不变，active_trading_detector.py
            # 这类只读这三个字段的老消费者不受影响；新增字段是纯增量。
            pipe.xadd(key, {
                'price': price, 'size': size, 'ts': ts,
                'market_time': market_time, 'condition': condition,
                'tick': tick, 'mmid': mmid, 'side': side,
                'bid': bid, 'ask': ask, 'src': _SRC,
                'bid_market_time': bid_time, 'ask_market_time': ask_time
            }, maxlen=args.tos_stream_max, approximate=True)
        pipe.execute()
    except Exception as e:
        logger.error("[TOS] Redis 写入失败: %s", e)

def _tos_flush_timer():
    """兜底:即使没攒够 _TOS_BUF_SIZE 条,也保证每 _TOS_FLUSH_SECS 秒落一次盘,
    避免冷门股票的成交长时间不刷新到 Redis。"""
    while not _stop.is_set():
        time.sleep(_TOS_FLUSH_SECS)
        with _tos_buf_lock:
            if _tos_buf and (time.monotonic() - _tos_last_flush[0]) >= _TOS_FLUSH_SECS:
                batch = _tos_buf[:]
                _tos_buf.clear()
                _tos_last_flush[0] = time.monotonic()
            else:
                batch = None
        if batch:
            _flush_tos_buf(batch)

def _on_tos(raw_text: str):
    received_ns = time.time_ns()
    local_buf = []
    for raw_line in raw_text.splitlines():
        line = raw_line.strip()
        if ',Message=TOS' not in line:
            continue
        try:
            pairs = dict(kv.split('=', 1) for kv in line.split(',') if '=' in kv)
            if _l2_raw_recorder is not None and 'tos' in _l2_raw_recorder.feeds:
                _l2_raw_recorder.record(pairs.get('Symbol', '').strip(), raw_line, pairs, received_ns, feed='tos')
            sym   = pairs.get('Symbol', '').strip()
            _mark_snapshot_seen(sym)
            price = float(pairs.get('Price', 0) or 0)
            if not sym or price <= 0:
                continue
            # Type: 0=live实时数据, 1/2/3=注册时的快照回放(start/record/end)。
            # 只保留实时数据 —— 快照是PPro8在刚注册时一次性推送的历史成交，
            # 不应该被当作"新成交"写入Stream，否则下游会重复计入成交量/K线。
            try:
                typ = int(pairs.get('Type', 0) or 0)
            except Exception:
                typ = 0
            if typ != 0:
                continue
            try:
                size = int(float(pairs.get('Size', 0) or 0))
            except Exception:
                size = 0
            market_time = pairs.get('MarketTime', '').strip()
            condition = pairs.get('Condition', '').strip()
            tick = pairs.get('Tick', '').strip()
            # 协议字段名是 MmId(大写I)，但留意有上游代码按 Mmid(小写i)取，
            # 会因为大小写不匹配永远拿不到值——这里两种都尝试，谁有值用谁。
            mmid = (pairs.get('MmId') or pairs.get('Mmid') or '').strip()
            side = pairs.get('Side', '').strip()
            
            # A delayed TOS must use an already received quote at/before its MarketTime.
            l1 = _quote_history.asof(sym, market_time, received_ns / 1e9)
            current_bid = l1.get('bid', 0.0)
            current_ask = l1.get('ask', 0.0)
            
            local_buf.append((sym, time.time(), price, size, market_time, condition, tick, mmid, side,
                              current_bid, current_ask,l1.get('bid_market_time',''),l1.get('ask_market_time','')))
        except RuntimeError:
            raise
        except Exception:
            pass
    if not local_buf:
        return
    with _tos_buf_lock:
        _tos_buf.extend(local_buf)
        if len(_tos_buf) >= _TOS_BUF_SIZE:
            batch = _tos_buf[:]
            _tos_buf.clear()
            _tos_last_flush[0] = time.monotonic()
        else:
            batch = None
    if batch:
        _flush_tos_buf(batch)

# ══════════════════════════════════════════════════════════════════
# 7. L2/L1 回调 → 写入 Redis Hash
# ══════════════════════════════════════════════════════════════════
# L2: 维护每只股票的 bids/asks 两个 Hash, field = "{price}|{mmid}",
#     value = "volume,seq,localtime,markettime"。volume=0 时删除该 field(对应挂单被撤)。
# L1: 维护 bid/ask/last 三个字段的 Hash,每次收到更新即覆盖写入。
#
# 为避免每条 UDP 消息都单独往返 Redis,同样走攒批 pipeline 写入。

_l2l1_buf: list = []     # [('L2', sym, side, mmid, price, volume, seq, ltime, mtime), ('L1', sym, bid, ask, last), ...]
_l2l1_buf_lock = threading.Lock()
_L2L1_BUF_SIZE = 80

@measured('redis_batch_total')
def _flush_l2l1_buf(buf: list):
    if not buf:
        return
    r = get_redis()
    try:
        pipe = r.pipeline(transaction=False)
        for item in buf:
            if item[0] == 'L2':
                _, sym, side, mmid, price, volume, seq, ltime, mtime, recv = item
                hkey = f"{PFX}:l2:{sym}:{'bids' if side == 'B' else 'asks'}"
                field = f"{price:.6f}|{mmid}"
                if volume <= 0:
                    pipe.hdel(hkey, field)
                else:
                    pipe.hset(hkey, field, f"{volume},{seq},{ltime},{mtime},{recv}")
            else:  # 'L1'
                _, sym, bid, ask, last, bid_size, ask_size, volume, tick, market_time = item
                hkey = f"{PFX}:l1:{sym}"
                fields = {'ts': time.time()}
                if bid  is not None: fields['bid']  = bid
                if ask  is not None: fields['ask']  = ask
                if last is not None: fields['last'] = last
                if bid_size is not None: fields['bid_size'] = bid_size
                if ask_size is not None: fields['ask_size'] = ask_size
                if volume is not None: fields['volume'] = volume
                if tick is not None: fields['tick'] = tick
                if market_time is not None: fields['market_time'] = market_time
                pipe.hset(hkey, mapping=fields)
        with stage('redis_execute'):
            pipe.execute()
    except Exception as e:
        logger.error("[L2/L1] Redis 写入失败: %s", e)

def _on_l2_l1(raw_text: str):
    received_ns = time.time_ns()
    local_buf = []
    for raw_line in raw_text.splitlines():
        line = raw_line.strip()
        if not line or ',Message=L' not in line:
            continue
        try:
            pairs = dict(kv.split('=', 1) for kv in line.split(',') if '=' in kv)
        except Exception:
            continue
        msg = pairs.get('Message', ''); sym = pairs.get('Symbol', '')
        if not sym:
            continue
        if msg in ('L1', 'L1DB', 'L2'):
            _mark_snapshot_seen(sym)
        if msg == 'L2':
            if _l2_raw_recorder is not None:
                _l2_raw_recorder.record(sym, raw_line, pairs, received_ns)
            try:
                local_buf.append((
                    'L2', sym, pairs['Side'], pairs['Mmid'],
                    float(pairs['Price']), int(pairs['Volume']),
                    int(pairs['SequenceNumber']),
                    pairs.get('LocalTime', ''), pairs.get('MarketTime', ''),
                    time.time(),                 # S8: epoch 收包时刻, 追加为第5段
                ))
            except (KeyError, ValueError):
                pass
        elif msg in ('L1', 'L1DB'):
            if _l2_raw_recorder is not None and 'l1' in _l2_raw_recorder.feeds:
                _l2_raw_recorder.record(sym, raw_line, pairs, received_ns, feed='l1')
            def _fp(k):
                v = pairs.get(k)
                try: return float(v) if v else None
                except Exception: return None
            def _int(k):
                v = pairs.get(k)
                try: return int(float(v)) if v else None
                except Exception: return None
            
            bid  = _fp('BidPrice')  or _fp('Bid')
            ask  = _fp('AskPrice')  or _fp('Ask')
            last = _fp('LastPrice') or _fp('Last')
            bid_size = _int('BidSize')
            ask_size = _int('AskSize')
            volume = _int('Volume')
            tick = pairs.get('Tick', '').strip() if 'Tick' in pairs else None
            market_time = pairs.get('MarketTime', '').strip() if 'MarketTime' in pairs else None
            
            if bid is not None or ask is not None or last is not None:
                local_buf.append(('L1', sym, bid, ask, last, bid_size, ask_size, volume, tick, market_time))
                _quote_history.update(sym, market_time, received_ns / 1e9, bid=bid, ask=ask)
    if not local_buf:
        return
    with timed_lock(_l2l1_buf_lock, 'book_buffer_lock_wait'):
        _l2l1_buf.extend(local_buf)
        if len(_l2l1_buf) >= _L2L1_BUF_SIZE:
            batch = _l2l1_buf[:]
            _l2l1_buf.clear()
        else:
            batch = None
    if batch:
        _flush_l2l1_buf(batch)

def _l2l1_flush_timer():
    """兜底刷新,同 TOS。"""
    last_flush = time.monotonic()
    while not _stop.is_set():
        time.sleep(0.3)
        with timed_lock(_l2l1_buf_lock, 'book_buffer_lock_wait'):
            if _l2l1_buf and (time.monotonic() - last_flush) >= 0.3:
                batch = _l2l1_buf[:]
                _l2l1_buf.clear()
                last_flush = time.monotonic()
            else:
                batch = None
        if batch:
            _flush_l2l1_buf(batch)

# ══════════════════════════════════════════════════════════════════
# 8. TOS / L2+L1 订阅(本进程是唯一调用方)
# ══════════════════════════════════════════════════════════════════

_tos_ports: list = []
_tos_syms:  list = []
_l2_ports:  list = []
_l2_syms:   list = []

def unsubscribe_tos():
    """退出时只停 UDP 监听、释放本地端口。
    不再向 PPro8 发送 SetOutput(OFF)/Deregister —— 本进程是唯一调用者，
    下次启动会重新 Register+SetOutput 覆盖旧状态，无需在退出时排队 35000+ 条
    Deregister 命令堵塞 PPro8 队列。"""
    client = get_client()
    for port in _tos_ports:
        try:
            client.stop_udp_listener(port)
            logger.info("[TOS] 已释放本地 UDP 端口 %d", port)
        except Exception as e:
            logger.warning("[TOS] 释放端口 %d 失败: %s", port, e)

def unsubscribe_l2():
    """同 unsubscribe_tos，只释放本地端口，不向 PPro8 发退订命令。"""
    client = get_client()
    for port in _l2_ports:
        try:
            client.stop_udp_listener(port)
            logger.info("[L2] 已释放本地 UDP 端口 %d", port)
        except Exception as e:
            logger.warning("[L2] 释放端口 %d 失败: %s", port, e)

# ══════════════════════════════════════════════════════════════════
# 9. GetLv1 轮询 → 写入 Redis Hash(快照)
# ══════════════════════════════════════════════════════════════════

def _fetch_lv1_one(sym: str):
    if not subscription_allowed(sym, args.tr_subscription_start):
        return None
    started = time.monotonic()
    response = get_client()._http_get('GetLv1?' + urlencode({'symbol': sym}))
    elapsed = (time.monotonic()-started)*1000
    if not response.success:
        detail = response.error_message or response.content or ''
        if response.status_code == 0:
            reason = ('deferred' if 'paused' in str(detail).lower() else
                      'timeout' if 'timed out' in str(detail).lower() or 'timeout' in str(detail).lower()
                      else 'connection_error')
        else:
            reason = 'http_error'
        _volume_stats.record(sym, reason, elapsed, f'{response.status_code}: {detail}')
        if reason != 'deferred':
            get_scheduler = getattr(_volume_stats, 'scheduler', None)
            if get_scheduler:
                get_scheduler.outcome(sym, False)
        return None
    try:
        data = parse_volume_snapshot(response.content)
    except QueryFailure as exc:
        _volume_stats.record(sym, exc.reason, elapsed, str(exc))
        if getattr(_volume_stats, 'scheduler', None):
            _volume_stats.scheduler.outcome(sym, False)
        return None
    return sym, data, elapsed


def _lv1_loop(symbols: list, subscriptions):
    scheduler = VolumePolling(symbols, args.tr_subscription_start, args.lv1_interval, historical_volumes=subscriptions.historical_volumes)
    subscriptions.volume_scheduler = scheduler
    _volume_stats.scheduler = scheduler
    last_stats = 0
    with ThreadPoolExecutor(max_workers=min(args.lv1_workers, 10)) as ex:
        while not _stop.is_set():
            if time.monotonic()-last_stats >= 5:
                try:
                    write_volume_stats(Path(args.subscription_report).with_name('volume_query_stats.json'), _volume_stats.snapshot())
                except Exception as exc:
                    logger.warning('[GetLv1] 查询统计发布失败: %s', exc)
                last_stats = time.monotonic()
            control = get_client().request_control
            if control is not None:
                state = control.snapshot()
                if state['pause_lv1_polling'] or state['automatic_pause']:
                    _stop.wait(1)
                    continue
            registered, volumes = subscriptions.volume_polling_inputs()
            subscriptions.discovery_progress = scheduler.progress(registered)
            batch = scheduler.next_batch(registered, volumes)
            if not batch:
                _stop.wait(1)
                continue
            results = list(ex.map(_fetch_lv1_one, batch))
            persisted = False
            try:
                pipe = get_redis().pipeline(transaction=False)
                for result in results:
                    if result is None:
                        continue
                    sym, data, elapsed = result
                    fields = {k: v for k, v in data.items() if v is not None}
                    if fields:
                        key = f"{PFX}:lv1:{sym}"
                        pipe.eval("redis.call('DEL',KEYS[1]); return redis.call('HSET',KEYS[1],unpack(ARGV))", 1, key,
                                  *[v for pair in fields.items() for v in pair])
                pipe.execute()
                persisted = True
                for result in results:
                    if result is not None:
                        _volume_stats.record(result[0], 'updated', result[2])
                        scheduler.outcome(result[0], True)
                subscriptions.note_volume_times([r[:2] if r else None for r in results])
                active = {sym: data['volume'] for result in results if result is not None
                          for sym, data, elapsed in [result] if data.get('volume', 0) and data['volume'] > 0}
                if active:
                    subscriptions.promote_active(active)
            except Exception as exc:
                for result in results:
                    if result is not None and not persisted:
                        _volume_stats.record(result[0], 'redis_error', result[2], str(exc), fetched=True)
                        scheduler.outcome(result[0], False)
                logger.error("[GetLv1] 快照更新失败: %s", exc)

# ══════════════════════════════════════════════════════════════════
# 10. 心跳 & 订阅集合写入(供消费方判断 hub 是否存活/订阅范围)
# ══════════════════════════════════════════════════════════════════

def _heartbeat_loop(symbols: list):
    r = get_redis()
    sym_key = f"{PFX}:hub:symbols"
    try:
        r.delete(sym_key)
        if symbols:
            r.sadd(sym_key, *symbols)
    except Exception as e:
        logger.error("[心跳] 写入订阅集合失败: %s", e)
    while not _stop.is_set():
        try:
            if r.scard(sym_key) != len(set(symbols)):
                pipe = r.pipeline(transaction=True)
                pipe.delete(sym_key)
                if symbols:
                    pipe.sadd(sym_key, *symbols)
                pipe.execute()
            r.set(f"{PFX}:hub:heartbeat", time.time(), ex=int(args.heartbeat_interval * 5))
        except Exception as e:
            logger.error("[心跳] 写入失败: %s", e)
        _stop.wait(args.heartbeat_interval)

# ══════════════════════════════════════════════════════════════════
# 11. 信号处理 & 入口
# ══════════════════════════════════════════════════════════════════

def _handle_signal(signum, _frame):
    logger.info("收到信号 %s，准备退出...", signal.Signals(signum).name)
    _stop.set()

signal.signal(signal.SIGTERM, _handle_signal)
signal.signal(signal.SIGINT,  _handle_signal)

def main():
    global _l2_raw_recorder, L2_UDP_BASE
    # Reject duplicate recording instances before requests or Redis cleanup.
    if args.record_backend == 'ipc' and (args.record_all or args.l2_raw_symbol):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
            try:
                probe.bind(('127.0.0.1', args.record_ipc_port))
            except OSError as exc:
                logger.error('Recording port %d is unavailable; check for an existing Hub. Startup cancelled before Redis cleanup: %s', args.record_ipc_port, exc)
                return
    symbols = load_symbols()
    if not symbols:
        sys.exit(1)

    control = RequestControl(_stop, args.api_control_file,
        subscription_rate=args.api_subscription_rate, snapshot_rate=args.api_snapshot_rate,
        total_rate=args.api_total_rate, soft=args.api_queue_soft,
        hard=args.api_queue_hard, resume=args.api_queue_resume)
    get_client().request_control = control

    def api_control_loop():
        last_log = 0
        while not _stop.is_set():
            path = control.probe_due()
            if path:
                # A rare repeated Register is the only queue feedback API this version offers.
                from urllib.parse import parse_qs, urlparse
                symbol = parse_qs(urlparse('/' + path).query).get('symbol', [''])[0]
                if subscription_allowed(symbol, args.tr_subscription_start):
                    get_client()._http_get(path, probe=True)
            if time.monotonic() - last_log >= 10:
                status = control.snapshot()
                logger.info('[API控制] state=%s queue=%s 请求/10秒=%s retries=%s',
                            status['state'], status['queue'], status['last_10_seconds'], status['retries'])
                last_log = time.monotonic()
            _stop.wait(1)

    activity_redis = redis.Redis(host=args.redis_host, port=args.redis_port,
        db=args.redis_db, password=args.redis_password, decode_responses=True,
        socket_connect_timeout=5, socket_timeout=5)

    historical_volumes, history_metadata = ({}, {}) if args.no_historical_priority else load_history(symbols, Path(args.subscription_report).with_name('historical_volume_cache.json'))
    logger.info('[历史排名] %s', history_metadata)
    subscriptions = SubscriptionManager(
        get_client(), symbols, args.group_size, TOS_UDP_BASE,
        {'tos': _on_tos, 'l2': _on_l2_l1}, _stop, args.subscription_report,
        {'tos': _tos_ports, 'l2': _l2_ports},
        retry_rounds=args.subscription_retries,
        retry_delay=args.subscription_retry_delay,
        request_interval=args.subscription_request_interval,
        workers=args.subscription_workers,
        report_interval=args.subscription_report_interval,
        priority_symbols=list(dict.fromkeys(args.priority_symbol + args.l2_raw_symbol)),
        subscribe_all=args.subscribe_all,
        tr_start=args.tr_subscription_start,
        activity_loader=lambda: load_active_volumes(activity_redis, symbols, PFX),
        activity_refresh=args.subscription_active_refresh,
        active_burst=args.subscription_active_burst,
        historical_volumes=historical_volumes, file_order=args.subscription_order == 'file')
    for offset in range(0, len(symbols), 500):
        batch = symbols[offset:offset+500]
        pipe = activity_redis.pipeline(transaction=False)
        for symbol in batch:
            pipe.hgetall(f'{PFX}:lv1:{symbol}')
        from hub_subscriptions import snapshot_today
        subscriptions.note_volume_times([(symbol, values) for symbol, values in zip(batch, pipe.execute()) if snapshot_today(values)])
    subscriptions.historical_priority = history_metadata
    L2_UDP_BASE = subscriptions.ranges['l2'][0]
    logger.info('UDP port ranges: %s', subscriptions.ranges)
    logger.info('TR 订阅开放时间: 北京时间 %s；订阅顺序=%s', args.tr_subscription_start, args.subscription_order)
    logger.info('订阅范围: %s；原始录制: %s',
                '全量（显式 --subscribe-all）' if args.subscribe_all else '普通股仅注册 L1，活跃后补齐 TOS/L2/L1 推送',
                'L1/L2/TOS' if args.record_all else '仅指定股票 L2')

    logger.info("PPro8: %s", BASE_URL)
    logger.info("Redis: %s:%d/%d  前缀=%s", args.redis_host, args.redis_port,
                args.redis_db, PFX)
    logger.info("股票: %d 只  TOS UDP: %d~  L2/L1 UDP: %d~",
                len(symbols), TOS_UDP_BASE, L2_UDP_BASE)

    # 验证 Redis 连接
    try:
        get_redis().ping()
        logger.info("Redis 连接成功")
    except Exception as e:
        logger.error("Redis 连接失败: %s", e)
        sys.exit(1)

    # 验证 PPro8 连接
    # Preserve scheduling hints before startup cleanup removes Redis snapshots.
    try:
        subscriptions.promote_active(load_active_volumes(activity_redis, symbols, PFX))
        logger.info('Initial active priority symbols: %d', len(subscriptions.active_symbols))
    except Exception as exc:
        logger.warning('Initial active priority unavailable; using whitelist order: %s', exc)
    cleanup_redis_data()
    test = _http_get(f"{BASE_URL}/", 3.0)
    if test is None:
        logger.error("无法连接 PPro8 (%s)，请确认 PPro8 已启动", BASE_URL)
        sys.exit(1)
    logger.info("PPro8 连接成功")
    logger.info("[启动] TOS 来源标识 src=%s", _SRC)
    if args.l2_raw_symbol or args.record_all:
        selected = {s.upper() for s in (symbols if args.record_all else args.l2_raw_symbol)}
        missing = selected - {s.upper() for s in symbols}
        if missing:
            raise ValueError(f'L2 raw recording symbols not subscribed: {sorted(missing)}')
        feeds = ('l1', 'l2', 'tos') if args.record_all else ('l2',)
        if args.record_backend == 'ipc':
            _l2_raw_recorder = RecordingBridge(
                args.l2_raw_output, selected, feeds=feeds, port=args.record_ipc_port,
                capacity=args.record_queue_size, max_bytes=args.record_buffer_mb * 1024 * 1024,
                batch_size=args.record_batch_size, drain_timeout=args.record_drain_timeout,
                ack_timeout=args.record_ipc_timeout)
            logger.info('Independent recording bridge listening on 127.0.0.1:%d; start market_recording_worker.py',
                        args.record_ipc_port)
        else:
            _l2_raw_recorder = L2RawRecorder(
                args.l2_raw_output, selected, queue_size=args.record_queue_size,
                max_open_files=args.record_max_open_files, feeds=feeds,
                shards=args.record_shards if args.record_all else 0,
                batch_size=args.record_batch_size, flush_interval=args.record_flush_interval)
        try:
            _l2_raw_recorder.write_coverage(subscriptions.coverage_snapshot(), get_client().get_all_queue_stats())
        except Exception:
            _l2_raw_recorder.close()
            raise
        logger.info('Raw event recording: symbols=%d feeds=%s output=%s',
                    len(selected), sorted(_l2_raw_recorder.feeds), args.l2_raw_output)
        subscriptions.recording_session_id = getattr(_l2_raw_recorder, 'session_id', None)

    threads = [
        threading.Thread(target=subscriptions.run, daemon=True, name='Subscriptions'),
        threading.Thread(target=_lv1_loop,     args=(symbols, subscriptions), daemon=True, name='Lv1Loop'),
        threading.Thread(target=_tos_flush_timer,               daemon=True, name='TosFlush'),
        threading.Thread(target=_l2l1_flush_timer,              daemon=True, name='L2L1Flush'),
        threading.Thread(target=_heartbeat_loop, args=(symbols,), daemon=True, name='Heartbeat'),
        threading.Thread(target=api_control_loop, daemon=True, name='ApiControl'),
    ]
    if _l2_raw_recorder is not None and 'tos' in _l2_raw_recorder.feeds:
        session_id = getattr(_l2_raw_recorder, 'session_id', None)
        if session_id:
            directory = queue_directory(args.api_control_file)
            subscriptions.tos_snapshot = dict(enabled=True, session_id=session_id, directory=str(directory))
            def eligible_snapshot(symbol):
                with _snapshot_seen_lock:
                    seen = symbol in _snapshot_seen
                return not seen and subscriptions.tos_snapshot_eligible(symbol)
            worker = SnapshotWorker(directory, session_id, get_client(), _stop, eligible_snapshot)
            threads.append(threading.Thread(target=worker.run, daemon=True, name='TosSnapshots'))
    verification_file = args.verify_suffix_file
    if verification_file:
        from suffix_verification import run_verification
        threads.append(threading.Thread(target=run_verification,
            args=(get_client(), subscriptions, _stop, verification_file,
                  Path(args.subscription_report).with_name('suffix_verification.json')),
            daemon=True, name='SuffixVerification'))
    for t in threads:
        t.start()

    logger.info("Hub 运行中 (Ctrl+C 停止)")
    last_coverage = time.monotonic()
    try:
        while not _stop.is_set():
            time.sleep(1)
            if args.stop_file and Path(args.stop_file).exists():
                _stop.set()
                break
            if _l2_raw_recorder is not None:
                _l2_raw_recorder.check_health()
                if time.monotonic() - last_coverage >= 10:
                    _l2_raw_recorder.write_coverage(subscriptions.coverage_snapshot(), get_client().get_all_queue_stats())
                    last_coverage = time.monotonic()
    finally:
        _stop.set()
        threads[0].join()
        activity_redis.close()
        final_transport = get_client().get_all_queue_stats()
        logger.info("退订中...")
        unsubscribe_tos()
        unsubscribe_l2()
        if _l2_raw_recorder is not None:
            try:
                _l2_raw_recorder.close()
            finally:
                _l2_raw_recorder.write_coverage(subscriptions.coverage_snapshot(), final_transport)
        try:
            get_redis().delete(f"{PFX}:hub:heartbeat")
        except Exception:
            pass
        logger.info("已退出")

if __name__ == '__main__':
    main()
