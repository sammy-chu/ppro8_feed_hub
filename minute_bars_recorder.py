"""
分钟K线采集程序 (Minute Bars Recorder · Redis 消费版)

目标：把每只白名单股票的逐分钟K线 (OHLCV+trade_count+vwap) 持续落库到
PostgreSQL 的 market_data.minute_bars 表，供下游画图、计算技术指标、
回测、对账等场景使用。

与 volatility_tracker_hub.py 的关系:
  - 都从 ppro8_feed_hub.py 写入 Redis 的 TOS Stream 消费成交数据
  - 各自维护游标,互不影响,可并行运行
  - 波动率程序只对 _watched(排行榜筛选)算sigma,本程序对全白名单建K线
  - 落库目标不同:本程序写 minute_bars,波动率程序写 volatility_cycles

数据来源:
  - TOS 逐笔成交 → ppro8:tos:{symbol} Stream(hub已采集)

K线合成逻辑(沿用 volatility_tracker 优化版的设计):
  - 1分钟为一根K线
  - 有真实成交的分钟: 从逐笔聚合 OHLCV + trade_count + vwap
  - 无真实成交的分钟: 用上一根真实收盘价补 o=h=l=c, volume=0, trade_count=0,
                     vwap=NULL, synthetic=true
  - 这样下游拿到的是连续时间序列(易于画图/算移动平均),又能用 synthetic
    列精确区分"真实零波动"与"无成交填充"

幂等与续传:
  - 主键 (symbol, trade_date, bar_time) + ON CONFLICT DO NOTHING 保证重复
    写入不会出错也不会冲掉已有数据
  - 启动时对每只白名单股票查 max(bar_time) 作为TOS游标的起点参考,
    重启后从断点继续,不丢bar也不重复

分区自动管理:
  - 启动时同步创建当日和次日的分区(阻塞执行,几十毫秒)
  - 后台 _partition_maintenance_loop 每小时(--partition-check-interval)
    重复检查并创建当日/次日分区,跨夜后自动滚动,无需手动建表
  - _flush_pending_bars 内仍保留按需 _ensure_partition 作为兜底
  - 老分区的归档/删除是独立的运维操作,本程序不主动 DROP

用法:
  python minute_bars_recorder.py --file BL.txt
  python minute_bars_recorder.py --file BL.txt --tos-poll-interval 1 \
      --flush-interval 5 --grace-secs 5

依赖:
  pip install redis psycopg[binary]
  需要 ppro8_feed_hub.py 已在运行,且 Redis/PostgreSQL 实例可达。
  启动时自动创建 minute_bars 分区主表及当日、次日分区。
"""

import os, sys, time, threading, datetime, argparse, traceback, queue, itertools
from collections import defaultdict, deque
from market_schema import ensure_market_tables

try:
    import psycopg
    from psycopg.rows import dict_row
    HAS_DB = True
except ImportError:
    HAS_DB = False
    print("错误: 未找到 psycopg,无法写入数据库。pip install psycopg[binary]")

try:
    import redis
    HAS_REDIS = True
except ImportError:
    HAS_REDIS = False
    print("错误: 未找到 redis 库,无法读取行情数据。pip install redis")

# ══════════════════════════════════════════════
# 1. 参数
# ══════════════════════════════════════════════

parser = argparse.ArgumentParser(description='分钟K线采集程序(Redis消费版)')
parser.add_argument('--file', type=str, default=None, help='白名单文件路径')
parser.add_argument('--bar-secs', type=int, default=60, help='K线秒数(默认60=1分钟)')
parser.add_argument('--tos-poll-interval', type=float, default=1.0,
                    help='TOS Stream 轮询间隔秒')
parser.add_argument('--flush-interval', type=float, default=5.0,
                    help='K线批量入库间隔秒,越短越实时但负载越高')
parser.add_argument('--grace-secs', type=float, default=5.0,
                    help='迟到成交的容忍窗口秒。bar_time+bar_secs+grace 之后才关账,'
                         '保留这段时间窗口给延迟到达的成交补进上一根bar')
parser.add_argument('--backfill-lookback-secs', type=int, default=1800,
                    help='新股票TOS游标的回溯秒数(沿用 volatility_tracker 优化项3)')
parser.add_argument('--batch-size', type=int, default=500,
                    help='单次批量INSERT的最大bar数')
parser.add_argument('--db-host', type=str, default=os.getenv('DB_HOST', 'localhost'))
parser.add_argument('--db-port', type=int, default=int(os.getenv('DB_PORT', '5432')))
parser.add_argument('--db-name', type=str, default=os.getenv('DB_NAME', 'ppro8_market_data'))
parser.add_argument('--db-user', type=str, default=os.getenv('DB_USER', 'postgres'))
parser.add_argument('--db-pass', type=str, default=os.getenv('DB_PASSWORD', 'postgres'))
parser.add_argument('--redis-host',     type=str, default=os.getenv('REDIS_HOST', '127.0.0.1'))
parser.add_argument('--redis-port',     type=int, default=int(os.getenv('REDIS_PORT', '6379')))
parser.add_argument('--redis-db',       type=int, default=0)
parser.add_argument('--redis-password', type=str, default=os.getenv('REDIS_PASSWORD', None))
parser.add_argument('--key-prefix',     type=str, default='ppro8',
                    help='Redis key 前缀(需与 ppro8_feed_hub.py 一致)')
parser.add_argument('--heartbeat-check-interval', type=float, default=60.0,
                    help='hub心跳周期性检查间隔秒')
parser.add_argument('--bar-stream-maxlen', type=int, default=50000,
                    help='Redis bars stream 最大长度(默认50000)')
parser.add_argument('--partition-check-interval', type=float, default=3600.0,
                    help='分区维护检查间隔秒(默认3600=每小时检查并创建当日/次日分区)')
parser.add_argument('--status-interval', type=float, default=60.0,
                    help='打印状态摘要的间隔秒')
args = parser.parse_args()

PFX = args.key_prefix

# ══════════════════════════════════════════════
# 2. 白名单
# ══════════════════════════════════════════════

def load_symbols() -> list:
    candidates = []
    if args.file:
        candidates.append(args.file)
    script_dir = os.path.dirname(os.path.abspath(__file__))
    for name in ('BL.txt', 'bl.txt'):
        candidates.append(os.path.join(script_dir, name))
    for path in candidates:
        if not os.path.exists(path):
            continue
        for enc in ('utf-8-sig', 'utf-8', 'gbk'):
            try:
                with open(path, 'r', encoding=enc) as f:
                    syms = []
                    for line in f:
                        s = line.strip().split(',')[0].strip().upper()
                        if s and not s.startswith('#'):
                            syms.append(s)
                print(f"白名单: {len(syms)} 只 ({path})")
                return syms
            except UnicodeDecodeError:
                continue
    print("未找到白名单")
    return []

ALL_SYMBOLS = load_symbols()

# ══════════════════════════════════════════════
# 3. 全局状态
# ══════════════════════════════════════════════

_stop = threading.Event()

# TOS 缓冲: symbol → deque[(ts, price, size)]
_tos: dict = defaultdict(lambda: deque(maxlen=20000))
_tos_lock = threading.Lock()

# 已完成的1分钟K线: symbol → list[bar_dict]
# bar_dict: {t, o, h, l, c, vol, trades, vwap, synthetic, last_close}
# 队列里的bar等待批量入库,入库后从队列移除。
_pending_bars: dict = defaultdict(list)
_pending_lock = threading.Lock()

# 每只股票最后一根真实K线的收盘价(用于补 synthetic 平盘K线)
# 程序启动时从DB加载;运行中由 build_bars 持续更新。
_last_close: dict = {}
_last_close_lock = threading.Lock()

# 每只股票已落库或已生成的最后一根 bar_time(用于决定下一根从哪里开始扫描)
# 启动时从DB加载,运行中由 build_bars 更新。
_last_bar_time: dict = {}
_last_bar_time_lock = threading.Lock()

# Redis 连接 & TOS 游标
_redis_client = None
_tos_cursor: dict = {}
_tos_cursor_lock = threading.Lock()

# hub心跳健康状态
_hub_alive = True
_hub_outage_started = None
_hub_lock = threading.Lock()

# 待发布到 Redis Stream 的 Bar 队列
_pending_publish_queue = deque()
_pending_publish_lock = threading.Lock()

# 统计计数
_stats = {
    'tos_polls': 0,
    'bars_built': 0,
    'bars_synthetic': 0,
    'bars_flushed': 0,
    'db_errors': 0,
}
_stats_lock = threading.Lock()


# ══════════════════════════════════════════════
# 4. Redis 连接 & 心跳
# ══════════════════════════════════════════════

def get_redis() -> 'redis.Redis':
    global _redis_client
    if not HAS_REDIS:
        return None
    if _redis_client is None:
        _redis_client = redis.Redis(
            host=args.redis_host, port=args.redis_port, db=args.redis_db,
            password=args.redis_password, decode_responses=True,
        )
    return _redis_client


def check_hub_alive() -> bool:
    r = get_redis()
    if r is None:
        return False
    try:
        hb = r.get(f"{PFX}:hub:heartbeat")
        if hb is None:
            return False
        return (time.time() - float(hb)) < 30
    except Exception:
        return False


def _heartbeat_check_loop():
    global _hub_alive, _hub_outage_started
    while not _stop.is_set():
        alive = check_hub_alive()
        with _hub_lock:
            was_alive = _hub_alive
            if alive and not was_alive:
                started = _hub_outage_started
                _hub_alive = True
                _hub_outage_started = None
                if started:
                    dur = (datetime.datetime.now() - started).total_seconds()
                    print(f"[Hub心跳] 恢复正常,本次失联 {dur:.0f} 秒")
            elif not alive and was_alive:
                _hub_alive = False
                _hub_outage_started = datetime.datetime.now()
                print(f"[警告][Hub心跳] {_hub_outage_started.strftime('%H:%M:%S')} 起检测不到 hub 心跳")
        _stop.wait(args.heartbeat_check_interval)


# ══════════════════════════════════════════════
# 5. TOS 批量轮询
# ══════════════════════════════════════════════
# 设计上沿用 volatility_tracker 优化版:
#   - 单pipeline批量XRANGE,而非逐股票串行
#   - 游标用时间戳回溯构造,不从'0'吃全部历史
#   - 全白名单都轮询(本程序不区分_watched)

def _cursor_from_lookback(lookback_secs: float) -> str:
    ms = int((time.time() - lookback_secs) * 1000)
    return f"{max(ms, 0)}-0"


def _ensure_cursor(sym: str):
    with _tos_cursor_lock:
        if sym not in _tos_cursor:
            _tos_cursor[sym] = _cursor_from_lookback(args.backfill_lookback_secs)


def _poll_tos_batch(r: 'redis.Redis', symbols: list):
    if not symbols:
        return
    for sym in symbols:
        _ensure_cursor(sym)

    with _tos_cursor_lock:
        starts = {sym: _tos_cursor[sym] for sym in symbols}

    try:
        pipe = r.pipeline(transaction=False)
        for sym in symbols:
            last_id = starts[sym]
            start = '0' if last_id == '0' else f"{int(last_id.split('-')[0])}-{int(last_id.split('-')[1]) + 1}"
            pipe.xrange(f"{PFX}:tos:{sym}", min=start, max='+', count=5000)
        results = pipe.execute()
    except Exception as e:
        print(f"[TOS] 批量读取失败: {e}")
        return

    total_entries = 0
    for sym, entries in zip(symbols, results):
        if not entries:
            continue
        new_last_id = starts[sym]
        for entry_id, fields in entries:
            try:
                price = float(fields.get('price', 0) or 0)
                size = int(float(fields.get('size', 0) or 0))
                ts = float(fields.get('ts', 0) or time.time())
            except (ValueError, TypeError):
                continue
            if price <= 0:
                continue
            with _tos_lock:
                _tos[sym].append((ts, price, size))
            new_last_id = entry_id

        with _tos_cursor_lock:
            _tos_cursor[sym] = new_last_id
        total_entries += len(entries)

    with _stats_lock:
        _stats['tos_polls'] += 1

    if total_entries:
        now_str = datetime.datetime.now().strftime('%H:%M:%S')
        active = sum(1 for entries in results if entries)
        print(f"[TOS] {now_str}  本轮{len(symbols)}只共{total_entries}条新成交  活跃{active}只")


def _tos_poll_loop():
    r = get_redis()
    if r is None:
        print("[TOS] Redis 未连接,无法运行")
        return
    while not _stop.is_set():
        t0 = time.monotonic()
        _poll_tos_batch(r, ALL_SYMBOLS)
        elapsed = time.monotonic() - t0
        _stop.wait(max(0.0, args.tos_poll_interval - elapsed))


# ══════════════════════════════════════════════
# 6. K线合成
# ══════════════════════════════════════════════

def _bar_start(ts: float) -> float:
    """该时间戳所属K线的起始秒(向下对齐到 bar_secs)。"""
    return ts - (ts % args.bar_secs)


def _build_bar_from_trades(bs: float, trades: list) -> dict:
    """从该分钟内的所有成交聚合出一根真实K线。"""
    prices = [p for _, p, _ in trades]
    sizes = [s for _, _, s in trades]
    vol = sum(sizes)
    # VWAP = sum(price * size) / sum(size); 若 vol=0 用算术均值兜底(理论不会发生)
    if vol > 0:
        vwap = sum(p * s for _, p, s in trades) / vol
    else:
        vwap = sum(prices) / len(prices)
    return {
        't': bs,
        'o': prices[0],
        'h': max(prices),
        'l': min(prices),
        'c': prices[-1],
        'vol': vol,
        'trades': len(trades),
        'vwap': round(vwap, 6),
        'synthetic': False,
    }


def _build_synthetic_bar(bs: float, last_close: float) -> dict:
    """无成交分钟的平盘补bar。"""
    return {
        't': bs,
        'o': last_close, 'h': last_close, 'l': last_close, 'c': last_close,
        'vol': 0,
        'trades': 0,
        'vwap': None,
        'synthetic': True,
    }


def build_bars():
    """把 _tos 缓冲里已"安全关账"的分钟聚合成K线,推入 _pending_bars 队列。

    关账时机: 只关闭 bar_time + bar_secs + grace_secs <= now 的bar
    (--grace-secs 保留迟到成交的容忍窗口)。

    无成交分钟由 build_bars 内部按 bar_secs 步进扫描补 synthetic 平盘K线,
    确保 _pending_bars 里同一股票的bar按时间连续。
    """
    now = time.time()
    # 安全关账截止时间:已过了grace期的最后一根bar
    safe_cutoff = _bar_start(now - args.grace_secs)
    # safe_cutoff 这根bar的起始时间已经是过了grace期的最近一根,
    # 即所有 bar_start < safe_cutoff 的bar都已确定关账;
    # bar_start == safe_cutoff 的那一根还在grace期内,本轮不处理。

    for sym in ALL_SYMBOLS:
        # 取该股票安全截止之前的所有成交,从缓冲里剔除
        with _tos_lock:
            buf = list(_tos[sym])
            keep = deque((tup for tup in buf if _bar_start(tup[0]) >= safe_cutoff),
                         maxlen=20000)
            _tos[sym] = keep

        # 已可关账的成交按 bar_start 分组
        groups: dict = defaultdict(list)
        for ts, price, size in buf:
            bs = _bar_start(ts)
            if bs < safe_cutoff:
                groups[bs].append((ts, price, size))

        with _last_bar_time_lock:
            last_t = _last_bar_time.get(sym)
        with _last_close_lock:
            last_close = _last_close.get(sym)

        # 决定本轮扫描起点:
        #   - 已生成过K线: 从其下一格继续(用来补中间的synthetic gap)
        #   - 从未生成过K线: 从本轮最早的真实成交所在格开始
        #   - 从未生成过K线 且 本轮也无成交: 跳过(无基准且无数据)
        if last_t is not None:
            start_t = last_t + args.bar_secs
        elif groups:
            start_t = min(groups.keys())
        else:
            continue

        new_bars = []
        t = start_t
        while t < safe_cutoff:
            if t in groups:
                bar = _build_bar_from_trades(t, groups[t])
                last_close = bar['c']
            else:
                if last_close is None:
                    # 没有基准价,跳过本格(这种情况只可能出现在 start_t < min(groups)
                    # 且 last_t 是 None 时,理论上 start_t 已经设为 min(groups)
                    # 不会进这个分支,这里只是双重保险)
                    t += args.bar_secs
                    continue
                bar = _build_synthetic_bar(t, last_close)
            new_bars.append(bar)
            t += args.bar_secs

        # 处理乱序到达 < start_t 的成交(极少见,直接追加为真实bar不补synthetic)
        stray_bs = sorted(bs for bs in groups if bs < start_t)
        for bs in stray_bs:
            new_bars.append(_build_bar_from_trades(bs, groups[bs]))

        if not new_bars:
            continue

        new_bars.sort(key=lambda b: b['t'])

        with _pending_lock:
            _pending_bars[sym].extend(new_bars)
        with _last_bar_time_lock:
            _last_bar_time[sym] = new_bars[-1]['t']
        # 只用真实bar更新last_close,synthetic自己不会改变基准价
        real_bars = [b for b in new_bars if not b['synthetic']]
        if real_bars:
            with _last_close_lock:
                _last_close[sym] = real_bars[-1]['c']

        with _stats_lock:
            _stats['bars_built'] += len(new_bars)
            _stats['bars_synthetic'] += sum(1 for b in new_bars if b['synthetic'])


# ══════════════════════════════════════════════
# 7. 数据库写入
# ══════════════════════════════════════════════

_db_conn = None
_db_lock = threading.Lock()
# 已确认存在的分区(symbol的trade_date级别),避免每次insert都CREATE
_known_partitions: set = set()
_partition_lock = threading.Lock()


def _get_db():
    global _db_conn
    if not HAS_DB:
        return None
    if _db_conn is not None:
        try:
            _db_conn.execute("SELECT 1")
            return _db_conn
        except Exception:
            try: _db_conn.close()
            except Exception: pass
            _db_conn = None
    try:
        _db_conn = psycopg.connect(
            host=args.db_host, port=args.db_port,
            dbname=args.db_name, user=args.db_user,
            password=args.db_pass, connect_timeout=5,
            sslmode='disable', autocommit=True,
        )
        print(f"[DB] 连接成功: {args.db_host}:{args.db_port}/{args.db_name}")
        return _db_conn
    except Exception as e:
        print(f"[DB] 连接失败: {e}")
        return None


def _ensure_partition(conn, trade_date: datetime.date):
    """确保某个trade_date的分区存在。已确认过的trade_date直接跳过(本进程缓存)。

    本函数同时被两条路径调用:
      1. _flush_pending_bars 中按需触发(兜底,防止任何未预创建的日期落库出错)
      2. _partition_maintenance_loop 定时预创建当日和次日的分区(主路径,
         避免跨夜瞬间因DDL阻塞首次落库)
    """
    if trade_date in _known_partitions:
        return
    with _partition_lock:
        if trade_date in _known_partitions:
            return
        part_name = f"minute_bars_{trade_date.strftime('%Y%m%d')}"
        start = trade_date
        end = trade_date + datetime.timedelta(days=1)
        sql = (f'CREATE TABLE IF NOT EXISTS market_data."{part_name}" '
               f'PARTITION OF market_data.minute_bars '
               f"FOR VALUES FROM ('{start.isoformat()}') TO ('{end.isoformat()}')")
        try:
            conn.execute(sql)
            _known_partitions.add(trade_date)
            print(f"[DB] 分区已就绪: {part_name}")
        except Exception as e:
            # 极少数情况下并发CREATE可能冲突,失败不抛出,下次重试
            print(f"[DB] 创建分区 {part_name} 失败: {e}")


def _partition_maintenance_loop():
    """每日分区维护线程:
       - 启动时立即创建今天和明天的分区
       - 此后每 --partition-check-interval 秒(默认3600=1小时)检查一次
       - 跨夜后"今天"和"明天"自动滚动,旧分区无需删除(分区表的归档/清理
         是另一个独立的运维操作,不在本程序职责内)
       - _known_partitions 缓存的日期不会自动剔除(累积速度每天1条,
         长期运行也不会成为内存问题)
    """
    while not _stop.is_set():
        try:
            with _db_lock:
                conn = _get_db()
                if conn is not None:
                    today = datetime.date.today()
                    tomorrow = today + datetime.timedelta(days=1)
                    _ensure_partition(conn, today)
                    _ensure_partition(conn, tomorrow)
        except Exception as e:
            print(f"[DB] 分区维护失败: {e}")
        _stop.wait(args.partition_check_interval)


_INSERT_BAR = """
INSERT INTO market_data.minute_bars
    (symbol, trade_date, bar_time,
     open, high, low, close, volume, trade_count, vwap, synthetic)
VALUES
    (%(symbol)s, %(trade_date)s, %(bar_time)s,
     %(open)s, %(high)s, %(low)s, %(close)s,
     %(volume)s, %(trade_count)s, %(vwap)s, %(synthetic)s)
ON CONFLICT (symbol, trade_date, bar_time) DO NOTHING
"""


def _flush_pending_bars():
    """从 _pending_bars 队列里取出所有bar,按 trade_date 分组,逐分区批量insert。"""
    if not HAS_DB:
        return
    # 一次性把队列里所有 pending bar 转移到本地,清空队列
    with _pending_lock:
        snapshot = {sym: bars[:] for sym, bars in _pending_bars.items() if bars}
        for sym in snapshot:
            _pending_bars[sym] = []

    if not snapshot:
        return

    # 展平 & 按 trade_date 分组(分区表 INSERT 需要先确保对应分区存在)
    by_date: dict = defaultdict(list)
    for sym, bars in snapshot.items():
        for b in bars:
            dt = datetime.datetime.fromtimestamp(b['t'])
            by_date[dt.date()].append({
                'symbol': sym,
                'trade_date': dt.date(),
                'bar_time': dt,
                'open':  b['o'], 'high': b['h'], 'low': b['l'], 'close': b['c'],
                'volume': b['vol'],
                'trade_count': b['trades'],
                'vwap': b['vwap'],
                'synthetic': b['synthetic'],
            })

    with _db_lock:
        conn = _get_db()
        if conn is None:
            # 落库失败,把bar放回pending队列以待下次重试,避免数据丢失
            with _pending_lock:
                for sym, bars in snapshot.items():
                    _pending_bars[sym] = bars + _pending_bars[sym]
            return

        total = 0
        for trade_date, rows in by_date.items():
            _ensure_partition(conn, trade_date)
            # 分批 executemany,单批不超过 batch_size,避免单条过大的语句
            for i in range(0, len(rows), args.batch_size):
                chunk = rows[i:i + args.batch_size]
                try:
                    with conn.cursor() as cur:
                        cur.executemany(_INSERT_BAR, chunk)
                    total += len(chunk)
                    # 落库成功后加入待发布队列
                    with _pending_publish_lock:
                        _pending_publish_queue.extend(chunk)
                except Exception as e:
                    print(f"[DB] 批量insert失败 {trade_date} {len(chunk)}条: {e}")
                    with _stats_lock:
                        _stats['db_errors'] += 1

        if total:
            with _stats_lock:
                _stats['bars_flushed'] += total
            print(f"[DB] 落库 {total} 根K线 (覆盖 {len(by_date)} 个交易日)")


def _flush_loop():
    while not _stop.is_set():
        _stop.wait(args.flush_interval)
        if _stop.is_set():
            break
        try:
            _flush_pending_bars()
        except Exception as e:
            print(f"[DB] flush异常: {e}")
            traceback.print_exc()

def _publish_to_redis_loop():
    """将已落库的 K 线发布到 Redis 单一 Stream 中,失败时保留在队列重试。"""
    stream_key = f"{PFX}:bars"
    while not _stop.is_set():
        _stop.wait(1.0)
        with _pending_publish_lock:
            if not _pending_publish_queue:
                continue
            # 取出最多 5000 条发布
            items_to_publish = list(itertools.islice(_pending_publish_queue, 5000))
            
        r = get_redis()
        if r is None:
            continue
            
        try:
            pipe = r.pipeline(transaction=False)
            for item in items_to_publish:
                fields = {
                    "symbol": item['symbol'],
                    "bar_time": item['bar_time'].isoformat(),
                    "open": str(item['open']),
                    "high": str(item['high']),
                    "low": str(item['low']),
                    "close": str(item['close']),
                    "volume": str(item['volume']),
                    "trade_count": str(item['trade_count']),
                    "vwap": str(item['vwap']) if item['vwap'] is not None else "",
                    "synthetic": str(item['synthetic']).lower()
                }
                pipe.xadd(stream_key, fields, maxlen=args.bar_stream_maxlen)
            pipe.execute()
            
            # 发布成功，从队列移除
            with _pending_publish_lock:
                for _ in range(len(items_to_publish)):
                    _pending_publish_queue.popleft()
        except Exception as e:
            print(f"[Redis] 发布Bar事件失败: {e}")
            # 失败不移除队列，下次重试


# ══════════════════════════════════════════════
# 8. 启动时续传:从DB恢复每只股票最后一根bar的位置
# ══════════════════════════════════════════════

def _restore_state_from_db():
    """启动时查询 DB,把每只股票当日最后一根bar的时间和收盘价加载到内存,
    这样 build_bars 会从那一根之后继续生成,不会有断点也不会有重复
    (主键 ON CONFLICT 兜底)。

    用单次窗口函数查询替代N次单股票查询,即使全市场上万只也能秒级完成。
    """
    if not HAS_DB or not ALL_SYMBOLS:
        return
    with _db_lock:
        conn = _get_db()
        if conn is None:
            print("[续传] DB连接失败,无法恢复状态,从空白开始")
            return
        today = datetime.date.today()
        # 分区由 _partition_maintenance_loop 统一维护,这里不再单独触发
        try:
            # 用 DISTINCT ON 拿到每只股票当日最后一根真实bar
            sql = """
                SELECT DISTINCT ON (symbol)
                       symbol, bar_time, close, synthetic
                  FROM market_data.minute_bars
                 WHERE trade_date = %s
                   AND symbol = ANY(%s)
                 ORDER BY symbol, bar_time DESC
            """
            with conn.cursor() as cur:
                cur.execute(sql, (today, ALL_SYMBOLS))
                rows = cur.fetchall()
        except Exception as e:
            print(f"[续传] 查询失败: {e},从空白开始")
            return

    restored_t, restored_c = 0, 0
    for sym, bar_time, close, synthetic in rows:
        bs = bar_time.timestamp()
        with _last_bar_time_lock:
            _last_bar_time[sym] = bs
        restored_t += 1
        # 只用真实bar的close作为补synthetic的基准
        if not synthetic and close is not None:
            with _last_close_lock:
                _last_close[sym] = float(close)
            restored_c += 1

    print(f"[续传] 从DB恢复 {restored_t} 只股票的最后bar位置, "
          f"其中 {restored_c} 只有真实收盘价基准")


# ══════════════════════════════════════════════
# 9. 主循环
# ══════════════════════════════════════════════

def _bar_loop():
    """每秒尝试合成一次K线(grace期到的bar才会真正关账落入pending队列)。"""
    while not _stop.is_set():
        time.sleep(1)
        try:
            build_bars()
        except Exception as e:
            print(f"[Bar] 合成异常: {e}")
            traceback.print_exc()


def _status_loop():
    last_polls = 0
    while not _stop.is_set():
        _stop.wait(args.status_interval)
        if _stop.is_set():
            break
        with _stats_lock:
            polls = _stats['tos_polls']
            built = _stats['bars_built']
            synth = _stats['bars_synthetic']
            flushed = _stats['bars_flushed']
            errors = _stats['db_errors']
        with _tos_lock:
            tos_active = sum(1 for v in _tos.values() if v)
        with _pending_lock:
            pending = sum(len(v) for v in _pending_bars.values())
        with _pending_publish_lock:
            pending_pub = len(_pending_publish_queue)
        delta_polls = polls - last_polls
        last_polls = polls
        now_str = datetime.datetime.now().strftime('%H:%M:%S')
        print(f"[状态 {now_str}]  TOS轮询 +{delta_polls}  "
              f"K线累计 {built}(synthetic {synth})  "
              f"已落库 {flushed}  待落库 {pending}  待发布 {pending_pub}  "
              f"TOS缓冲活跃 {tos_active}只  DB错误 {errors}")


# ══════════════════════════════════════════════
# 10. 入口
# ══════════════════════════════════════════════

def main():
    print("=" * 60)
    print("  分钟K线采集程序 (Minute Bars Recorder)")
    print(f"  Redis:        {args.redis_host}:{args.redis_port}/{args.redis_db}  前缀={PFX}")
    print(f"  DB:           {args.db_host}:{args.db_port}/{args.db_name}")
    print(f"  白名单:       {len(ALL_SYMBOLS)} 只")
    print(f"  K线粒度:      {args.bar_secs}秒")
    print(f"  TOS轮询:      每{args.tos_poll_interval}s")
    print(f"  落库间隔:     每{args.flush_interval}s, batch={args.batch_size}")
    print(f"  关账grace:    {args.grace_secs}s")
    print(f"  历史回溯:     {args.backfill_lookback_secs}s")
    print(f"  分区维护:     启动时建当日+次日, 之后每{args.partition_check_interval:.0f}s 滚动检查")
    print("=" * 60)

    if not HAS_DB:
        print("错误: 缺少 psycopg,无法运行")
        sys.exit(1)
    if not HAS_REDIS:
        print("错误: 缺少 redis,无法运行")
        sys.exit(1)
    if not ALL_SYMBOLS:
        print("错误: 白名单为空,无事可做")
        sys.exit(1)

    # 验证 Redis 连接
    r = get_redis()
    try:
        r.ping()
        print(f"[Redis] 连接成功")
    except Exception as e:
        print(f"[Redis] 连接失败: {e}")
        sys.exit(1)

    if check_hub_alive():
        print("[Redis] 检测到 ppro8_feed_hub 心跳正常")
    else:
        print("[警告] 未检测到 ppro8_feed_hub 心跳,行情数据可能为空或过期")

    # 初始化 DB 连接
    conn = _get_db()
    if conn is None:
        print("错误: DB连接失败,无法运行")
        sys.exit(1)

    ensure_market_tables(conn, minute_bars=True)

    # 启动时立即同步创建当日和次日分区,确保 _restore_state_from_db 和首次落库
    # 都能找到分区。这一步阻塞执行(几十毫秒),完成后再启动周期性维护线程。
    today = datetime.date.today()
    _ensure_partition(conn, today)
    _ensure_partition(conn, today + datetime.timedelta(days=1))

    _restore_state_from_db()

    threads = [
        threading.Thread(target=_partition_maintenance_loop, daemon=True, name='Partition'),
        threading.Thread(target=_tos_poll_loop,              daemon=True, name='TosPoll'),
        threading.Thread(target=_bar_loop,                   daemon=True, name='Bar'),
        threading.Thread(target=_flush_loop,                 daemon=True, name='Flush'),
        threading.Thread(target=_publish_to_redis_loop,      daemon=True, name='RedisPub'),
        threading.Thread(target=_status_loop,                daemon=True, name='Status'),
        threading.Thread(target=_heartbeat_check_loop,       daemon=True, name='Heartbeat'),
    ]
    for t in threads:
        t.start()

    print("运行中,按 Ctrl+C 停止...\n")
    try:
        while not _stop.is_set():
            time.sleep(1)
    except KeyboardInterrupt:
        print("\n停止中...")
        _stop.set()

        # 退出前再做一次最终flush,确保pending队列里的bar都落库
        print("最终落库 pending bars...")
        try:
            _flush_pending_bars()
        except Exception as e:
            print(f"[退出] 最终flush失败: {e}")

        with _stats_lock:
            built = _stats['bars_built']
            flushed = _stats['bars_flushed']
            errors = _stats['db_errors']
        print(f"\n{'='*60}")
        print(f"  K线生成: {built} 根  已落库: {flushed} 根  DB错误: {errors}")
        print(f"{'='*60}")


if __name__ == '__main__':
    main()
