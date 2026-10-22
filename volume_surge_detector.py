"""
成交量突然放量检测程序 (Redis 消费版)

不直接向 PPro8 发送 Register/SetOutput/Deregister，也不绑定 UDP 端口监听
TOS —— 这些只有 ppro8_feed_hub.py 一个进程会做(原因见该文件的说明: PPro8
的订阅命令只用 symbol+feedtype 定位，没有客户端标识字段，多进程并发调用
时无法确认服务端是否按调用者隔离状态，为避免冲突统一收口到一个进程)。

数据流:
    ppro8_feed_hub.py
        ↓ 写入 Redis (ppro8:tos:{symbol} Stream: price/size/ts/...)
    本程序每 --interval 秒批量读取全部白名单的新增TOS成交(增量游标,
    跟 active_trading_detector.py 一样用 XRANGE，避免重复处理同一条)
        ↓ 本地维护每只股票最近 baseline-secs 内的(成交时刻,成交量)列表
    判定: 把这段历史切成两段——
        近期窗口  [now-recent_secs, now]            -> 近期成交速率(股/秒)
        基准窗口  [now-baseline_secs, now-recent_secs] -> 基准成交速率(股/秒)
    比值 = 近期速率 / 基准速率 ≥ --ratio  且  近期成交量 ≥ --min-volume
        即判定"放量"(基准窗口完全没有成交时,只要近期成交量达标也直接判定,
        不需要除以零)
        ↓ 与表中现有记录比较: 新放量的 INSERT，不再放量的 DELETE，
          仍放量的 UPDATE(不做无意义的全表重写，跟 active_trading_detector.py
          同一套增量同步策略)
    PostgreSQL  market_data.volume_surge_symbols (只保留当前放量的股票)

用法:
    python volume_surge_detector.py --file BL.txt
    python volume_surge_detector.py --file BL.txt --ratio 5 --min-volume 500
    python volume_surge_detector.py --file BL.txt --recent-secs 60 --baseline-secs 1800

依赖:
    pip install redis psycopg2-binary

环境变量 (可选，覆盖默认值):
    DB_HOST / DB_PORT / DB_NAME / DB_USER / DB_PASSWORD
    REDIS_HOST / REDIS_PORT / REDIS_PASSWORD
"""

import os
import sys
import time
import signal
import argparse
import datetime
import threading
from collections import deque
from typing import Optional

try:
    import redis
    HAS_REDIS = True
except ImportError:
    HAS_REDIS = False
    print("错误: 未找到 redis 库，无法读取行情数据。pip install redis")

try:
    import psycopg2
    import psycopg2.extras
    HAS_PSYCOPG2 = True
except ImportError:
    HAS_PSYCOPG2 = False
    print("警告: 未找到 psycopg2，DB 写入不可用。pip install psycopg2-binary")

# ══════════════════════════════════════════════
# 1. 参数
# ══════════════════════════════════════════════

parser = argparse.ArgumentParser(description='成交量突然放量检测程序(Redis消费版)')
parser.add_argument('--file',          type=str, required=True,  help='股票白名单 txt 文件')
parser.add_argument('--recent-secs',   type=float, default=60.0,   help='近期窗口秒数(默认60秒)')
parser.add_argument('--baseline-secs', type=float, default=1800.0, help='基准窗口总秒数(含近期窗口,默认30分钟)')
parser.add_argument('--ratio',         type=float, default=5.0,    help='近期速率/基准速率 达到此倍数算放量(默认5倍)')
parser.add_argument('--min-volume',    type=int,   default=500,    help='近期窗口最低成交量门槛(默认500股,过滤冷门股票噪音)')
parser.add_argument('--interval',      type=float, default=1.0,    help='检测刷新间隔秒(默认1秒)')
parser.add_argument('--table',         type=str, default='market_data.volume_surge_symbols',
                    help='目标表名(含schema)')
# Redis 连接(读取 ppro8_feed_hub.py 写入的行情快照)
parser.add_argument('--redis-host',     type=str, default=os.getenv('REDIS_HOST', '127.0.0.1'))
parser.add_argument('--redis-port',     type=int, default=int(os.getenv('REDIS_PORT', '6379')))
parser.add_argument('--redis-db',       type=int, default=0)
parser.add_argument('--redis-password', type=str, default=os.getenv('REDIS_PASSWORD', None))
parser.add_argument('--key-prefix',     type=str, default='ppro8', help='Redis key 前缀(需与hub一致)')
args = parser.parse_args()

if args.recent_secs >= args.baseline_secs:
    print(f"错误: --baseline-secs({args.baseline_secs}) 必须大于 --recent-secs({args.recent_secs})，"
          f"基准窗口要排除近期窗口之后还有剩余长度")
    sys.exit(1)

PFX = args.key_prefix

DB_CONFIG = {
    'host':     os.getenv('DB_HOST',     'localhost'),
    'port':     int(os.getenv('DB_PORT', '5432')),
    'dbname':   os.getenv('DB_NAME',     'ppro8_market_data'),
    'user':     os.getenv('DB_USER',     'postgres'),
    'password': os.getenv('DB_PASSWORD', 'postgres'),
    'connect_timeout': 10,
}

_stop = False

def _handle_signal(signum, _frame):
    global _stop
    _stop = True

signal.signal(signal.SIGINT, _handle_signal)
signal.signal(signal.SIGTERM, _handle_signal)

def _ts() -> str:
    return datetime.datetime.now().strftime('%H:%M:%S')

# ══════════════════════════════════════════════
# 2. 白名单
# ══════════════════════════════════════════════

def load_symbols() -> list:
    path = args.file
    if not os.path.exists(path):
        print(f"白名单文件不存在: {path}")
        sys.exit(1)
    for enc in ('utf-8-sig', 'utf-8', 'gbk'):
        try:
            with open(path, 'r', encoding=enc) as f:
                syms = [
                    line.strip().split(',')[0].strip().upper()
                    for line in f
                    if line.strip() and not line.startswith('#')
                ]
            print(f"白名单: {path}  {len(syms)} 只")
            return syms
        except UnicodeDecodeError:
            continue
    print(f"无法识别白名单文件编码: {path}")
    sys.exit(1)

# ══════════════════════════════════════════════
# 3. Redis 连接
# ══════════════════════════════════════════════

_redis_client: Optional['redis.Redis'] = None

def get_redis() -> Optional['redis.Redis']:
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
    """检查 ppro8_feed_hub.py 心跳，判断数据来源是否仍在更新。"""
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

# ══════════════════════════════════════════════
# 4. 本地状态: 每只股票最近 baseline_secs 内的(成交时刻,成交量)
# ══════════════════════════════════════════════
# 跟 active_trading_detector.py 一样用 Stream 游标增量读取，避免重复处理
# 同一条成交。deque 里存 (ts, size) 而不是只存 ts，因为这里要按量统计，
# 不是按次数统计。

_trade_records: dict = {}      # symbol -> deque[(ts, size)]
_trade_records_lock = threading.Lock()

_tos_cursor: dict = {}         # symbol -> 上次读到的 Stream entry-id
_tos_cursor_lock = threading.Lock()

def _poll_tos_batch(r: 'redis.Redis', symbols: list):
    """批量读取这批股票自上次游标之后的新增TOS成交，更新 _trade_records。"""
    with _tos_cursor_lock:
        cursors = {s: _tos_cursor.get(s, '0') for s in symbols}
    pipe = r.pipeline(transaction=False)
    for sym in symbols:
        last_id = cursors[sym]
        start = '0' if last_id == '0' else f"{int(last_id.split('-')[0])}-{int(last_id.split('-')[1]) + 1}"
        pipe.xrange(f"{PFX}:tos:{sym}", min=start, max='+', count=2000)
    try:
        results = pipe.execute()
    except Exception as e:
        print(f"[{_ts()}] Redis 读取失败: {e}")
        return

    new_cursors = {}
    with _trade_records_lock:
        for sym, entries in zip(symbols, results):
            if not entries:
                continue
            if sym not in _trade_records:
                _trade_records[sym] = deque()
            for entry_id, fields in entries:
                try:
                    ts = float(fields.get('ts', 0) or 0)
                    size = int(float(fields.get('size', 0) or 0))
                except (ValueError, TypeError):
                    continue
                if ts <= 0 or size <= 0:
                    continue
                _trade_records[sym].append((ts, size))
            new_cursors[sym] = entries[-1][0]

    if new_cursors:
        with _tos_cursor_lock:
            _tos_cursor.update(new_cursors)

def _prune_and_measure(now: float) -> dict:
    """清掉所有股票超过 baseline_secs 的旧记录，按近期/基准两段窗口分别
    累计成交量，返回 {symbol: (recent_volume, baseline_volume)}。
    baseline_volume 不含近期窗口那一段，两段窗口互不重叠。
    """
    cutoff_baseline = now - args.baseline_secs
    cutoff_recent = now - args.recent_secs
    out = {}
    with _trade_records_lock:
        for sym, records in _trade_records.items():
            while records and records[0][0] < cutoff_baseline:
                records.popleft()
            if not records:
                continue
            recent_vol = 0
            baseline_vol = 0
            for ts, size in records:
                if ts >= cutoff_recent:
                    recent_vol += size
                else:
                    baseline_vol += size
            if recent_vol > 0 or baseline_vol > 0:
                out[sym] = (recent_vol, baseline_vol)
    return out

def _tos_poll_loop(symbols: list):
    """后台线程：定时批量读取全部白名单股票的新增TOS成交。"""
    r = get_redis()
    if r is None:
        print("[TOS] Redis 未连接，无法读取成交数据")
        return
    BATCH = 200
    while not _stop:
        t0 = time.monotonic()
        for i in range(0, len(symbols), BATCH):
            if _stop:
                break
            _poll_tos_batch(r, symbols[i:i + BATCH])
        elapsed = time.monotonic() - t0
        time.sleep(max(0.0, min(args.interval, 1.0) - elapsed))

# ══════════════════════════════════════════════
# 5. 数据库连接 & 建表
# ══════════════════════════════════════════════

_db_conn = None

def get_db_conn():
    global _db_conn
    if _db_conn is not None:
        try:
            if not _db_conn.closed:
                _db_conn.cursor().execute('SELECT 1')
                return _db_conn
        except Exception:
            try: _db_conn.close()
            except Exception: pass
            _db_conn = None

    if not HAS_PSYCOPG2:
        print("错误: psycopg2 未安装，无法写入数据库")
        return None
    try:
        _db_conn = psycopg2.connect(**DB_CONFIG)
        _db_conn.autocommit = False
        print(f"[{_ts()}] DB 连接成功: {DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['dbname']}")
        return _db_conn
    except Exception as e:
        print(f"[{_ts()}] DB 连接失败: {e}")
        return None

CREATE_TABLE_SQL = """
CREATE SCHEMA IF NOT EXISTS market_data;

CREATE TABLE IF NOT EXISTS {table} (
    symbol             VARCHAR(20)  NOT NULL,
    recent_volume      BIGINT       NOT NULL,
    baseline_volume    BIGINT       NOT NULL,
    ratio              NUMERIC(12,2),         -- 基准量为0时为NULL(视为"无穷大"放量，而不是写一个虚假的大数)
    recent_secs        INTEGER      NOT NULL,
    baseline_secs      INTEGER      NOT NULL,
    first_detected_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at         TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    PRIMARY KEY (symbol)
);
"""

def ensure_table(conn):
    try:
        with conn.cursor() as cur:
            cur.execute(CREATE_TABLE_SQL.format(table=args.table))
        conn.commit()
        print(f"[{_ts()}] 表已就绪: {args.table}")
    except Exception as e:
        print(f"[{_ts()}] 建表失败: {e}")
        conn.rollback()

# ══════════════════════════════════════════════════════════════════
# 6. 同步放量股票集合进数据库
# ══════════════════════════════════════════════════════════════════
# 策略跟 active_trading_detector.py 一致: 只对"状态发生变化"的股票做写
# 操作，不做全表重写。

UPSERT_SQL = """
INSERT INTO {table} (symbol, recent_volume, baseline_volume, ratio,
                      recent_secs, baseline_secs, first_detected_at, updated_at)
VALUES %s
ON CONFLICT (symbol) DO UPDATE SET
    recent_volume   = EXCLUDED.recent_volume,
    baseline_volume = EXCLUDED.baseline_volume,
    ratio           = EXCLUDED.ratio,
    updated_at      = EXCLUDED.updated_at
"""

DELETE_SQL = "DELETE FROM {table} WHERE symbol = ANY(%s)"

_prev_surging: set = set()   # 上一轮判定为放量的股票集合(本地缓存,避免每轮查表)

def sync_surging_symbols(conn, surging: dict) -> tuple:
    """surging: {symbol: (recent_volume, baseline_volume, ratio_or_None)}，
    只含已经判定为放量的(过滤逻辑在外层做)。返回 (新增数, 更新数, 删除数)。
    """
    global _prev_surging
    now_active = set(surging.keys())
    newly = now_active - _prev_surging
    still = now_active & _prev_surging
    gone = _prev_surging - now_active

    now_dt = datetime.datetime.now(datetime.timezone.utc)

    try:
        with conn.cursor() as cur:
            if gone:
                cur.execute(DELETE_SQL.format(table=args.table), (list(gone),))

            upsert_syms = newly | still
            if upsert_syms:
                values = [
                    (sym, surging[sym][0], surging[sym][1], surging[sym][2],
                     int(args.recent_secs), int(args.baseline_secs), now_dt, now_dt)
                    for sym in upsert_syms
                ]
                psycopg2.extras.execute_values(
                    cur, UPSERT_SQL.format(table=args.table), values, page_size=500,
                )
        conn.commit()
    except Exception as e:
        print(f"[{_ts()}] 同步失败: {e}")
        try: conn.rollback()
        except Exception: pass
        return 0, 0, 0

    _prev_surging = now_active
    return len(newly), len(still), len(gone)

# ══════════════════════════════════════════════
# 7. 主循环
# ══════════════════════════════════════════════

def run_once(conn, round_num: int):
    t0 = time.monotonic()
    now = time.time()
    measured = _prune_and_measure(now)

    baseline_dur = args.baseline_secs - args.recent_secs
    surging = {}
    for sym, (recent_vol, baseline_vol) in measured.items():
        if recent_vol < args.min_volume:
            continue
        recent_rate = recent_vol / args.recent_secs
        if baseline_vol <= 0:
            # 基准窗口完全没有成交：之前没人交易，现在突然冒出成交量，
            # 这本身就是放量信号，不需要算比值(除以零也没意义)。
            surging[sym] = (recent_vol, baseline_vol, None)
            continue
        baseline_rate = baseline_vol / baseline_dur
        ratio = recent_rate / baseline_rate
        if ratio >= args.ratio:
            surging[sym] = (recent_vol, baseline_vol, round(ratio, 2))

    n_new = n_upd = n_del = 0
    if conn is not None:
        n_new, n_upd, n_del = sync_surging_symbols(conn, surging)

    elapsed = time.monotonic() - t0
    print(f"[{_ts()}] 第{round_num}轮  放量{len(surging)}只  "
          f"新增{n_new} 持续{n_upd} 移除{n_del}  耗时{elapsed:.3f}s")

def main():
    print("=" * 60)
    print("  成交量突然放量检测程序 (Redis 消费版)")
    print(f"  Redis: {args.redis_host}:{args.redis_port}/{args.redis_db}  前缀={PFX}")
    print(f"  DB:    {DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['dbname']}")
    print(f"  表:    {args.table}")
    print(f"  规则:  近期{args.recent_secs:.0f}秒成交速率 / 基准{args.baseline_secs:.0f}秒(扣除近期段)成交速率 "
          f"≥ {args.ratio} 倍，且近期成交量 ≥ {args.min_volume}")
    print(f"  检测间隔: {args.interval}s")
    print("=" * 60)

    symbols = load_symbols()

    r = get_redis()
    if r is None:
        print("未安装 redis 库，无法运行")
        sys.exit(1)
    try:
        r.ping()
        print(f"[{_ts()}] Redis 连接成功")
    except Exception as e:
        print(f"[{_ts()}] Redis 连接失败: {e}")
        sys.exit(1)

    if check_hub_alive():
        print(f"[{_ts()}] 检测到 ppro8_feed_hub 心跳正常")
    else:
        print(f"[{_ts()}] 警告: 未检测到 ppro8_feed_hub 心跳，"
              f"行情数据可能为空或已过期。请确认 ppro8_feed_hub.py 正在运行，"
              f"且 --redis-host/--key-prefix 与本程序一致。")

    conn = get_db_conn()
    if conn is not None:
        ensure_table(conn)
    else:
        print(f"[{_ts()}] 警告: DB 连接失败，结果将无法写入")

    # 后台线程持续拉取TOS增量
    poll_thread = threading.Thread(target=_tos_poll_loop, args=(symbols,),
                                    daemon=True, name='TosPoll')
    poll_thread.start()

    print(f"[{_ts()}] 运行中，按 Ctrl+C 停止...")
    print(f"[{_ts()}] 注意: 程序刚启动时基准窗口({args.baseline_secs:.0f}秒)数据还没攒够，"
          f"前几分钟的判定可能不准，需要先攒够基准窗口长度的历史才稳定\n")

    round_num = 0
    while not _stop:
        round_num += 1
        conn = get_db_conn()  # 自动重连
        run_once(conn, round_num)
        for _ in range(int(args.interval * 10)):
            if _stop:
                break
            time.sleep(0.1)

    print(f"\n[{_ts()}] 已停止，共运行 {round_num} 轮")

if __name__ == '__main__':
    main()
