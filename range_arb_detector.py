"""
区间套利检测程序 (Redis 消费版)

检测在低流动性环境下形成稳定价格区间、可被反复套利的股票。

检测逻辑:
    从 ppro8_feed_hub.py 通过 Redis Stream 读取 TOS 逐笔成交，维护每只股票
    滚动窗口内的成交记录，实时计算以下指标并判定是否进入"区间震荡套利模式":

    1. 活跃度突变: 前 quiet_secs 秒极少成交 → 近 active_secs 秒突然活跃
    2. 区间形成: 价格在 [low, high] 之间反复触及上下沿(各 ≥ 2次)且无突破
    3. 区间利润空间: high - low ≥ min_range_dollars
    4. Tick 方向翻转: uptick/downtick 交替出现(不是单边趋势)
    5. 相同 size 重复: 同一 size 在买卖两侧出现(同一交易员的签名)

    满足条件即推送 alert 并写入 PostgreSQL。

数据流:
    ppro8_feed_hub.py
        ↓ Redis Stream (ppro8:tos:{symbol})
    本程序 → 维护滚动窗口 → 检测区间套利特征
        ↓ PostgreSQL market_data.range_arb_symbols

用法:
    python range_arb_detector.py --file BL.txt
    python range_arb_detector.py --file BL.txt --window-secs 600 --min-range 2.0 --min-touches 2

依赖:
    pip install redis psycopg2-binary
"""

import os
import sys
import time
import signal
import argparse
import datetime
import threading
from collections import deque, Counter
from typing import Optional, Dict, Tuple

try:
    import redis
    HAS_REDIS = True
except ImportError:
    HAS_REDIS = False
    print("错误: 未找到 redis 库。pip install redis")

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

parser = argparse.ArgumentParser(description='区间套利检测程序(Redis消费版)')
parser.add_argument('--file',           type=str, required=True, help='股票白名单 txt 文件')
parser.add_argument('--window-secs',    type=float, default=600.0, help='检测滚动窗口秒数(默认10分钟)')
parser.add_argument('--min-range',      type=float, default=1.5,   help='最小区间宽度美元(默认$1.50)')
parser.add_argument('--max-range',      type=float, default=8.0,   help='最大区间宽度美元(超出可能是趋势,默认$8)')
parser.add_argument('--min-touches',    type=int,   default=2,     help='上/下沿各至少触及次数(默认2)')
parser.add_argument('--min-trades',     type=int,   default=20,    help='窗口内最少成交笔数(默认20)')
parser.add_argument('--max-trades',     type=int,   default=500,   help='窗口内最大成交笔数(超出说明流动性太好,非套利环境,默认500)')
parser.add_argument('--max-volume',     type=int,   default=10000, help='窗口内最大成交量(超出排除,默认10000)')
parser.add_argument('--min-ud-ratio',   type=float, default=0.20,  help='U/D平衡度下限: min(U,D)/max(U,D)>=此值(默认0.20)')
parser.add_argument('--min-touch-sym',  type=float, default=0.25,  help='上下沿触及对称性: min(上,下)/max(上,下)>=此值(默认0.25)')
parser.add_argument('--min-reversals',  type=int,   default=3,     help='tick方向翻转最少次数(默认3)')
parser.add_argument('--touch-pct',      type=float, default=0.15,  help='上下沿触及判定: 价格距区间边界在区间宽度此比例内(默认15%)')
parser.add_argument('--quiet-secs',     type=float, default=300.0, help='活跃度突变检测: 此前N秒为静默期(默认5分钟)')
parser.add_argument('--quiet-max-trades', type=int, default=5,     help='静默期最大成交笔数(默认5)')
parser.add_argument('--interval',       type=float, default=2.0,   help='检测刷新间隔秒(默认2秒)')
parser.add_argument('--table',          type=str, default='market_data.range_arb_symbols',
                    help='目标表名(含schema)')
# Redis
parser.add_argument('--redis-host',     type=str, default=os.getenv('REDIS_HOST', '127.0.0.1'))
parser.add_argument('--redis-port',     type=int, default=int(os.getenv('REDIS_PORT', '6379')))
parser.add_argument('--redis-db',       type=int, default=0)
parser.add_argument('--redis-password', type=str, default=os.getenv('REDIS_PASSWORD', None))
parser.add_argument('--key-prefix',     type=str, default='ppro8', help='Redis key 前缀')
args = parser.parse_args()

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
# 4. 本地状态: 逐笔成交滚动窗口
# ══════════════════════════════════════════════
# 每条记录: (ts, price, size, tick_direction)

_trade_records: Dict[str, deque] = {}
_trade_records_lock = threading.Lock()

_tos_cursor: Dict[str, str] = {}
_tos_cursor_lock = threading.Lock()

def _poll_tos_batch(r: 'redis.Redis', symbols: list):
    """批量读取新增 TOS 成交，更新 _trade_records。"""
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
                    price = float(fields.get('price', 0) or 0)
                    size = int(float(fields.get('size', 0) or 0))
                    tick = fields.get('tick', '')
                except (ValueError, TypeError):
                    continue
                if ts <= 0 or price <= 0 or size <= 0:
                    continue
                _trade_records[sym].append((ts, price, size, tick))
            new_cursors[sym] = entries[-1][0]

    if new_cursors:
        with _tos_cursor_lock:
            _tos_cursor.update(new_cursors)

def _tos_poll_loop(symbols: list):
    """后台线程: 持续拉取 TOS 增量。"""
    r = get_redis()
    if r is None:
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
# 5. 区间套利检测核心逻辑
# ══════════════════════════════════════════════

def analyze_symbol(sym: str, now: float) -> Optional[dict]:
    """分析单只股票是否处于区间套利模式。
    返回 dict(检测结果) 或 None(未满足条件)。
    """
    with _trade_records_lock:
        if sym not in _trade_records:
            return None
        records = _trade_records[sym]
        # 清除超出总窗口的旧记录
        total_window = args.window_secs + args.quiet_secs
        cutoff = now - total_window
        while records and records[0][0] < cutoff:
            records.popleft()
        if not records:
            return None
        # 复制出来避免长时间持锁
        data = list(records)

    # 分为两段: 静默期(quiet) 和 活跃期(active/window)
    active_start = now - args.window_secs
    quiet_start = now - args.window_secs - args.quiet_secs

    quiet_trades = [(ts, p, s, t) for ts, p, s, t in data if quiet_start <= ts < active_start]
    active_trades = [(ts, p, s, t) for ts, p, s, t in data if ts >= active_start]

    # --- 条件1: 活跃期至少 min_trades 笔, 不超过 max_trades 笔 ---
    if len(active_trades) < args.min_trades:
        return None
    if len(active_trades) > args.max_trades:
        return None

    # --- 条件1b: 总成交量不超过 max_volume ---
    total_vol_check = sum(s for _, _, s, _ in active_trades)
    if total_vol_check > args.max_volume:
        return None

    # --- 条件2 (可选): 活跃度突变检测 ---
    # 如果静默期也很活跃，说明一直在交易，不是"突然进入"区间模式
    # 这是加分项，不作为硬性条件
    activity_surge = len(quiet_trades) <= args.quiet_max_trades

    # --- 条件3: 计算价格区间 ---
    prices = [p for _, p, _, _ in active_trades]
    range_high = max(prices)
    range_low = min(prices)
    range_width = range_high - range_low

    if range_width < args.min_range:
        return None
    if range_width > args.max_range:
        return None

    # --- 条件4: 上下沿各触及 min_touches 次 ---
    touch_band = range_width * args.touch_pct
    upper_band = range_high - touch_band
    lower_band = range_low + touch_band

    upper_touches = sum(1 for p in prices if p >= upper_band)
    lower_touches = sum(1 for p in prices if p <= lower_band)

    if upper_touches < args.min_touches or lower_touches < args.min_touches:
        return None

    # --- 条件4b: 上下沿触及对称性 ---
    touch_max = max(upper_touches, lower_touches)
    touch_min = min(upper_touches, lower_touches)
    touch_symmetry = touch_min / touch_max if touch_max > 0 else 0
    if touch_symmetry < args.min_touch_sym:
        return None

    # --- 条件5: Tick 方向翻转频率 ---
    ticks = [t for _, _, _, t in active_trades if t in ('U', 'D')]
    reversals = 0
    for i in range(1, len(ticks)):
        if ticks[i] != ticks[i - 1]:
            reversals += 1

    if reversals < args.min_reversals:
        return None

    # --- 条件5b: U/D 平衡度 ---
    up_vol = sum(s for _, _, s, t in active_trades if t == 'U')
    dn_vol = sum(s for _, _, s, t in active_trades if t == 'D')
    ud_max = max(up_vol, dn_vol)
    ud_min = min(up_vol, dn_vol)
    ud_ratio = ud_min / ud_max if ud_max > 0 else 0
    if ud_ratio < args.min_ud_ratio:
        return None

    # --- 条件6: 相同 size 重复出现(可选加分项) ---
    size_counter = Counter(s for _, _, s, _ in active_trades)
    repeated_sizes = [sz for sz, cnt in size_counter.items() if cnt >= 3 and sz > 1]

    # --- 汇总评分 ---
    score = 50
    # 加分项
    if activity_surge:
        score += 15  # 从沉寂突然进入活跃
    if upper_touches >= 3 and lower_touches >= 3:
        score += 10  # 多次触及边界
    if reversals >= 6:
        score += 10  # 频繁翻转
    if repeated_sizes:
        score += 10  # 有重复 size 签名
    if range_width >= 2.0:
        score += 5   # 利润空间充足
    if ud_ratio >= 0.40:
        score += 15  # U/D 高度均衡(真正的来回操作)
    elif ud_ratio >= 0.30:
        score += 8   # U/D 较均衡
    if len(active_trades) <= 200:
        score += 10  # 低成交笔数(流动性低,更可能是定价操纵)
    if touch_symmetry >= 0.50:
        score += 5   # 上下沿高度对称

    total_vol = sum(s for _, _, s, _ in active_trades)

    return {
        'symbol': sym,
        'range_high': round(range_high, 2),
        'range_low': round(range_low, 2),
        'range_width': round(range_width, 2),
        'upper_touches': upper_touches,
        'lower_touches': lower_touches,
        'trade_count': len(active_trades),
        'total_volume': total_vol,
        'up_volume': up_vol,
        'dn_volume': dn_vol,
        'ud_ratio': round(ud_ratio, 2),
        'touch_symmetry': round(touch_symmetry, 2),
        'reversals': reversals,
        'repeated_sizes': repeated_sizes[:5],
        'activity_surge': activity_surge,
        'score': min(score, 100),
    }

def detect_all(now: float) -> dict:
    """对所有有记录的股票执行检测。返回 {symbol: result_dict}。"""
    results = {}
    with _trade_records_lock:
        syms = list(_trade_records.keys())
    for sym in syms:
        result = analyze_symbol(sym, now)
        if result is not None:
            results[sym] = result
    return results

# ══════════════════════════════════════════════
# 6. 数据库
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
        return None
    try:
        _db_conn = psycopg2.connect(**DB_CONFIG)
        _db_conn.autocommit = False
        print(f"[{_ts()}] DB 连接成功")
        return _db_conn
    except Exception as e:
        print(f"[{_ts()}] DB 连接失败: {e}")
        return None

CREATE_TABLE_SQL = """
CREATE SCHEMA IF NOT EXISTS market_data;

CREATE TABLE IF NOT EXISTS {table} (
    symbol             VARCHAR(20)  NOT NULL,
    range_high         NUMERIC(12,2) NOT NULL,
    range_low          NUMERIC(12,2) NOT NULL,
    range_width        NUMERIC(12,2) NOT NULL,
    upper_touches      INTEGER      NOT NULL,
    lower_touches      INTEGER      NOT NULL,
    trade_count        INTEGER      NOT NULL,
    total_volume       BIGINT       NOT NULL,
    up_volume          BIGINT       NOT NULL,
    dn_volume          BIGINT       NOT NULL,
    reversals          INTEGER      NOT NULL,
    score              INTEGER      NOT NULL,
    activity_surge     BOOLEAN      NOT NULL DEFAULT FALSE,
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

UPSERT_SQL = """
INSERT INTO {table} (symbol, range_high, range_low, range_width,
                      upper_touches, lower_touches, trade_count,
                      total_volume, up_volume, dn_volume,
                      reversals, score, activity_surge,
                      first_detected_at, updated_at)
VALUES %s
ON CONFLICT (symbol) DO UPDATE SET
    range_high     = EXCLUDED.range_high,
    range_low      = EXCLUDED.range_low,
    range_width    = EXCLUDED.range_width,
    upper_touches  = EXCLUDED.upper_touches,
    lower_touches  = EXCLUDED.lower_touches,
    trade_count    = EXCLUDED.trade_count,
    total_volume   = EXCLUDED.total_volume,
    up_volume      = EXCLUDED.up_volume,
    dn_volume      = EXCLUDED.dn_volume,
    reversals      = EXCLUDED.reversals,
    score          = EXCLUDED.score,
    activity_surge = EXCLUDED.activity_surge,
    updated_at     = EXCLUDED.updated_at
"""

DELETE_SQL = "DELETE FROM {table} WHERE symbol = ANY(%s)"

_prev_detected: set = set()

def sync_results(conn, results: dict) -> tuple:
    """增量同步检测结果到数据库。返回 (新增, 更新, 移除)。"""
    global _prev_detected
    now_set = set(results.keys())
    newly = now_set - _prev_detected
    still = now_set & _prev_detected
    gone = _prev_detected - now_set

    now_dt = datetime.datetime.now(datetime.timezone.utc)

    try:
        with conn.cursor() as cur:
            if gone:
                cur.execute(DELETE_SQL.format(table=args.table), (list(gone),))
            upsert_syms = newly | still
            if upsert_syms:
                values = [
                    (sym,
                     results[sym]['range_high'], results[sym]['range_low'],
                     results[sym]['range_width'],
                     results[sym]['upper_touches'], results[sym]['lower_touches'],
                     results[sym]['trade_count'], results[sym]['total_volume'],
                     results[sym]['up_volume'], results[sym]['dn_volume'],
                     results[sym]['reversals'], results[sym]['score'],
                     results[sym]['activity_surge'],
                     now_dt, now_dt)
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

    _prev_detected = now_set
    return len(newly), len(still), len(gone)

# ══════════════════════════════════════════════
# 7. 主循环
# ══════════════════════════════════════════════

def run_once(conn, round_num: int):
    t0 = time.monotonic()
    now = time.time()
    results = detect_all(now)

    n_new = n_upd = n_del = 0
    if conn is not None and results:
        n_new, n_upd, n_del = sync_results(conn, results)

    elapsed = time.monotonic() - t0

    # 打印检测到的股票
    if results:
        print(f"[{_ts()}] 第{round_num}轮  检测到{len(results)}只区间震荡  "
              f"新增{n_new} 持续{n_upd} 移除{n_del}  耗时{elapsed:.3f}s")
        # 按 score 降序显示前10
        sorted_results = sorted(results.values(), key=lambda x: x['score'], reverse=True)
        for r in sorted_results[:10]:
            surge_tag = " ⚡突变" if r['activity_surge'] else ""
            size_tag = f" sizes={r['repeated_sizes']}" if r['repeated_sizes'] else ""
            print(f"    {r['symbol']:<12} "
                  f"区间 {r['range_low']:.2f}-{r['range_high']:.2f} "
                  f"(${r['range_width']:.2f})  "
                  f"触及 ↑{r['upper_touches']}↓{r['lower_touches']}({r['touch_symmetry']:.0%})  "
                  f"翻转{r['reversals']}  "
                  f"笔{r['trade_count']} 量{r['total_volume']}  "
                  f"U/D={r['up_volume']}/{r['dn_volume']}({r['ud_ratio']:.0%})  "
                  f"分{r['score']}{surge_tag}{size_tag}")
    elif round_num % 30 == 0:
        # 每30轮无结果时打印一次状态
        with _trade_records_lock:
            active_count = sum(1 for dq in _trade_records.values() if len(dq) > 0)
        print(f"[{_ts()}] 第{round_num}轮  未检测到区间震荡  "
              f"(监控中有数据: {active_count}只)  耗时{elapsed:.3f}s")

def main():
    print("=" * 68)
    print("  区间套利检测程序 (Range Arbitrage Detector)")
    print(f"  Redis:  {args.redis_host}:{args.redis_port}/{args.redis_db}  前缀={PFX}")
    print(f"  DB:     {DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['dbname']}")
    print(f"  表:     {args.table}")
    print(f"  规则:")
    print(f"    活跃窗口:     {args.window_secs:.0f}s")
    print(f"    区间宽度:     ${args.min_range:.2f} ~ ${args.max_range:.2f}")
    print(f"    上下沿触及:   各 ≥ {args.min_touches} 次 (边界{args.touch_pct*100:.0f}%)")
    print(f"    最少成交笔数: {args.min_trades}  最多: {args.max_trades}  最大量: {args.max_volume}")
    print(f"    Tick翻转:     ≥ {args.min_reversals} 次")
    print(f"    U/D平衡度:    ≥ {args.min_ud_ratio:.0%}")
    print(f"    上下沿对称:   ≥ {args.min_touch_sym:.0%}")
    print(f"    活跃度突变:   前{args.quiet_secs:.0f}s ≤ {args.quiet_max_trades}笔 → 突然活跃")
    print(f"  检测间隔: {args.interval}s")
    print("=" * 68)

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
        print(f"[{_ts()}] ppro8_feed_hub 心跳正常")
    else:
        print(f"[{_ts()}] 警告: 未检测到 ppro8_feed_hub 心跳，数据可能过期")

    conn = get_db_conn()
    if conn is not None:
        ensure_table(conn)
    else:
        print(f"[{_ts()}] 警告: DB 不可用，结果仅打印到控制台")

    # 后台线程拉取 TOS
    poll_thread = threading.Thread(target=_tos_poll_loop, args=(symbols,),
                                    daemon=True, name='TosPoll')
    poll_thread.start()

    print(f"[{_ts()}] 运行中，按 Ctrl+C 停止...")
    print(f"[{_ts()}] 提示: 需要累积 {args.window_secs:.0f}s 数据后检测才有效\n")

    round_num = 0
    while not _stop:
        round_num += 1
        conn = get_db_conn()
        run_once(conn, round_num)
        for _ in range(int(args.interval * 10)):
            if _stop:
                break
            time.sleep(0.1)

    print(f"\n[{_ts()}] 已停止，共运行 {round_num} 轮")

if __name__ == '__main__':
    main()
