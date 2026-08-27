"""
尾盘拉升实时检测 (Tail Rally Alert · Redis TOS 逐笔, 收线前触发)
================================================================
在 BIST 连续竞价收盘前的尾盘时段, 检测"正在形成中"的急速拉升阳线,
在该分钟收线之前告警(目标提前量 >=20s)。

数据源: Redis ppro8:tos:{sym} (主) + ppro8:l1 (Step7) + ppro8:l2 (Step7, 只记录)
        纯读 Redis, 不碰 PPro8 (注册资源由 ppro8_feed_hub 独占)。

时间基准: 分钟分桶与尾盘窗口一律用 TOS 的 market_time('HH:MM:SS.fff', 交易所
        本地时间), 零时区换算。缺失时回退本地墙钟经 --tz 换算, 并计数。

阈值标定结论 (Step 5, 2026-08-27, 样本 ODINE 08-25 / PASEU 08-26 / PASEU 08-25):
  - 定稿保持默认: --bar-ret-th 0.010 / --vol-rate-mult 2.0 / --delta-ratio 0.35
    / --min-bar-trades 10 / --window-secs 10。三例全中, 三日总误报 4
    (ODINE 1 + PASEU08-26 1 + PASEU08-25 2)。扫参表见 docs/尾盘拉升实时检测开发计划.md。
  - --window-secs 保持 10s: 5~30s 网格中三样本提前量均不随窗长变化
    (ODINE 31.8s / PASEU08-26 43.5s / PASEU08-25 8.9s), 10s 为误报最少点。
    ODINE 的 20ms 脉冲与 PASEU 的 23s 阶梯对窗长要求相反, 但本实现以
    "当根聚合"为主体, 短窗仅用于 delta_ratio/子类型判定, 故 10s 足矣。
  - --require-breakout 默认 on: ODINE/PASEU08-26 均在创新高时命中;
    PASEU08-25 尾盘拉升未突破当日 HOD, 需 --no-require-breakout 才命中
    (其提前量仅 8.9s, 拉升集中在根末 30s) —— 线上接受此类漏报, 防误报优先。
"""
import os, sys, time, signal, logging, argparse, threading
from collections import defaultdict, deque
from datetime import datetime, date

try:
    from zoneinfo import ZoneInfo
except ImportError:
    print("需要 Python 3.9+ 的 zoneinfo"); sys.exit(1)

try:
    import psycopg2, psycopg2.extras
except ImportError:
    print("错误: pip install psycopg2-binary"); sys.exit(1)

try:
    import redis
except ImportError:
    print("错误: pip install redis"); sys.exit(1)

# ══════════════════════════════════════════════
# 参数
# ══════════════════════════════════════════════
p = argparse.ArgumentParser(description='尾盘拉升实时检测(逐笔, 收线前触发)')
p.add_argument('--file', type=str, required=True, help='白名单')
p.add_argument('--interval', type=float, default=1.0, help='轮询间隔秒(默认1)')
# ── 尾盘时段 ──
p.add_argument('--tz', type=str, default='Europe/Istanbul', help='市场本地时区(仅 market_time 缺失时用)')
p.add_argument('--session-close', type=str, default='18:00', help='连续竞价收盘 HH:MM(交易所时间)')
p.add_argument('--tail-start-min', type=float, default=30.0, help='收盘前多少分钟开始检测')
p.add_argument('--tail-grace-min', type=float, default=5.0, help='收盘后宽限分钟(容忍时钟/延迟)')
p.add_argument('--print-thresholds', action='store_true', help='打印全部生效阈值后继续')
# Redis
p.add_argument('--redis-host', type=str, default=os.getenv('REDIS_HOST', '127.0.0.1'))
p.add_argument('--redis-port', type=int, default=int(os.getenv('REDIS_PORT', '6379')))
p.add_argument('--redis-db', type=int, default=0)
p.add_argument('--redis-password', type=str, default=os.getenv('REDIS_PASSWORD', None))
p.add_argument('--key-prefix', type=str, default='ppro8', help='Redis key 前缀')
# ── 短窗与分钟基线 ──
p.add_argument('--window-secs', type=float, default=10.0, help='短窗秒(默认10)')
p.add_argument('--baseline-mins', type=int, default=20, help='分钟均量基线根数(默认20)')
p.add_argument('--min-baseline-mins', type=int, default=5, help='基线最少已收线分钟数')
p.add_argument('--big-lot', type=int, default=2000, help='THICK_STEP: 大单单笔股数门槛')
p.add_argument('--replay-today', action='store_true', help='从流头回放当日全部逐笔(调试)')
p.add_argument('--debug-symbol', type=str, default=None, help='每轮打印该股 bar-so-far 快照')
p.add_argument('--batch-size', type=int, default=500)
p.add_argument('--xrange-count', type=int, default=5000)
# ── 检测硬门槛 ──
p.add_argument('--bar-ret-th', type=float, default=0.010, help='当根实体涨幅阈值(默认1.0%%)')
p.add_argument('--vwap-margin', type=float, default=0.0, help='现价须 >= 当根VWAP*(1+该值)')
p.add_argument('--max-lower-shadow', type=float, default=0.006, help='下影相对开盘的上限(默认0.6%%)')
p.add_argument('--vol-rate-mult', type=float, default=2.0, help='量速率倍数阈值(默认2)')
p.add_argument('--vol-mult-min', type=float, default=0.8, help='当根累计量倍数下限(防早触发)')
p.add_argument('--min-bar-trades', type=int, default=10, help='当根最少成交笔数')
p.add_argument('--delta-ratio', type=float, default=0.35, help='短窗主动买占比阈值')
p.add_argument('--require-breakout', dest='require_breakout', action='store_true', default=True)
p.add_argument('--no-require-breakout', dest='require_breakout', action='store_false')
p.add_argument('--breakout-eps', type=float, default=0.0, help='突破容差(相对HOD)')
p.add_argument('--cooldown-secs', type=float, default=20.0)
# ── 子类型 ──
p.add_argument('--sweep-ret', type=float, default=0.015, help='THIN_SWEEP: 短窗涨幅阈值')
p.add_argument('--spread-blowout', type=float, default=0.02, help='THIN_SWEEP: 价差爆开阈值')
p.add_argument('--thin-ask-size', type=float, default=100.0, help='THIN_SWEEP: 卖一挂量抽空阈值')
p.add_argument('--big-lot-ratio', type=float, default=0.30, help='THICK_STEP: 大单量占当根比例')
args = p.parse_args()

PFX = args.key_prefix

DB_CONFIG = {
    'host': os.getenv('DB_HOST', 'localhost'),
    'port': int(os.getenv('DB_PORT', '5432')),
    'dbname': os.getenv('DB_NAME', 'ppro8_market_data'),
    'user': os.getenv('DB_USER', 'postgres'),
    'password': os.getenv('DB_PASSWORD', 'postgres'),
    'connect_timeout': 10
}

logging.basicConfig(level=logging.INFO, stream=sys.stdout,
                    format='%(asctime)s [%(threadName)s] [%(levelname)s] %(message)s')
logger = logging.getLogger('tail_rally_alert')

_stop = threading.Event()
def _sig(s, _f):
    logger.info("收到退出信号")
    _stop.set()
signal.signal(signal.SIGINT, _sig)
signal.signal(signal.SIGTERM, _sig)

# ══════════════════════════════════════════════
# DB
# ══════════════════════════════════════════════
_conn = None
_db_lock = threading.Lock()

def get_db_conn():
    global _conn
    with _db_lock:
        if _conn is not None:
            try:
                if not _conn.closed:
                    with _conn.cursor() as c: c.execute('SELECT 1')
                    return _conn
            except Exception:
                try: _conn.close()
                except Exception: pass
                _conn = None
        try:
            _conn = psycopg2.connect(**DB_CONFIG)
            _conn.autocommit = False
            logger.info("DB 连接成功: %s/%s", DB_CONFIG['host'], DB_CONFIG['dbname'])
            return _conn
        except Exception as e:
            logger.error("DB 连接失败: %s", e)
            return None

# ══════════════════════════════════════════════
# Redis
# ══════════════════════════════════════════════
_redis_client = None
def get_redis():
    global _redis_client
    if _redis_client is None:
        _redis_client = redis.Redis(
            host=args.redis_host, port=args.redis_port, db=args.redis_db,
            password=args.redis_password, decode_responses=True,
            socket_keepalive=True,
        )
    return _redis_client

# ══════════════════════════════════════════════
# 尾盘时段门 (交易所时间, 零时区风险)
# ══════════════════════════════════════════════
TZ = ZoneInfo(args.tz)

def _hhmm_to_secs(s: str) -> int:
    h, m = s.strip().split(':')
    return int(h) * 3600 + int(m) * 60

CLOSE_SECS = _hhmm_to_secs(args.session_close)
TAIL_FROM  = CLOSE_SECS - args.tail_start_min * 60.0
TAIL_TO    = CLOSE_SECS + args.tail_grace_min * 60.0

_mt_fallback = [0]      # market_time 缺失、回落本地时钟的次数

def parse_mt_secs(mt: str) -> float:
    """'HH:MM:SS.fff' -> 日内秒数(0~86400)。失败返回 -1.0。
    移植自 cm_market_recorder._parse_market_time_to_order。"""
    if not mt:
        return -1.0
    try:
        parts = mt.split('.')
        tp = parts[0].split(':')
        if len(tp) < 3:
            return -1.0
        s = int(tp[0]) * 3600 + int(tp[1]) * 60 + int(tp[2])
        if len(parts) > 1 and parts[1]:
            s += float('0.' + parts[1])
        return float(s)
    except (ValueError, TypeError, IndexError):
        return -1.0

def local_mkt_secs(now_ts: float) -> float:
    """本地 epoch -> 市场本地时间的日内秒数(仅 market_time 缺失时用)。"""
    d = datetime.fromtimestamp(now_ts, TZ)
    return d.hour * 3600 + d.minute * 60 + d.second + d.microsecond / 1e6

def market_secs(mt_secs: float, now_ts: float) -> float:
    """统一取交易所日内秒数：market_time 优先，缺失回退墙钟并计数。"""
    if mt_secs >= 0:
        return mt_secs
    _mt_fallback[0] += 1
    return local_mkt_secs(now_ts)

def in_tail_window(mt_secs: float, now_ts: float) -> bool:
    return TAIL_FROM <= market_secs(mt_secs, now_ts) <= TAIL_TO

# ══════════════════════════════════════════════
# 逐笔缓冲 + 分钟聚合
# ══════════════════════════════════════════════
# 逐笔 deque 只留短窗(TICK_RETENTION), 分钟基线走独立的 _minbars:
# price_spike 的 maxlen=50000 撑不住 20 分钟 x 高频股(PASEU 一分钟就 1000 笔)。
TICK_RETENTION = args.window_secs + 90.0

_ticks   = defaultdict(lambda: deque(maxlen=20000))   # (ts, mt, price, size, dir)
_minbars = defaultdict(lambda: deque(maxlen=args.baseline_mins + 5))
_cur     = {}          # sym -> 当根 dict(未收线)
_hod     = {}          # sym -> 当日最高价(仅已收线分钟, 不含当根)
_day     = {}          # sym -> 当前交易日(跨日重置)
_cursor  = {}
_last_alert = {}
_prev_price = {}

def init_cursors(symbols):
    """--replay-today 时从流头读; 否则回补 TICK_RETENTION + 基线分钟数。
    刻意不用 tr_alert_engine 的 xrevrange 定位流末尾式 —— 重启后无基线,
    尾盘场景不可接受。"""
    lookback = TICK_RETENTION + (args.baseline_mins + 1) * 60.0
    for s in symbols:
        if s in _cursor:
            continue
        _cursor[s] = '0' if args.replay_today else \
                     f"{max(int((time.time() - lookback) * 1000), 0)}-0"

def _classify(price, bid, ask, side, tick, prev_price):
    """逐笔主动买卖。side 在 PPro8 TOS 中永远为空, 实际靠 hub 附带的
    成交瞬间 bid/ask; 都缺失时最后退化为 tick rule(离线 CSV 场景)。"""
    if side == 'B': return 1
    if side == 'S': return -1
    if ask > 0 and price >= ask: return 1
    if bid > 0 and price <= bid: return -1
    if bid > 0 and ask > 0:
        mid = (bid + ask) / 2.0
        if price > mid: return 1
        if price < mid: return -1
    if tick == 'U': return 1
    if tick == 'D': return -1
    if prev_price > 0:                      # tick rule 兜底
        if price > prev_price: return 1
        if price < prev_price: return -1
    return 0

def _new_bar(minute, price, size, d):
    return {'minute': minute, 'o': price, 'h': price, 'l': price, 'c': price,
            'vol': size, 'cnt': 1, 'notional': price * size,
            'buy': size if d > 0 else 0, 'sell': size if d < 0 else 0,
            'big_vol': size if size >= args.big_lot else 0,
            'mt_last': None}

def _close_bar(sym):
    """把当根推进 _minbars 并更新 HOD。"""
    b = _cur.pop(sym, None)
    if b is None:
        return
    _minbars[sym].append(b)
    _hod[sym] = max(_hod.get(sym, 0.0), b['h'])

def on_tick(sym, ts, mt, price, size, d):
    """单笔入账。纯内存, 无 I/O, 可被离线 runner 直接调用。"""
    # 跨日重置
    td = date.fromtimestamp(ts)
    if _day.get(sym) != td:
        _day[sym] = td
        _minbars[sym].clear(); _ticks[sym].clear()
        _cur.pop(sym, None); _hod.pop(sym, None)

    minute = int(market_secs(mt, ts) // 60)
    b = _cur.get(sym)
    if b is None:
        _cur[sym] = b = _new_bar(minute, price, size, d)
    elif minute > b['minute']:
        _close_bar(sym)
        _cur[sym] = b = _new_bar(minute, price, size, d)
    elif minute < b['minute']:
        _stats['late'] += 1                 # 迟到 tick, 丢弃
        return
    else:
        b['h'] = max(b['h'], price); b['l'] = min(b['l'], price)
        b['c'] = price; b['vol'] += size; b['cnt'] += 1
        b['notional'] += price * size
        if d > 0: b['buy'] += size
        elif d < 0: b['sell'] += size
        if size >= args.big_lot: b['big_vol'] += size
    b['mt_last'] = market_secs(mt, ts)

    dq = _ticks[sym]
    dq.append((ts, mt, price, size, d))
    floor = ts - TICK_RETENTION
    while dq and dq[0][0] < floor:
        dq.popleft()

def poll_ticks(symbols):
    r = get_redis()
    touched = set()
    for i in range(0, len(symbols), args.batch_size):
        chunk = symbols[i:i + args.batch_size]
        pipe = r.pipeline(transaction=False)
        for s in chunk:
            last = _cursor[s]
            pipe.xrange(f"{PFX}:tos:{s}",
                        min=('0' if last == '0' else f"({last}"),
                        max='+', count=args.xrange_count)
        try:
            results = pipe.execute()
        except Exception as e:
            logger.error("读取 TOS 失败: %s", e); continue
        for s, entries in zip(chunk, results):
            if not entries: continue
            for _eid, f in entries:
                def _fx(k):
                    try: return float(f.get(k, 0) or 0)
                    except (ValueError, TypeError): return 0.0
                price = _fx('price')
                if price <= 0: continue
                size = int(_fx('size'))
                ts = _fx('ts') or time.time()
                mt = parse_mt_secs((f.get('market_time') or '').strip())
                d = _classify(price, _fx('bid'), _fx('ask'),
                              (f.get('side') or '').strip().upper(),
                              (f.get('tick') or '').strip().upper(),
                              _prev_price.get(s, 0.0))
                _prev_price[s] = price
                on_tick(s, ts, mt, price, size, d)
                _stats['entries'] += 1
            _cursor[s] = entries[-1][0]
            touched.add(s)
    return touched

def compute_bar_so_far(sym, now_ts):
    """当根未收线 K 线快照。数据不足返回 None。"""
    b = _cur.get(sym)
    if b is None or b['vol'] <= 0:
        return None
    elapsed = max((b['mt_last'] or 0.0) - b['minute'] * 60.0, 1.0)
    rng = b['h'] - b['l']
    return {
        'minute': b['minute'], 'mt_last': b['mt_last'], 'elapsed': elapsed,
        'open': b['o'], 'high': b['h'], 'low': b['l'], 'last': b['c'],
        'vol': b['vol'], 'cnt': b['cnt'],
        'vwap': b['notional'] / b['vol'],
        'bar_ret': (b['c'] - b['o']) / b['o'] if b['o'] > 0 else 0.0,
        'body_ratio': (abs(b['c'] - b['o']) / rng) if rng > 0 else 0.0,
        'lower_shadow': ((b['o'] - b['l']) / b['o']) if b['o'] > 0 else 0.0,
        'big_lot_ratio': (b['big_vol'] / b['vol']) if b['vol'] > 0 else 0.0,
    }

def compute_baseline(sym):
    """前 N 根已收线分钟的均量 + 当日最高价(不含当根)。不足返回 None。"""
    mb = _minbars[sym]
    if len(mb) < args.min_baseline_mins:
        return None
    recent = list(mb)[-args.baseline_mins:]
    return {'base_min_vol': sum(x['vol'] for x in recent) / len(recent),
            'base_min_cnt': sum(x['cnt'] for x in recent) / len(recent),
            'n_base': len(recent),
            'hod_prev': _hod.get(sym, 0.0)}

def compute_burst(sym, now_ts):
    """短窗指标: ret / delta_ratio / 笔数。单遍扫 _ticks。"""
    dq = _ticks[sym]
    if not dq:
        return None
    w_start = dq[-1][0] - args.window_secs
    ref = None; buy = sell = cnt = 0; vol = 0
    for ts, mt, price, size, d in dq:
        if ts < w_start:
            ref = price
        else:
            cnt += 1; vol += size
            if d > 0: buy += size
            elif d < 0: sell += size
    last = dq[-1][2]
    if ref is None or ref <= 0:
        ref = dq[0][2]
    denom = buy + sell
    return {'win_ret': (last - ref) / ref if ref > 0 else 0.0,
            'win_vol': vol, 'win_cnt': cnt,
            'delta_ratio': ((buy - sell) / denom) if denom > 0 else 0.0}

def classify_subtype(bar, burst, l1):
    """THIN_SWEEP(薄盘真空扫单) / THICK_STEP(厚盘阶梯推升) / GENERIC。
    L2/L1 只参与形态区分, 不进硬门槛(缺失/延迟不应导致漏报)。"""
    thin = (burst['win_ret'] >= args.sweep_ret
            or (l1 and l1.get('spread_pct', 0.0) >= args.spread_blowout)
            or (l1 and 0 < l1.get('ask_size', 1e18) <= args.thin_ask_size))
    thick = bar['big_lot_ratio'] >= args.big_lot_ratio
    if thin and not thick: return 'THIN_SWEEP'
    if thick and not thin: return 'THICK_STEP'
    if thin and thick:                       # 都命中: 按单位量价格冲击裁决
        return 'THIN_SWEEP' if burst['win_ret'] >= args.sweep_ret else 'THICK_STEP'
    return 'GENERIC'

def score(bar, burst, base, breakout):
    """0~100, 权重 35/25/20/10/10, 阈值2倍=满分线性归一(沿用模板惯例)。"""
    c = lambda x: 0.0 if x < 0 else (1.0 if x > 1 else x)
    return 100.0 * (
        0.35 * c(bar['bar_ret'] / (args.bar_ret_th * 2)) +
        0.25 * c(bar['vol_rate_mult'] / (args.vol_rate_mult * 2)) +
        0.20 * c(abs(burst['delta_ratio'])) +
        0.10 * c(bar['body_ratio']) +
        0.10 * (1.0 if breakout else 0.0))

def evaluate(sym, now_ts, l1=None, l2=None):
    """硬门槛链。命中返回 dict, 否则 None。纯函数, 无 I/O。"""
    bar = compute_bar_so_far(sym, now_ts)
    if bar is None: return None
    if not in_tail_window(bar['mt_last'], now_ts): return None
    base = compute_baseline(sym)
    if base is None or base['base_min_vol'] <= 0: return None
    burst = compute_burst(sym, now_ts)
    if burst is None: return None

    bar['vol_mult'] = bar['vol'] / base['base_min_vol']
    bar['vol_rate_mult'] = (bar['vol'] / bar['elapsed'] * 60.0) / base['base_min_vol']
    breakout = bar['last'] >= base['hod_prev'] * (1.0 - args.breakout_eps)

    if bar['bar_ret']       < args.bar_ret_th:            return None
    if bar['last']          < bar['vwap'] * (1 + args.vwap_margin): return None
    if bar['lower_shadow']  > args.max_lower_shadow:      return None
    if bar['vol_rate_mult'] < args.vol_rate_mult:         return None
    if bar['vol_mult']      < args.vol_mult_min:          return None
    if bar['cnt']           < args.min_bar_trades:        return None
    if burst['delta_ratio'] < args.delta_ratio:           return None
    if args.require_breakout and not breakout:            return None

    return {'symbol': sym, 'now_ts': now_ts, 'bar': bar, 'burst': burst,
            'base': base, 'breakout': breakout, 'l1': l1 or {}, 'l2': l2 or {},
            'subtype': classify_subtype(bar, burst, l1),
            'score': score(bar, burst, base, breakout),
            'secs_to_close': (bar['minute'] + 1) * 60.0 - bar['mt_last']}

def passes_cooldown(sym, now_ts):
    if now_ts - _last_alert.get(sym, 0.0) < args.cooldown_secs:
        return False
    _last_alert[sym] = now_ts
    return True

def _minute_hhmm(minute: int) -> str:
    minute = minute % (24 * 60)
    return f"{minute // 60:02d}:{minute % 60:02d}"

def _print_debug(sym):
    """每轮打印该股 bar-so-far 快照(DoD 验证用)。"""
    b = compute_bar_so_far(sym, time.time())
    base = compute_baseline(sym)
    if b is None:
        logger.info("[debug] %s: 无当根数据", sym)
        return
    line = (f"[debug] {sym} 分钟{_minute_hhmm(b['minute'])} "
            f"O={b['open']:.2f} H={b['high']:.2f} L={b['low']:.2f} C={b['last']:.2f} "
            f"Vol={b['vol']} Cnt={b['cnt']} VWAP={b['vwap']:.2f} "
            f"elapsed={b['elapsed']:.1f}s HOD={_hod.get(sym, 0.0):.2f}")
    if base:
        line += f" base_min_vol={base['base_min_vol']:.0f}"
    logger.info(line)

# ══════════════════════════════════════════════
# 统计与心跳
# ══════════════════════════════════════════════
_stats = defaultdict(int)

def _heartbeat():
    while not _stop.is_set():
        _stop.wait(30)
        if not _stop.is_set():
            logger.info("心跳: 累计逐笔%d 触发%d", _stats['entries'], _stats['alerts'])

# ══════════════════════════════════════════════
# 主循环
# ══════════════════════════════════════════════
def load_symbols():
    if not os.path.exists(args.file):
        logger.error("白名单文件不存在: %s", args.file)
        sys.exit(1)
    for enc in ('utf-8-sig', 'utf-8', 'gbk'):
        try:
            with open(args.file, 'r', encoding=enc) as f:
                syms = [line.strip().split(',')[0].strip().upper()
                        for line in f if line.strip() and not line.startswith('#')]
            logger.info("白名单: %s  %d 只", args.file, len(syms))
            return syms
        except UnicodeDecodeError:
            continue
    logger.error("无法识别白名单文件编码: %s", args.file)
    sys.exit(1)

def main():
    conn = get_db_conn()
    if conn is None: sys.exit(1)
    symbols = load_symbols()
    init_cursors(symbols)
    try:
        get_redis().ping()
    except Exception as e:
        logger.error("Redis 连接失败: %s", e); sys.exit(1)
    try:
        hb = get_redis().get(f"{PFX}:hub:heartbeat")
        if hb is None or (time.time() - float(hb)) >= 30:
            logger.warning("未检测到 ppro8_feed_hub 心跳, 逐笔数据可能为空或已过期")
    except Exception:
        logger.warning("心跳读取异常, 视为未检测到")
    if args.print_thresholds:
        logger.info("当前生效阈值:")
        for k, v in sorted(vars(args).items()):
            if 'password' not in k:
                logger.info("  %-22s = %s", k, v)
    # 启动回补: 先拉一轮历史逐笔建立分钟基线
    poll_ticks(symbols)
    logger.info("逐笔回补完成: 累计%d条", _stats['entries'])
    threading.Thread(target=_heartbeat, daemon=True, name='HB').start()
    logger.info("启动: 尾盘窗口 %s ~ %s (收盘 %s) | 短窗%.0fs 基线%d分钟 | %.1fs一轮",
                _secs_to_hhmm(TAIL_FROM), _secs_to_hhmm(TAIL_TO),
                args.session_close, args.window_secs, args.baseline_mins, args.interval)
    while not _stop.is_set():
        t0 = time.monotonic()
        try:
            poll_ticks(symbols)
            if args.debug_symbol:
                _print_debug(args.debug_symbol)
            logger.info("尾盘窗口内=%s (交易所时间 %s)",
                        in_tail_window(-1.0, time.time()),
                        datetime.now(TZ).strftime('%H:%M:%S'))
        except Exception as e:
            logger.error("scan 异常: %s", e)
        _stop.wait(max(0.0, args.interval - (time.monotonic() - t0)))

def _secs_to_hhmm(s: float) -> str:
    s = int(s) % 86400
    return f"{s // 3600:02d}:{s % 3600 // 60:02d}"

if __name__ == '__main__':
    main()
