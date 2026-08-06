"""
shoot_star_predictor_tr.py — TR 射击之星提前预测指标 · Redis 实时版
基于微观特征 (Price Burst, Volume Burst, Delta, Buy Efficiency, High Zone Vol) 预测长上影线。
"""
import os, sys, time, signal, logging, argparse, threading
from collections import defaultdict, deque
from datetime import datetime, date

try:
    import redis
except ImportError:
    print("错误: pip install redis"); sys.exit(1)

p = argparse.ArgumentParser(description='TR 射击之星提前预测(Redis 逐笔实时计算)')
p.add_argument('--file',         type=str,   default='TR.txt', help='TR 白名单 txt')
p.add_argument('--win-secs',     type=int,   default=10,    help='短期计算窗口秒数 (默认 10s)')
p.add_argument('--base-secs',    type=int,   default=60,    help='基准计算窗口秒数 (默认 60s)')
p.add_argument('--interval',     type=float, default=1.0,   help='轮询 Redis 间隔秒')
p.add_argument('--batch-size',   type=int,   default=2000,  help='单只股票单轮 XRANGE 最多读取条数')
p.add_argument('--replay-today', action='store_true', default=False, help='从流头回放当日(默认False)')
p.add_argument('--market-open-hour', type=int, default=14, help='TR 本地开盘小时, 早于此不评估')
p.add_argument('--redis-host',   type=str, default=os.getenv('REDIS_HOST','127.0.0.1'))
p.add_argument('--redis-port',   type=int, default=int(os.getenv('REDIS_PORT','6379')))
p.add_argument('--redis-db',     type=int, default=0)
p.add_argument('--redis-password', type=str, default=os.getenv('REDIS_PASSWORD', None))
p.add_argument('--key-prefix',   type=str, default='ppro8')
args = p.parse_args()

PFX = args.key_prefix

logging.basicConfig(level=logging.INFO, stream=sys.stdout,
    format='%(asctime)s [%(threadName)s] [%(levelname)s] %(message)s', datefmt='%Y-%m-%d %H:%M:%S')
logger = logging.getLogger('shoot_predictor')

_stop = threading.Event()
def _sig(s,_f): logger.info("信号 %s, 退出", signal.Signals(s).name); _stop.set()
signal.signal(signal.SIGINT, _sig); signal.signal(signal.SIGTERM, _sig)

def load_symbols():
    if not os.path.exists(args.file):
        logger.error("白名单不存在: %s", args.file); sys.exit(1)
    for enc in ('utf-8-sig','utf-8','gbk'):
        try:
            with open(args.file, encoding=enc) as f:
                syms=[l.strip().split(',')[0].strip().upper() for l in f
                      if l.strip() and not l.startswith('#')]
            logger.info("白名单: %s  %d 只", args.file, len(syms)); return syms
        except UnicodeDecodeError: continue
    logger.error("编码识别失败"); sys.exit(1)

_r = None
def get_redis():
    global _r
    if _r is None:
        _r = redis.Redis(host=args.redis_host, port=args.redis_port, db=args.redis_db,
                         password=args.redis_password, decode_responses=True)
    return _r

# ── 内存结构 ──────────────────────────────────────────────────────────
_ticks  = defaultdict(deque)   # sym -> deque[(ts, price, size, dir)] 
_last_price = {}               # sym -> price
_last_dir = {}                 # sym -> dir (1:buy, -1:sell)
_cursor = {}
_agg_lock = threading.Lock()

def _on_tick(sym, ts, price, size):
    prev_price = _last_price.get(sym, price)
    if price > prev_price:
        tick_dir = 1
    elif price < prev_price:
        tick_dir = -1
    else:
        tick_dir = _last_dir.get(sym, 1) # 默认1

    _last_price[sym] = price
    _last_dir[sym] = tick_dir

    dq = _ticks[sym]
    dq.append((ts, price, size, tick_dir))
    
    # 裁剪过期数据
    cutoff = ts - args.base_secs
    while dq and dq[0][0] < cutoff:
        dq.popleft()

# ── Redis 轮询 ──────────────────────────────────────────────────────
def init_cursors(r, symbols):
    if args.replay_today:
        for s in symbols: _cursor[s] = '0'
        logger.info("回放模式: 从流头读取当日全部逐笔")
        return
    for i in range(0, len(symbols), 200):
        chunk = symbols[i:i+200]
        pipe = r.pipeline(transaction=False)
        for s in chunk: pipe.xrevrange(f"{PFX}:tos:{s}", max='+', min='-', count=1)
        for s, entries in zip(chunk, pipe.execute()):
            _cursor[s] = entries[0][0] if entries else '0'
    logger.info("游标已初始化到流末尾(只收启动后逐笔)")

def _calc_features(sym, now_ts):
    dq = _ticks.get(sym)
    if not dq: return None
    
    # 将 dq 分为 短窗口 (最近 win_secs) 和 历史窗口 (更早的 base_secs - win_secs)
    win_start = now_ts - args.win_secs
    
    win_ticks = []
    base_ticks = []
    
    for t in dq:
        if t[0] >= win_start:
            win_ticks.append(t)
        else:
            base_ticks.append(t)
            
    if not win_ticks: return None
    
    # 计算 短窗口 (10s) 指标
    prices = [t[1] for t in win_ticks]
    sizes = [t[2] for t in win_ticks]
    dirs = [t[3] for t in win_ticks]
    
    win_vol = sum(sizes)
    if win_vol == 0: return None
    
    p_start = prices[0]
    p_end = prices[-1]
    p_high = max(prices)
    p_low = min(prices)
    
    price_ret = (p_end - p_start) / p_start if p_start > 0 else 0.0
    price_burst = price_ret * 100 # %
    
    active_buy_vol = sum(sz for sz, d in zip(sizes, dirs) if d == 1)
    active_sell_vol = sum(sz for sz, d in zip(sizes, dirs) if d == -1)
    delta = active_buy_vol - active_sell_vol
    
    buy_efficiency = (p_end - p_start) / active_buy_vol if active_buy_vol > 0 else 0.0
    
    rng = p_high - p_low
    high_zone_threshold = p_high - (rng * 0.2)
    high_zone_vol = sum(sz for pr, sz in zip(prices, sizes) if pr >= high_zone_threshold)
    high_zone_vol_ratio = high_zone_vol / win_vol if win_vol > 0 else 0.0
    
    # 计算 基准窗口 (50s) 指标
    base_span = win_start - dq[0][0] if dq else 0.0
    vol_burst = 0.0
    if base_ticks and base_span > 10.0:
        base_vol = sum(t[2] for t in base_ticks)
        avg_10s_vol = base_vol / (base_span / 10.0)
        vol_burst = win_vol / avg_10s_vol if avg_10s_vol > 0 else 0.0
        
    return {
        'symbol': sym,
        'ts': now_ts,
        'price_burst': price_burst,
        'vol_burst': vol_burst,
        'delta': delta,
        'buy_efficiency': buy_efficiency,
        'high_zone_vol_ratio': high_zone_vol_ratio,
        'win_vol': win_vol,
        'active_buy_vol': active_buy_vol
    }

def _poll_batch(r, symbols, today):
    pipe = r.pipeline(transaction=False)
    cur = {s: _cursor.get(s, '0') for s in symbols}
    for s in symbols:
        last = cur[s]; start = f"({last}" if last != '0' else '0'
        pipe.xrange(f"{PFX}:tos:{s}", min=start, max='+', count=args.batch_size)
    with _agg_lock:
        for s, entries in zip(symbols, pipe.execute()):
            if not entries: continue
            for eid, f in entries:
                try: price = float(f.get('price',0) or 0)
                except (ValueError,TypeError): continue
                if price <= 0: continue
                try: size = int(float(f.get('size',0) or 0))
                except (ValueError,TypeError): size = 0
                if size <= 0: continue
                try: ts = float(f.get('ts',0) or 0)
                except (ValueError,TypeError): ts = 0.0
                if ts <= 0: ts = time.time()
                if datetime.fromtimestamp(ts).date() != today: continue
                _on_tick(s, ts, price, size)
            _cursor[s] = entries[-1][0]

def market_open() -> bool:
    return datetime.now().hour >= args.market_open_hour

_last_alert_ts = {}

def check_and_alert(features):
    if not features: return
    
    sym = features['symbol']
    now_ts = features['ts']
    
    # 冷却 30s
    if now_ts - _last_alert_ts.get(sym, 0) < 30.0:
        return
        
    price_burst = features['price_burst']
    vol_burst = features['vol_burst']
    delta = features['delta']
    buy_eff = features['buy_efficiency']
    high_zone = features['high_zone_vol_ratio']
    
    # 最简预测逻辑条件
    # 1. 价格快速上涨 (> 0.2% in 10s)
    if price_burst < 0.2: return
    
    # 2. 成交量暴增 (> 2.5倍)
    if vol_burst < 2.5: return
    
    # 3. 主动买入大量增加 (Delta > 0)
    if delta <= 0: return
    
    # 4. 价格推进效率下降 (背离) 或 高位成交集中
    # 极低推力 (比如每 1000 股买入连 0.005 点都推不动) 或者 顶部吸收超过 50%
    is_divergence = (buy_eff < 0.000005) 
    is_top_absorbed = (high_zone > 0.5)
    
    if is_divergence or is_top_absorbed:
        _last_alert_ts[sym] = now_ts
        dt_str = datetime.utcfromtimestamp(now_ts).strftime('%H:%M:%S')
        logger.warning(
            f"PREDICT_SHOOTING_STAR {sym} {dt_str} | "
            f"PriceBurst: {price_burst:.2f}% | VolBurst: {vol_burst:.1f}x | "
            f"Delta: {delta} | BuyEff: {buy_eff:.6f} | HighZone: {high_zone*100:.0f}%"
        )

def main():
    symbols = load_symbols()
    r = get_redis()
    try:
        r.ping()
        logger.info("Redis 连接成功")
    except Exception as e:
        logger.error("Redis 连接失败: %s", e)
        sys.exit(1)
        
    init_cursors(r, symbols)
    
    logger.info("启动: win=%ds base=%ds", args.win_secs, args.base_secs)
    while not _stop.is_set():
        t0 = time.monotonic()
        if market_open():
            today = date.today()
            try:
                for i in range(0, len(symbols), 200):
                    if _stop.is_set(): break
                    _poll_batch(r, symbols[i:i+200], today)
                
                # 每轮 poll 完，检查预测指标
                now = time.time()
                with _agg_lock:
                    for s in list(_ticks.keys()):
                        feats = _calc_features(s, now)
                        check_and_alert(feats)
                        
            except Exception as e:
                logger.error("scan 异常: %s", e)
        _stop.wait(max(0.0, args.interval - (time.monotonic() - t0)))
    logger.info("已停止。")

if __name__ == '__main__':
    main()
