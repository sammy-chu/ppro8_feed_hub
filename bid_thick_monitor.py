import os
import sys
import time
import signal
import argparse
import datetime
from typing import Optional

try:
    import redis
    HAS_REDIS = True
except ImportError:
    HAS_REDIS = False
    print("错误: pip install redis")
    sys.exit(1)

# ── 参数 ──
parser = argparse.ArgumentParser(description='Bid Thick Monitor (买盘逐档厚度监控)')
parser.add_argument('--file',            type=str, required=True, help='股票白名单 txt')
parser.add_argument('--min-ratio',       type=float, default=7.0,  help='每档买/卖量下限倍数')
parser.add_argument('--min-levels',      type=int,   default=5,    help='至少比对档数,全部需满足')
parser.add_argument('--min-vol',         type=int,   default=500,  help='单档买盘最小量')
parser.add_argument('--max-levels',      type=int,   default=10,   help='最多向下看几档')
parser.add_argument('--confirm-rounds',  type=int,   default=3,    help='连续满足几轮才告警')
parser.add_argument('--interval',        type=float, default=0.5,  help='轮询间隔秒(默认0.5)')
parser.add_argument('--summary-interval',type=float, default=30.0, help='汇总打印间隔秒(默认30.0)')
parser.add_argument('--redis-host',     type=str, default=os.getenv('REDIS_HOST', '127.0.0.1'))
parser.add_argument('--redis-port',     type=int, default=int(os.getenv('REDIS_PORT', '6379')))
parser.add_argument('--redis-db',       type=int, default=0)
parser.add_argument('--redis-password', type=str, default=os.getenv('REDIS_PASSWORD', None))
parser.add_argument('--key-prefix',     type=str, default='ppro8')
args = parser.parse_args()

PFX = args.key_prefix
_stop = False

def _handle_signal(signum, _frame):
    global _stop
    _stop = True

signal.signal(signal.SIGINT, _handle_signal)
signal.signal(signal.SIGTERM, _handle_signal)

def _ts() -> str:
    return datetime.datetime.now().strftime('%H:%M:%S')

# ── 白名单 ──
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
    print(f"无法识别编码: {path}")
    sys.exit(1)

# ── Redis ──
_redis_client: Optional[redis.Redis] = None

def get_redis() -> redis.Redis:
    global _redis_client
    if _redis_client is None:
        _redis_client = redis.Redis(
            host=args.redis_host, port=args.redis_port, db=args.redis_db,
            password=args.redis_password, decode_responses=True,
        )
    return _redis_client

def aggregate_book(bids_raw, asks_raw, l1_bid, l1_ask):
    bid_lv, ask_lv = {}, {}
    for field, val in (bids_raw or {}).items():
        try:
            price = float(field.split('|', 1)[0]); vol = int(val.split(',')[0])
        except Exception: continue
            
        if vol <= 0: continue
        if l1_bid > 0 and price > l1_bid: continue      # 过期/穿越,丢弃
        bid_lv[price] = bid_lv.get(price, 0) + vol
        
    for field, val in (asks_raw or {}).items():
        try:
            price = float(field.split('|', 1)[0]); vol = int(val.split(',')[0])
        except Exception: continue
            
        if vol <= 0: continue
        if l1_ask > 0 and price < l1_ask: continue
        ask_lv[price] = ask_lv.get(price, 0) + vol
        
    bids = sorted(bid_lv.items(), key=lambda x: -x[0])  # 价高在前=最优买先
    asks = sorted(ask_lv.items(), key=lambda x:  x[0])  # 价低在前=最优卖先
    return bids, asks

def check_bid_thick(bids, asks):
    K = min(len(bids), len(asks), args.max_levels)
    if K < args.min_levels:
        return None
    detail = []
    for k in range(args.min_levels):     # 前 N 档,每档都必须满足
        bp, bv = bids[k]; ap, av = asks[k]
        if bv < args.min_vol or av <= 0:
            return None
        ratio = bv / av
        if ratio < args.min_ratio:
            return None
        detail.append((k + 1, bp, bv, ap, av, ratio))
    return detail

_pending = {}  # {sym: count}
_active = {}   # {sym: {'since': time, 'detail': [...]}}
_total_alerts = 0

def main():
    global _total_alerts
    symbols = load_symbols()
    r = get_redis()
    try:
        r.ping()
        print(f"[{_ts()}] Redis 连接成功")
    except Exception as e:
        print(f"[{_ts()}] Redis 连接失败: {e}")
        sys.exit(1)

    print(f"[{_ts()}] 监测 {len(symbols)} 只，间隔 {args.interval}s，Ctrl+C 停止...")
    _last_summary = time.time()
    
    while not _stop:
        try:
            # 批量获取 L1, bids, asks
            pipe = r.pipeline(transaction=False)
            for sym in symbols:
                pipe.hgetall(f"{PFX}:l1:{sym}")
                pipe.hgetall(f"{PFX}:l2:{sym}:bids")
                pipe.hgetall(f"{PFX}:l2:{sym}:asks")
            results = pipe.execute()
        except Exception as e:
            print(f"[{_ts()}] Redis 读取失败: {e}")
            time.sleep(1)
            continue
            
        now = time.time()
        currently_thick = set()
        
        for i, sym in enumerate(symbols):
            l1 = results[i*3]
            bids_raw = results[i*3 + 1]
            asks_raw = results[i*3 + 2]
            
            if not l1: continue
            try:
                l1_bid = float(l1.get('bid', 0))
                l1_ask = float(l1.get('ask', 0))
            except Exception:
                continue
                
            bids, asks = aggregate_book(bids_raw, asks_raw, l1_bid, l1_ask)
            detail = check_bid_thick(bids, asks)
            
            if detail:
                currently_thick.add(sym)
                _pending[sym] = _pending.get(sym, 0) + 1
                if _pending[sym] >= args.confirm_rounds and sym not in _active:
                    _total_alerts += 1
                    _active[sym] = {'since': now, 'detail': detail}
                    
                    avg_ratio = sum(d[5] for d in detail) / len(detail)
                    min_ratio = min(d[5] for d in detail)
                    
                    print(f"[{_ts()}] ⚠ BID-THICK: {sym:<6}  前{args.min_levels}档均>={args.min_ratio}x  avg={avg_ratio:.1f}x min={min_ratio:.1f}x")
                    print(f"         L1 @{l1_bid:.2f}/{l1_ask:.2f}")
                    for d in detail:
                        k, bp, bv, ap, av, ratio = d
                        print(f"         L2 档位{k}: bid {bv} @{bp:.2f} / ask {av} @{ap:.2f}  ({ratio:.1f}x)")
            else:
                _pending.pop(sym, None)
                
        # 检查恢复
        recovered = [s for s in _active if s not in currently_thick]
        for sym in recovered:
            info = _active.pop(sym)
            duration = now - info['since']
            print(f"[{_ts()}] ✓ RECOVERED: {sym:<6}  持续 {duration:.1f}s")
            
        if now - _last_summary >= args.summary_interval:
            print(f"[{_ts()}] 📊 汇总: 当前活跃 {len(_active)} 只 / 累计告警 {_total_alerts} 次")
            _last_summary = now
            
        time.sleep(args.interval)
        
    # 退出汇总
    if _active:
        print(f"\n[{_ts()}] 退出时仍有 {len(_active)} 只活跃:")
        for sym, info in _active.items():
            print(f"  {sym} 持续 {time.time() - info['since']:.1f}s")
    print(f"[{_ts()}] 📊 最终汇总: 累计告警={_total_alerts}次")
    print(f"[{_ts()}] 已停止")

if __name__ == '__main__':
    main()
