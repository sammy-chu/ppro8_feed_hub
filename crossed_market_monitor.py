
import os 
import sys 
import time 
import json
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

try: 
    import psycopg2 
    import psycopg2.extras 
    HAS_PSYCOPG2 = True 
except ImportError: 
    HAS_PSYCOPG2 = False 
    print("警告: pip install psycopg2-binary (DB写入不可用)") 

# ── 参数 ── 
parser = argparse.ArgumentParser(description='Crossed Market Monitor (bid > ask)') 
parser.add_argument('--file',           type=str, required=True, help='股票白名单 txt') 
parser.add_argument('--interval',       type=float, default=0.2, help='轮询间隔秒(默认0.2)') 
parser.add_argument('--summary-interval', type=float, default=30.0, help='汇总打印间隔秒') 
parser.add_argument('--table',          type=str, default='market_data.crossed_market_alert') 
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

# ── PostgreSQL ──
DB_CONFIG = { 
    'host':     os.getenv('DB_HOST', 'localhost'), 
    'port':     int(os.getenv('DB_PORT', '5432')), 
    'dbname':   os.getenv('DB_NAME', 'ppro8_market_data'), 
    'user':     os.getenv('DB_USER', 'postgres'), 
    'password': os.getenv('DB_PASSWORD', 'postgres'), 
    'connect_timeout': 10, 
} 

CREATE_TABLE_SQL = """ 
CREATE SCHEMA IF NOT EXISTS market_data; 
CREATE TABLE IF NOT EXISTS {table} ( 
    id            BIGSERIAL PRIMARY KEY, 
    symbol        VARCHAR(20) NOT NULL, 
    bid           NUMERIC(20,8) NOT NULL, 
    ask           NUMERIC(20,8) NOT NULL, 
    spread        NUMERIC(20,8) NOT NULL, 
    l2_best_bid   NUMERIC(20,8),
    l2_best_ask   NUMERIC(20,8),
    bid_mmids     JSONB,
    ask_mmids     JSONB,
    volume        BIGINT,
    detected_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(), 
    recovered_at  TIMESTAMPTZ, 
    duration_sec  NUMERIC(10,2) 
); 
CREATE INDEX IF NOT EXISTS idx_crossed_symbol_detected 
    ON {table} (symbol, detected_at DESC); 
""" 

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
            except: pass 
            _db_conn = None 
    if not HAS_PSYCOPG2: 
        return None 
    try: 
        _db_conn = psycopg2.connect(**DB_CONFIG) 
        _db_conn.autocommit = True 
        return _db_conn 
    except Exception as e: 
        print(f"[{_ts()}] DB 连接失败: {e}") 
        return None 

def ensure_table(conn): 
    try: 
        with conn.cursor() as cur: 
            cur.execute(CREATE_TABLE_SQL.format(table=args.table)) 
            # 自动添加新列（向后兼容旧表）
            try:
                cur.execute(f"ALTER TABLE {args.table} ADD COLUMN IF NOT EXISTS l2_best_bid NUMERIC(20,8)")
                cur.execute(f"ALTER TABLE {args.table} ADD COLUMN IF NOT EXISTS l2_best_ask NUMERIC(20,8)")
                cur.execute(f"ALTER TABLE {args.table} ADD COLUMN IF NOT EXISTS bid_mmids JSONB")
                cur.execute(f"ALTER TABLE {args.table} ADD COLUMN IF NOT EXISTS ask_mmids JSONB")
                cur.execute(f"ALTER TABLE {args.table} ADD COLUMN IF NOT EXISTS volume BIGINT")
            except Exception as alt_e:
                print(f"[{_ts()}] 添加新列失败(可能已存在): {alt_e}")
        print(f"[{_ts()}] 表已就绪: {args.table}") 
    except Exception as e: 
        print(f"[{_ts()}] 建表失败: {e}") 

def db_insert_crossed(conn, sym: str, bid: float, ask: float, spread: float, 
                      l2_info: Optional[dict] = None, volume: Optional[int] = None) -> Optional[int]: 
    if conn is None: 
        return None 

    l2_best_bid = l2_info.get('best_bid') if l2_info else None 
    l2_best_ask = l2_info.get('best_ask') if l2_info else None 
    bid_mmids_str = json.dumps(l2_info['bid_mmids']) if l2_info and 'bid_mmids' in l2_info else None 
    ask_mmids_str = json.dumps(l2_info['ask_mmids']) if l2_info and 'ask_mmids' in l2_info else None 

    try: 
        with conn.cursor() as cur: 
            cur.execute( 
                f"INSERT INTO {args.table} (symbol, bid, ask, spread, l2_best_bid, l2_best_ask, bid_mmids, ask_mmids, volume) " 
                f"VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING id", 
                (sym, bid, ask, spread, l2_best_bid, l2_best_ask, bid_mmids_str, ask_mmids_str, volume) 
            ) 
            return cur.fetchone()[0] 
    except Exception as e: 
        print(f"[{_ts()}] DB INSERT 失败: {e}") 
        return None 

def db_update_recovered(conn, db_id: int, duration: float): 
    if conn is None or db_id is None: 
        return 
    try: 
        with conn.cursor() as cur: 
            cur.execute( 
                f"UPDATE {args.table} SET recovered_at=NOW(), duration_sec=%s WHERE id=%s", 
                (round(duration, 2), db_id) 
            ) 
    except Exception as e: 
        print(f"[{_ts()}] DB UPDATE 失败: {e}") 

# ── 检测状态 ── 
# key: symbol, value: {'since': float, 'bid': float, 'ask': float} 
_crossed_state = {} 
_total_crossed_count = 0

def get_l2_top_mmid_info(r, sym, pfx='ppro8'): 
    """获取 L2 订单簿 best bid / best ask 档位的做市商信息（不要求 L2 本身 crossed）""" 
    bids_raw = r.hgetall(f"{pfx}:l2:{sym}:bids") 
    asks_raw = r.hgetall(f"{pfx}:l2:{sym}:asks") 

    result = {} 

    if bids_raw: 
        bids = [] 
        for field, val in bids_raw.items(): 
            try:
                price_str, mmid = field.split('|', 1) 
                volume = int(val.split(',')[0]) 
                bids.append((float(price_str), mmid, volume)) 
            except Exception:
                continue
        if bids:
            best_bid_price = max(b[0] for b in bids) 
            result['best_bid'] = best_bid_price 
            result['bid_mmids'] = [(mmid, vol) for p, mmid, vol in bids if p == best_bid_price] 

    if asks_raw: 
        asks = [] 
        for field, val in asks_raw.items(): 
            try:
                price_str, mmid = field.split('|', 1) 
                volume = int(val.split(',')[0]) 
                asks.append((float(price_str), mmid, volume)) 
            except Exception:
                continue
        if asks:
            best_ask_price = min(a[0] for a in asks) 
            result['best_ask'] = best_ask_price 
            result['ask_mmids'] = [(mmid, vol) for p, mmid, vol in asks if p == best_ask_price] 

    return result if result else None 

def fetch_and_check(r: redis.Redis, symbols: list): 
    """批量读取 L1，检测 bid > ask，状态变化时打印并写入DB。""" 
    global _total_crossed_count
    try: 
        pipe = r.pipeline(transaction=False) 
        for sym in symbols: 
            pipe.hgetall(f"{PFX}:l1:{sym}") 
        raws = pipe.execute() 
    except Exception as e: 
        print(f"[{_ts()}] Redis 读取失败: {e}") 
        return 

    conn = get_db_conn()
    now = time.time() 
    currently_crossed = set() 

    for sym, raw in zip(symbols, raws): 
        if not raw: 
            continue 
        try: 
            bid = float(raw['bid']) if raw.get('bid') else None 
            ask = float(raw['ask']) if raw.get('ask') else None 
            bid_mm = raw.get('bid_mm', raw.get('bid_id', raw.get('BidId', '')))
            ask_mm = raw.get('ask_mm', raw.get('ask_id', raw.get('AskId', '')))
        except (ValueError, TypeError): 
            continue 
        if bid is None or ask is None: 
            continue 

        if bid > ask: 
            currently_crossed.add(sym) 
            if sym not in _crossed_state: 
                spread = bid - ask 
                # 新出现 crossed 
                _total_crossed_count += 1
                
                # 从 lv1 读取 volume
                lv1_raw = r.hgetall(f"{PFX}:lv1:{sym}") 
                volume = None 
                if lv1_raw: 
                    try: 
                        volume = int(float(lv1_raw.get('volume', 0) or 0)) or None 
                    except (ValueError, TypeError): 
                        volume = None
                
                # 先获取 L2 做市商信息 
                l2_info = get_l2_top_mmid_info(r, sym, pfx=PFX)
                
                # 写入 DB（含做市商信息） 
                db_id = db_insert_crossed(conn, sym, bid, ask, spread, l2_info, volume)
                _crossed_state[sym] = {'since': now, 'bid': bid, 'ask': ask, 'db_id': db_id} 
                
                print(f"[{_ts()}] ⚠ CROSSED: {sym:<6}  " 
                      f"bid={bid:.4f}  ask={ask:.4f}  spread={spread:+.4f}")
                
                if l2_info:
                    if 'bid_mmids' in l2_info:
                        bid_makers = ', '.join(f"{mmid}({vol})" for mmid, vol in l2_info['bid_mmids'])
                        print(f"         L2 BID @{l2_info['best_bid']:.4f}: {bid_makers}")
                    if 'ask_mmids' in l2_info:
                        ask_makers = ', '.join(f"{mmid}({vol})" for mmid, vol in l2_info['ask_mmids'])
                        print(f"         L2 ASK @{l2_info['best_ask']:.4f}: {ask_makers}")
                else:
                    print(f"         (无L2数据)") 

    # 检查恢复 
    recovered = [s for s in _crossed_state if s not in currently_crossed] 
    for sym in recovered: 
        info = _crossed_state.pop(sym) 
        duration = now - info['since'] 
        db_update_recovered(conn, info.get('db_id'), duration)
        print(f"[{_ts()}] ✓ RECOVERED: {sym:<6}  持续 {duration:.1f}s") 

# ── 主循环 ── 
def main(): 
    symbols = load_symbols() 
    r = get_redis() 
    try: 
        r.ping() 
        print(f"[{_ts()}] Redis 连接成功") 
    except Exception as e: 
        print(f"[{_ts()}] Redis 连接失败: {e}") 
        sys.exit(1) 

    conn = get_db_conn()
    if conn:
        ensure_table(conn)

    print(f"[{_ts()}] 监测 {len(symbols)} 只，间隔 {args.interval}s，Ctrl+C 停止...") 
    _last_summary = time.time()
    while not _stop: 
        fetch_and_check(r, symbols) 
        time.sleep(args.interval) 
        if time.time() - _last_summary >= args.summary_interval: 
            print(f"[{_ts()}] 📊 汇总: 当前crossed={len(_crossed_state)}  " 
                  f"累计检测={_total_crossed_count}次") 
            _last_summary = time.time()

    # 退出汇总 
    if _crossed_state: 
        print(f"\n[{_ts()}] 退出时仍有 {len(_crossed_state)} 只 crossed:") 
        for sym, info in _crossed_state.items(): 
            print(f"  {sym}  bid={info['bid']:.4f}  ask={info['ask']:.4f}  " 
                  f"持续 {time.time() - info['since']:.1f}s") 
    print(f"[{_ts()}] 📊 最终汇总: 累计检测={_total_crossed_count}次")
    print(f"[{_ts()}] 已停止") 

if __name__ == '__main__': 
    main() 