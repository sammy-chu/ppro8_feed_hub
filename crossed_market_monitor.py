""" 
Crossed Market Monitor — 实时监测 bid > ask 股票 
数据来源: Redis ppro8:l1:{symbol} Hash (由 ppro8_feed_hub.py 写入) 
""" 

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
parser = argparse.ArgumentParser(description='Crossed Market Monitor (bid > ask)') 
parser.add_argument('--file',           type=str, required=True, help='股票白名单 txt') 
parser.add_argument('--interval',       type=float, default=0.2, help='轮询间隔秒(默认0.2)') 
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

    print(f"[{_ts()}] 监测中，间隔 {args.interval}s，按 Ctrl+C 停止...") 
    round_num = 0 
    while not _stop: 
        round_num += 1 
        print(f"[{_ts()}] 第{round_num}轮轮询 {len(symbols)} 只") 
        time.sleep(args.interval) 

    print(f"\n[{_ts()}] 已停止") 

if __name__ == '__main__': 
    main() 