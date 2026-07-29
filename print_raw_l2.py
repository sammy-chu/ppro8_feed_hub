import os
import argparse
import json

try:
    import redis
except ImportError:
    print("错误: 未找到 redis 库。pip install redis")
    exit(1)

def main():
    parser = argparse.ArgumentParser(description='打印指定股票在 Redis 中的原始 L2/L1 数据')
    parser.add_argument('--symbol', type=str, default='ADI.BL', help='股票代码')
    parser.add_argument('--redis-host', type=str, default=os.getenv('REDIS_HOST', '127.0.0.1'))
    parser.add_argument('--redis-port', type=int, default=int(os.getenv('REDIS_PORT', '6379')))
    parser.add_argument('--redis-db', type=int, default=0)
    parser.add_argument('--key-prefix', type=str, default='ppro8')
    
    args = parser.parse_args()
    sym = args.symbol.upper()
    pfx = args.key_prefix
    
    r = redis.Redis(host=args.redis_host, port=args.redis_port, db=args.redis_db, decode_responses=True)
    
    try:
        r.ping()
    except Exception as e:
        print(f"Redis 连接失败: {e}")
        return

    print(f"=========================================")
    print(f"  查询股票: {sym}")
    print(f"=========================================\n")

    # 1. 获取 L1 数据
    l1_key = f"{pfx}:l1:{sym}"
    l1_data = r.hgetall(l1_key)
    print(f"--- L1 原始数据 (Key: {l1_key}) ---")
    if not l1_data:
        print("  (空 / 无数据)")
    else:
        print(json.dumps(l1_data, indent=4, ensure_ascii=False))
    print()

    # 2. 获取 L2 Bids 数据
    bids_key = f"{pfx}:l2:{sym}:bids"
    bids_data = r.hgetall(bids_key)
    print(f"--- L2 Bids (买盘) 原始数据 (Key: {bids_key}) ---")
    if not bids_data:
        print("  (空 / 无数据)")
    else:
        print(f"  {'价格':<12} | {'MMID':<8} | {'量':<10} | {'Seq':<10} | {'LocalTime':<14} | {'MarketTime':<14}")
        print("  " + "-"*80)
        # 按照价格降序排序打印
        sorted_bids = sorted(bids_data.items(), key=lambda x: float(x[0].split('|')[0]) if '|' in x[0] else 0, reverse=True)
        for k, v in sorted_bids:
            try:
                price, mmid = k.split('|', 1)
                parts = v.split(',')
                vol   = parts[0]
                seq   = parts[1] if len(parts) > 1 else ''
                ltime = parts[2] if len(parts) > 2 else ''
                mtime = parts[3] if len(parts) > 3 else ''
                print(f"  {price:<12} | {mmid:<8} | {vol:<10} | {seq:<10} | {ltime:<14} | {mtime:<14}")
            except ValueError:
                print(f"  {k:<20} => {v} (解析异常)")
    print(f"  总计记录数: {len(bids_data)}\n")

    # 3. 获取 L2 Asks 数据
    asks_key = f"{pfx}:l2:{sym}:asks"
    asks_data = r.hgetall(asks_key)
    print(f"--- L2 Asks (卖盘) 原始数据 (Key: {asks_key}) ---")
    if not asks_data:
        print("  (空 / 无数据)")
    else:
        print(f"  {'价格':<12} | {'MMID':<8} | {'量':<10} | {'Seq':<10} | {'LocalTime':<14} | {'MarketTime':<14}")
        print("  " + "-"*80)
        # 按照价格升序排序打印
        sorted_asks = sorted(asks_data.items(), key=lambda x: float(x[0].split('|')[0]) if '|' in x[0] else float('inf'))
        for k, v in sorted_asks:
            try:
                price, mmid = k.split('|', 1)
                parts = v.split(',')
                vol   = parts[0]
                seq   = parts[1] if len(parts) > 1 else ''
                ltime = parts[2] if len(parts) > 2 else ''
                mtime = parts[3] if len(parts) > 3 else ''
                print(f"  {price:<12} | {mmid:<8} | {vol:<10} | {seq:<10} | {ltime:<14} | {mtime:<14}")
            except ValueError:
                print(f"  {k:<20} => {v} (解析异常)")
    print(f"  总计记录数: {len(asks_data)}\n")

if __name__ == "__main__":
    main()
