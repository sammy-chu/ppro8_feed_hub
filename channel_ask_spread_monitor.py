"""Compare the best ask of each L2 MPID in the PPro8 Redis book."""
import argparse
import itertools
import math
import os
import sys
import time
from decimal import Decimal, InvalidOperation


def best_asks(raw, channels=None):
    """Return MPID -> (lowest positive price, size) from the complete ask hash."""
    result = {}
    for field, value in raw.items():
        try:
            price_text, channel = field.split('|', 1)
            channel = channel.strip().upper()
            price = Decimal(price_text)
            size = int(value.split(',', 1)[0])
            if not price.is_finite() or price <= 0 or size <= 0:
                continue
        except (ValueError, InvalidOperation, AttributeError):
            continue
        if not channel or channel.startswith('+++') or (channels and channel not in channels):
            continue
        if channel not in result or price < result[channel][0]:
            result[channel] = (price, size)
    return result


def comparisons(asks, minimum=Decimal('0')):
    for a, b in itertools.combinations(sorted(asks), 2):
        pa, sa = asks[a]
        pb, sb = asks[b]
        difference = abs(pa - pb)
        if difference >= minimum:
            yield a, pa, sa, b, pb, sb, difference


def load_symbols(args):
    if args.symbol:
        symbols = args.symbol
    else:
        for encoding in ('utf-8-sig', 'gbk'):
            try:
                with open(args.file, encoding=encoding) as f:
                    symbols = [line.strip().split(',')[0].strip() for line in f
                               if line.strip() and not line.lstrip().startswith('#')]
                break
            except UnicodeDecodeError:
                continue
        else:
            raise ValueError('股票文件编码无法识别')
    suffix = args.suffix.upper()
    return list(dict.fromkeys(s.upper() + (suffix if suffix and not s.upper().endswith(suffix) else '')
                              for s in symbols if s))


def main(argv=None):
    parser = argparse.ArgumentParser(description='比较各股票 L2 通道卖一价（读取 Hub 的 Redis 盘口）')
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument('--symbol', nargs='+', help='股票代码，例如 ADI.BL')
    group.add_argument('--file', help='股票列表文件，每行一个代码')
    parser.add_argument('--suffix', default='', help='给股票代码追加后缀，例如 .BL')
    parser.add_argument('--channels', nargs='+', help='只比较指定通道，例如 BRUC BLUE MOON；默认全部通道')
    parser.add_argument('--min-spread', type=Decimal, default=Decimal('0'), help='最小绝对差价，默认 0')
    parser.add_argument('--interval', type=float, default=1.0, help='刷新间隔秒，默认 1')
    parser.add_argument('--once', action='store_true', help='只查询一次')
    parser.add_argument('--redis-host', default=os.getenv('REDIS_HOST', '127.0.0.1'))
    parser.add_argument('--redis-port', type=int, default=int(os.getenv('REDIS_PORT', '6379')))
    parser.add_argument('--redis-db', type=int, default=0)
    parser.add_argument('--redis-password', default=os.getenv('REDIS_PASSWORD'))
    parser.add_argument('--key-prefix', default='ppro8')
    args = parser.parse_args(argv)
    if not args.min_spread.is_finite() or args.min_spread < 0 or not math.isfinite(args.interval) or args.interval <= 0:
        parser.error('差价门槛必须非负，刷新间隔必须大于零')
    try:
        symbols = load_symbols(args)
        if not symbols:
            parser.error('股票列表为空')
        import redis
        client = redis.Redis(host=args.redis_host, port=args.redis_port, db=args.redis_db,
                             password=args.redis_password, decode_responses=True, socket_timeout=3,
                             socket_connect_timeout=3)
    except (OSError, ValueError, ImportError) as exc:
        print(f'启动失败: {exc}', file=sys.stderr)
        return 1
    channels = {s.upper() for s in args.channels} if args.channels else None
    try:
        while True:
            try:
                print(f'\n[{time.strftime("%Y-%m-%d %H:%M:%S")}] 卖一通道差价（绝对值）', flush=True)
                found = 0
                missing = 0
                # Bound pipeline size for large watchlists.
                for start in range(0, len(symbols), 200):
                    batch = symbols[start:start + 200]
                    pipe = client.pipeline(transaction=False)
                    for symbol in batch:
                        pipe.hgetall(f'{args.key_prefix}:l2:{symbol}:asks')
                    for symbol, raw in zip(batch, pipe.execute()):
                        asks = best_asks(raw, channels)
                        if len(asks) < 2:
                            missing += 1
                        for a, pa, sa, b, pb, sb, diff in comparisons(asks, args.min_spread):
                            print(f'{symbol:15} {a:8} {pa} ({sa})  {b:8} {pb} ({sb})  差价 {diff}')
                            found += 1
                print(f'符合条件 {found} 对；可比较通道不足两家的股票 {missing}/{len(symbols)}', flush=True)
            except redis.RedisError as exc:
                print(f'Redis 读取失败: {exc}', file=sys.stderr, flush=True)
                if args.once:
                    return 1
            if args.once:
                return 0
            time.sleep(args.interval)
    except KeyboardInterrupt:
        print('\n已停止')
        return 0


if __name__ == '__main__':
    sys.exit(main())
