"""
Redis 诊断工具
==============
检查 ppro8_feed_hub.py 写入的 Redis 数据是否正常。

用法:
    python redis_diagnose.py
    python redis_diagnose.py --host 127.0.0.1 --port 6379 --db 0
    python redis_diagnose.py --prefix ppro8 --symbol AAPL TSLA
"""

import os
import sys
import time
import argparse
import datetime

try:
    import redis
except ImportError:
    print("错误: 未找到 redis 库。pip install redis")
    sys.exit(1)

parser = argparse.ArgumentParser(description='Redis 诊断工具')
parser.add_argument('--host',     type=str, default=os.getenv('REDIS_HOST', '127.0.0.1'))
parser.add_argument('--port',     type=int, default=int(os.getenv('REDIS_PORT', '6379')))
parser.add_argument('--db',       type=int, default=0)
parser.add_argument('--password', type=str, default=os.getenv('REDIS_PASSWORD', None))
parser.add_argument('--prefix',   type=str, default='ppro8', help='key 前缀（需与 hub 一致）')
parser.add_argument('--symbol',   type=str, nargs='*', help='额外抽查的股票代码')
args = parser.parse_args()

SEP  = '─' * 60
SEP2 = '═' * 60

def main():
    print(SEP2)
    print(f"  Redis 诊断  {datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print(SEP2)

    # ── 1. 连接 ───────────────────────────────────────────────────
    print(f"\n[1] 连接  {args.host}:{args.port}  db={args.db}")
    try:
        r = redis.Redis(
            host=args.host, port=args.port, db=args.db,
            password=args.password, decode_responses=True,
            socket_timeout=5,
        )
        r.ping()
        print("    ✓ 连接成功")
    except Exception as e:
        print(f"    ✗ 连接失败: {e}")
        sys.exit(1)

    # ── 2. hub 心跳 ───────────────────────────────────────────────
    print(f"\n[2] Hub 心跳  key={args.prefix}:hub:heartbeat")
    hb = r.get(f"{args.prefix}:hub:heartbeat")
    if hb is None:
        print("    ✗ key 不存在 → ppro8_feed_hub.py 可能未运行，或前缀不匹配")
    else:
        lag = time.time() - float(hb)
        ts  = datetime.datetime.fromtimestamp(float(hb)).strftime('%H:%M:%S')
        if lag < 30:
            print(f"    ✓ 心跳正常  上次写入 {ts}  延迟 {lag:.1f}s")
        else:
            print(f"    ⚠ 心跳过期  上次写入 {ts}  已过 {lag:.0f}s（hub 可能已停止）")

    # ── 3. 订阅股票集合 ───────────────────────────────────────────
    sym_key = f"{args.prefix}:hub:symbols"
    print(f"\n[3] 订阅集合  key={sym_key}")
    try:
        hub_syms = r.smembers(sym_key)
        if hub_syms:
            sample = sorted(hub_syms)[:10]
            print(f"    ✓ 共 {len(hub_syms)} 只  前10: {', '.join(sample)}"
                  + (' ...' if len(hub_syms) > 10 else ''))
        else:
            print("    ✗ 集合为空或 key 不存在")
    except Exception as e:
        print(f"    ✗ 读取失败: {e}")
        hub_syms = set()

    # ── 4. 全量 key 扫描 ─────────────────────────────────────────
    print(f"\n[4] Key 扫描  pattern={args.prefix}:*")
    try:
        all_keys = r.keys(f"{args.prefix}:*")
        print(f"    共找到 {len(all_keys)} 个 key")

        # 按类型汇总
        type_count: dict = {}
        prefix_count: dict = {}
        for k in all_keys:
            parts = k.split(':')
            # 取第二段作为分类（l1 / l2 / lv1 / tos / hub）
            cat = parts[1] if len(parts) > 1 else '?'
            type_count[cat] = type_count.get(cat, 0) + 1

        print("    按类别:")
        for cat, cnt in sorted(type_count.items()):
            print(f"      {args.prefix}:{cat}:*  →  {cnt} 个")

        if not all_keys:
            print(f"    ✗ 没有任何 {args.prefix}:* key → 确认 hub 的 --key-prefix 参数")

    except Exception as e:
        print(f"    ✗ 扫描失败: {e}")
        all_keys = []

    # ── 5. 抽查具体股票 ──────────────────────────────────────────
    # 优先用命令行指定的，否则从 hub 订阅集合取前3只
    check_syms = []
    if args.symbol:
        check_syms = [s.upper() for s in args.symbol]
    elif hub_syms:
        check_syms = sorted(hub_syms)[:3]

    if check_syms:
        print(f"\n[5] 抽查股票数据  {check_syms}")
        print(SEP)
        for sym in check_syms:
            print(f"\n  ▶ {sym}")

            # L1
            l1 = r.hgetall(f"{args.prefix}:l1:{sym}")
            if l1:
                ts_val = l1.get('ts', '0')
                try:
                    ts_str = datetime.datetime.fromtimestamp(float(ts_val)).strftime('%H:%M:%S')
                except Exception:
                    ts_str = ts_val
                print(f"    L1  bid={l1.get('bid','?')}  ask={l1.get('ask','?')}"
                      f"  last={l1.get('last','?')}  @{ts_str}")
            else:
                print(f"    L1  ✗ 无数据  (key: {args.prefix}:l1:{sym})")

            # L2 bids
            bids_raw = r.hgetall(f"{args.prefix}:l2:{sym}:bids")
            if bids_raw:
                total_vol = 0
                levels = []
                for field, val in bids_raw.items():
                    try:
                        price = float(field.split('|')[0])
                        vol   = int(val.split(',')[0])
                        total_vol += vol
                        levels.append((price, vol))
                    except Exception:
                        continue
                levels.sort(key=lambda x: -x[0])
                print(f"    L2 bids  {len(levels)} 个价位  总量 {total_vol:,}")
                for p, v in levels[:5]:
                    print(f"      {p:.4f}  {v:,}")
                if len(levels) > 5:
                    print(f"      ... 共 {len(levels)} 档")
            else:
                print(f"    L2 bids  ✗ 无数据")

            # L2 asks
            asks_raw = r.hgetall(f"{args.prefix}:l2:{sym}:asks")
            if asks_raw:
                total_vol = 0
                levels = []
                for field, val in asks_raw.items():
                    try:
                        price = float(field.split('|')[0])
                        vol   = int(val.split(',')[0])
                        total_vol += vol
                        levels.append((price, vol))
                    except Exception:
                        continue
                levels.sort(key=lambda x: x[0])
                print(f"    L2 asks  {len(levels)} 个价位  总量 {total_vol:,}")
                for p, v in levels[:5]:
                    print(f"      {p:.4f}  {v:,}")
                if len(levels) > 5:
                    print(f"      ... 共 {len(levels)} 档")
            else:
                print(f"    L2 asks  ✗ 无数据")

            # TOS (分时成交)
            try:
                tos_stream_key = f"{args.prefix}:tos:{sym}"
                # 使用 XREVRANGE 获取流中最新的几条消息
                tos_msgs = r.xrevrange(tos_stream_key, count=5)
                if tos_msgs:
                    print(f"    TOS (最新 {len(tos_msgs)} 条成交):")
                    for msg_id, fields in tos_msgs:
                        try:
                            price = float(fields.get('price', 0))
                            size = int(fields.get('size', 0))
                            market_time = fields.get('market_time', '?')
                            print(f"      {market_time}  价: {price:.4f}  量: {size:,}  (id: {msg_id})")
                        except Exception:
                            print(f"      解析异常数据: {fields}")
                else:
                    print(f"    TOS  ✗ 流为空或不存在  (key: {tos_stream_key})")
            except Exception as e:
                print(f"    TOS  ✗ 读取失败: {e}")

    # ── 6. 结论 ──────────────────────────────────────────────────
    print(f"\n{SEP2}")
    print("  诊断结论:")
    if not all_keys:
        print("  ✗ Redis 中完全没有 hub 数据。请确认:")
        print("    1. ppro8_feed_hub.py 是否正在运行")
        print(f"    2. hub 的 --key-prefix 是否为 '{args.prefix}'")
        print(f"    3. hub 连接的 Redis 是否也是 {args.host}:{args.port} db={args.db}")
    elif hb is None:
        print("  ⚠ 有 key 但没有心跳，hub 可能已停止，数据是残留旧数据")
    else:
        l2_keys = [k for k in all_keys if ':l2:' in k]
        if not l2_keys:
            print("  ⚠ hub 在跑但没有 L2 数据，检查 hub 的订阅是否成功（看 hub 日志）")
        else:
            print(f"  ✓ 一切正常，共 {len(l2_keys)} 个 L2 key")
            print(f"    l2_book_printer.py 应该能正常显示数据")
    print(SEP2)


if __name__ == '__main__':
    main()
