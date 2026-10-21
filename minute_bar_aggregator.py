#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Minute Bar Aggregator — 1m K线聚合工具
=======================================

职责:
    从 market_data.cm_minute_bars 读取 1m K线，聚合为 5m / 15m / 1h 周期。
    可作为独立工具使用，也可作为模块被其他程序 import。

架构原则:
    所有结构可视化必须围绕 cm_minute_bars 展开。
    cm_minute_bars 是唯一的 K线数据源。
    5m/15m/1h 通过聚合产生，不单独存储。

用法 (命令行):
    python minute_bar_aggregator.py --symbol "MES\\U26.CM" --timeframe 5m --limit 100
    python minute_bar_aggregator.py --symbol "MNQ\\U26.CM" --timeframe 1h --output json
    python minute_bar_aggregator.py --symbol "MES\\U26.CM" --timeframe 15m --start 2026-07-08T14:00:00

用法 (模块 import):
    from minute_bar_aggregator import aggregate_1m_to_tf, fetch_and_aggregate

依赖:
    pip install psycopg2-binary
"""

import os
import sys
import json
import argparse
from datetime import datetime
from decimal import Decimal
from collections import defaultdict
from typing import List, Optional

try:
    import psycopg2
    import psycopg2.extras
except ImportError:
    print("错误: pip install psycopg2-binary")
    sys.exit(1)


# ══════════════════════════════════════════════════════════════════
# 配置
# ══════════════════════════════════════════════════════════════════

DB_CONFIG = {
    'host':     os.getenv('DB_HOST',     '192.168.31.177'),
    'port':     int(os.getenv('DB_PORT', '5432')),
    'dbname':   os.getenv('DB_NAME',     'ppro8_market_data'),
    'user':     os.getenv('DB_USER',     'postgres'),
    'password': os.getenv('DB_PASSWORD', 'postgres'),
    'connect_timeout': 10,
}

BAR_TABLE = 'market_data.cm_minute_bars'

# 支持的 timeframe 及其对应分钟数
TF_MINUTES = {
    '1m': 1,
    '5m': 5,
    '15m': 15,
    '1h': 60,
}


# ══════════════════════════════════════════════════════════════════
# 核心聚合函数 (无 DB 依赖，可独立使用)
# ══════════════════════════════════════════════════════════════════

def aggregate_1m_to_tf(bars_1m: List[dict], tf_minutes: int) -> List[dict]:
    """将 1m K线列表聚合为指定分钟周期。

    输入:
        bars_1m: 按时间升序的 1m bar dict 列表
            每个 dict 需含: bar_time, open, high, low, close, volume
        tf_minutes: 目标周期分钟数 (5, 15, 60)

    输出:
        按时间升序的聚合 bar dict 列表

    对齐规则:
        bar_time 对齐到 tf_minutes 分钟边界 (floor)
        例如 5m: 10:03 → 10:00, 10:07 → 10:05
        例如 1h: 10:35 → 10:00
    """
    if tf_minutes <= 1:
        return bars_1m
    if not bars_1m:
        return []

    grouped = defaultdict(list)
    for bar in bars_1m:
        bt = bar['bar_time']
        # 支持 datetime 和 str
        if isinstance(bt, str):
            try:
                bt = datetime.fromisoformat(bt.replace('Z', '+00:00'))
            except Exception:
                bt = datetime.fromisoformat(bt)

        total_minutes = bt.hour * 60 + bt.minute
        aligned_minute = (total_minutes // tf_minutes) * tf_minutes
        aligned_time = bt.replace(
            hour=aligned_minute // 60,
            minute=aligned_minute % 60,
            second=0, microsecond=0
        )
        grouped[aligned_time].append(bar)

    result = []
    for aligned_time in sorted(grouped.keys()):
        group = grouped[aligned_time]

        # 提取数值 (兼容 Decimal / float / str)
        def to_float(v):
            if v is None:
                return 0.0
            if isinstance(v, Decimal):
                return float(v)
            return float(v)

        highs = [to_float(b['high']) for b in group]
        lows = [to_float(b['low']) for b in group]
        volumes = [to_float(b.get('volume', 0) or 0) for b in group]

        result.append({
            'bar_time': aligned_time.isoformat(),
            'open': to_float(group[0]['open']),
            'high': max(highs),
            'low': min(lows),
            'close': to_float(group[-1]['close']),
            'volume': int(sum(volumes)),
        })

    return result


# ══════════════════════════════════════════════════════════════════
# DB 查询 + 聚合 (便捷接口)
# ══════════════════════════════════════════════════════════════════

def get_conn():
    """获取 DB 连接"""
    try:
        conn = psycopg2.connect(**DB_CONFIG)
        conn.autocommit = True
        return conn
    except Exception as e:
        print(f"DB 连接失败: {e}")
        return None


def fetch_1m_bars(conn, symbol: str, limit: int = 300,
                  start: Optional[str] = None, end: Optional[str] = None) -> List[dict]:
    """从 cm_minute_bars 读取 1m K线 (时间升序)"""
    conditions = ["symbol = %s", "synthetic = FALSE"]
    params = [symbol]

    if start:
        conditions.append("bar_time >= %s")
        params.append(start)
    if end:
        conditions.append("bar_time <= %s")
        params.append(end)

    where = " AND ".join(conditions)
    sql = f"""
        SELECT bar_time, open, high, low, close, volume
        FROM {BAR_TABLE}
        WHERE {where}
        ORDER BY bar_time DESC
        LIMIT %s
    """
    params.append(limit)

    with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
        cur.execute(sql, params)
        rows = cur.fetchall()

    # 反转为时间升序
    bars = []
    for row in reversed(rows):
        bars.append({
            'bar_time': row['bar_time'],
            'open': float(row['open']) if row['open'] else 0,
            'high': float(row['high']) if row['high'] else 0,
            'low': float(row['low']) if row['low'] else 0,
            'close': float(row['close']) if row['close'] else 0,
            'volume': int(row['volume']) if row['volume'] else 0,
        })
    return bars


def fetch_and_aggregate(conn, symbol: str, timeframe: str, limit: int = 300,
                        start: Optional[str] = None, end: Optional[str] = None) -> List[dict]:
    """从 cm_minute_bars 读取并聚合为目标 timeframe。

    这是最常用的便捷接口。
    会自动计算需要的 1m bars 数量 (limit * tf_minutes)。
    """
    tf_minutes = TF_MINUTES.get(timeframe, 1)
    fetch_limit = limit * tf_minutes

    bars_1m = fetch_1m_bars(conn, symbol, limit=fetch_limit, start=start, end=end)

    if tf_minutes <= 1:
        return bars_1m

    return aggregate_1m_to_tf(bars_1m, tf_minutes)


# ══════════════════════════════════════════════════════════════════
# 命令行入口
# ══════════════════════════════════════════════════════════════════

def main():
    parser = argparse.ArgumentParser(description='Minute Bar Aggregator (1m → 5m/15m/1h)')
    parser.add_argument('--symbol', type=str, required=True, help='合约 symbol')
    parser.add_argument('--timeframe', type=str, default='5m',
                        help=f'目标 timeframe ({", ".join(TF_MINUTES.keys())})')
    parser.add_argument('--limit', type=int, default=100, help='目标周期 K线数量')
    parser.add_argument('--start', type=str, default=None, help='起始时间 (ISO)')
    parser.add_argument('--end', type=str, default=None, help='结束时间 (ISO)')
    parser.add_argument('--output', type=str, default='table', choices=['table', 'json'],
                        help='输出格式')
    args = parser.parse_args()

    if args.timeframe not in TF_MINUTES:
        print(f"不支持的 timeframe: {args.timeframe} (支持: {', '.join(TF_MINUTES.keys())})")
        sys.exit(1)

    conn = get_conn()
    if conn is None:
        sys.exit(1)

    try:
        bars = fetch_and_aggregate(
            conn, args.symbol, args.timeframe,
            limit=args.limit, start=args.start, end=args.end
        )
    finally:
        conn.close()

    if not bars:
        print("无数据")
        return

    if args.output == 'json':
        print(json.dumps(bars, indent=2, default=str))
    else:
        # 表格输出
        print(f"\n{args.symbol} | {args.timeframe} | {len(bars)} bars")
        print(f"{'Time':<22} {'Open':>10} {'High':>10} {'Low':>10} {'Close':>10} {'Volume':>8}")
        print("-" * 76)
        for b in bars[-20:]:  # 只显示最近 20 根
            bt = b['bar_time'] if isinstance(b['bar_time'], str) else b['bar_time'].isoformat()
            print(f"{bt[:19]:<22} {b['open']:>10.2f} {b['high']:>10.2f} "
                  f"{b['low']:>10.2f} {b['close']:>10.2f} {b['volume']:>8}")
        if len(bars) > 20:
            print(f"  ... ({len(bars) - 20} more bars)")


if __name__ == '__main__':
    main()
