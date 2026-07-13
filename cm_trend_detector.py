#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
CM Trend Detector — 基于 Swing 点的趋势识别程序 (V1.3)
=====================================================

核心逻辑:
    1. 从 market_data.cm_minute_bars 读取K线数据
    2. 检测 Swing High / Swing Low 点 (左右各 N 根确认, 含 strength)
    3. 写入 market_data.cm_swing_points
    4. 对 Swing 序列做 HH/HL/LH/LL 分类 (V1.1)
    5. 趋势确认: HH+HL+HH → UP, LH+LL+LH → DOWN (V1.1)
    6. 写入 market_data.cm_structure_states (含 confidence / previous_trend / duration)
    7. 检测结构事件: BOS / CHoCH / CHoCH_CONFIRM (V1.2 + V1.3)
    8. 写入 market_data.cm_structure_events (含 break_size / break_percent)
    9. 写入 market_data.cm_structure_snapshots (多周期结构汇总)

V1.1 改进:
    - 趋势确认需要至少 3 个连续同方向结构标签 (减少频繁跳变)
    - confidence 评分: 3个=60, 4个=80, 5+=90
    - structure_sequence JSONB 记录最近标签

V1.1.1 改进:
    - previous_trend: 记录上一次趋势 (为 CHoCH 判断准备)
    - trend_duration_seconds: 趋势持续秒数 (Dashboard / Scanner 过滤用)
    - 趋势未变时 duration 持续累加，趋势变化时重置

V1.2 改进:
    - BOS_UP / BOS_DOWN: 结构延续突破
    - CHoCH_UP / CHoCH_DOWN: 结构性质变化
    - 优先级: CHoCH > BOS (同一 bar 不重复)
    - reference_swing_id 关联 cm_swing_points

V1.3 改进:
    - Swing strength (1=普通 2=明显 3=重要): 基于突出度百分位
    - break_size / break_percent: 突破距离量化
    - CHoCH_CONFIRM: CHoCH 后等待趋势确认再写入确认事件
    - cm_structure_snapshots: 多周期结构快照

Swing 点定义 (经典 N-bar pivot):
    Swing High: bar[i].high > 所有 bar[i-N..i-1].high 且 > 所有 bar[i+1..i+N].high
    Swing Low:  bar[i].low  < 所有 bar[i-N..i-1].low  且 < 所有 bar[i+1..i+N].low
    默认 N=3 (左右各 3 根确认)

支持多 timeframe:
    --timeframes 1m,5m,15m,1h
    1m 直接用 cm_minute_bars 的原始数据
    5m/15m/1h 从 1m bars 聚合

用法:
    python cm_trend_detector.py
    python cm_trend_detector.py --file CM.txt --timeframes 1m,5m
    python cm_trend_detector.py --file CM.txt --swing-n 5 --poll-interval 10

依赖:
    pip install psycopg2-binary
"""

import os
import sys
import time
import json
import signal
import logging
import argparse
import threading
from datetime import datetime, timezone, timedelta
from typing import Optional, List, Tuple
from collections import defaultdict

try:
    import psycopg2
    import psycopg2.extras
    HAS_PSYCOPG2 = True
except ImportError:
    HAS_PSYCOPG2 = False
    print("错误: 未找到 psycopg2。pip install psycopg2-binary")


# ══════════════════════════════════════════════════════════════════
# 1. 参数
# ══════════════════════════════════════════════════════════════════

parser = argparse.ArgumentParser(description='CM Trend Detector (Swing 点趋势识别)')
parser.add_argument('--file',          type=str, default='CM.txt', help='合约列表文件')
parser.add_argument('--timeframes',    type=str, default='1m',
                    help='逗号分隔的时间框架列表(支持 1m,5m,15m,1h)')
parser.add_argument('--swing-n',       type=int, default=3,
                    help='Swing 确认窗口(左右各 N 根K线，默认3)')
parser.add_argument('--lookback-bars', type=int, default=200,
                    help='每轮加载最近多少根K线用于检测(默认200)')
parser.add_argument('--swing-lookback',type=int, default=20,
                    help='趋势判断时取最近多少个 Swing 点(默认20)')
parser.add_argument('--poll-interval', type=float, default=5.0,
                    help='轮询间隔秒(默认5)')
parser.add_argument('--status-interval', type=float, default=60.0,
                    help='状态打印间隔秒')
# DB
parser.add_argument('--bar-table',     type=str, default='market_data.cm_minute_bars')
parser.add_argument('--swing-table',   type=str, default='market_data.cm_swing_points')
parser.add_argument('--state-table',   type=str, default='market_data.cm_structure_states')
parser.add_argument('--event-table',   type=str, default='market_data.cm_structure_events')
parser.add_argument('--snapshot-table', type=str, default='market_data.cm_structure_snapshots')
args = parser.parse_args()

DB_CONFIG = {
    'host':     os.getenv('DB_HOST',     '192.168.31.177'),
    'port':     int(os.getenv('DB_PORT', '5432')),
    'dbname':   os.getenv('DB_NAME',     'ppro8_market_data'),
    'user':     os.getenv('DB_USER',     'postgres'),
    'password': os.getenv('DB_PASSWORD', 'postgres'),
    'connect_timeout': 10,
}

TIMEFRAMES = [tf.strip() for tf in args.timeframes.split(',') if tf.strip()]

# timeframe → 分钟数映射
TF_MINUTES = {'1m': 1, '5m': 5, '15m': 15, '1h': 60}


# ══════════════════════════════════════════════════════════════════
# 2. 日志 & 信号
# ══════════════════════════════════════════════════════════════════

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(threadName)s] [%(levelname)s] %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S',
    stream=sys.stdout,
)
logger = logging.getLogger('cm_trend_detector')

_stop = threading.Event()

def _handle_signal(signum, _frame):
    logger.info("收到信号 %s，准备退出...", signal.Signals(signum).name)
    _stop.set()

signal.signal(signal.SIGINT, _handle_signal)
signal.signal(signal.SIGTERM, _handle_signal)

# ══════════════════════════════════════════════════════════════════
# 3. 合约列表
# ══════════════════════════════════════════════════════════════════

def load_symbols() -> list:
    path = args.file
    if not os.path.exists(path):
        logger.error("合约列表文件不存在: %s", path)
        sys.exit(1)
    for enc in ('utf-8-sig', 'utf-8', 'gbk'):
        try:
            with open(path, 'r', encoding=enc) as f:
                syms = [
                    line.strip().split(',')[0].strip()
                    for line in f
                    if line.strip() and not line.startswith('#')
                ]
            logger.info("合约列表: %s  %d 只", path, len(syms))
            return syms
        except UnicodeDecodeError:
            continue
    logger.error("无法识别合约列表文件编码: %s", path)
    sys.exit(1)

# ══════════════════════════════════════════════════════════════════
# 4. 数据库连接
# ══════════════════════════════════════════════════════════════════

_db_conn = None
_db_lock = threading.Lock()

def get_db_conn():
    global _db_conn
    with _db_lock:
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
            _db_conn.autocommit = True
            logger.info("DB 连接成功: %s:%s/%s",
                        DB_CONFIG['host'], DB_CONFIG['port'], DB_CONFIG['dbname'])
            return _db_conn
        except Exception as e:
            logger.error("DB 连接失败: %s", e)
            return None


# ══════════════════════════════════════════════════════════════════
# 5. 建表
# ══════════════════════════════════════════════════════════════════

SWING_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS {table} (
    id          BIGSERIAL       PRIMARY KEY,
    symbol      TEXT            NOT NULL,
    timeframe   TEXT            NOT NULL,
    bar_time    TIMESTAMP       NOT NULL,
    type        TEXT            NOT NULL,   -- 'HIGH' / 'LOW'
    price       NUMERIC(18,6)   NOT NULL,
    strength    INTEGER         NOT NULL DEFAULT 1,  -- V1.3: 1=普通 2=明显 3=重要
    created_at  TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    UNIQUE (symbol, timeframe, bar_time, type)
);
CREATE INDEX IF NOT EXISTS idx_{name}_symbol_tf_time
    ON {table} (symbol, timeframe, bar_time DESC);
"""

STATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS {table} (
    id          BIGSERIAL       PRIMARY KEY,
    symbol      TEXT            NOT NULL,
    timeframe   TEXT            NOT NULL,
    trend       TEXT            NOT NULL,   -- 'UP' / 'DOWN' / 'RANGE'
    previous_trend TEXT,                    -- 上一次趋势 (CHoCH 判断用)
    last_hh     NUMERIC(18,6),
    last_hl     NUMERIC(18,6),
    last_lh     NUMERIC(18,6),
    last_ll     NUMERIC(18,6),
    swing_count INTEGER         NOT NULL DEFAULT 0,
    confidence  NUMERIC(5,2)    DEFAULT 50.0,
    structure_sequence JSONB,
    trend_started_at TIMESTAMPTZ,
    trend_duration_seconds INTEGER,         -- 当前趋势持续秒数
    determined_at TIMESTAMP     NOT NULL,   -- 触发判断的 bar_time
    created_at  TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    UNIQUE (symbol, timeframe, determined_at)
);
CREATE INDEX IF NOT EXISTS idx_{name}_symbol_tf_time
    ON {table} (symbol, timeframe, determined_at DESC);
"""

# V1.1 迁移 SQL: 为已有表增加新列
STATE_TABLE_ALTER_SQL = """
ALTER TABLE {table}
    ADD COLUMN IF NOT EXISTS confidence NUMERIC(5,2) DEFAULT 50.0,
    ADD COLUMN IF NOT EXISTS structure_sequence JSONB,
    ADD COLUMN IF NOT EXISTS trend_started_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS previous_trend TEXT,
    ADD COLUMN IF NOT EXISTS trend_duration_seconds INTEGER;
"""

# V1.3 迁移: 为 cm_swing_points 增加 strength
SWING_TABLE_ALTER_SQL = """
ALTER TABLE {table}
    ADD COLUMN IF NOT EXISTS strength INTEGER DEFAULT 1;
"""

# V1.2: 结构事件表
EVENT_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS {table} (
    id              BIGSERIAL       PRIMARY KEY,
    symbol          TEXT            NOT NULL,
    timeframe       TEXT            NOT NULL,
    event_time      TIMESTAMPTZ     NOT NULL,
    event_type      TEXT            NOT NULL,   -- 'BOS' / 'CHoCH' / 'CHoCH_CONFIRM'
    direction       TEXT            NOT NULL,   -- 'UP' / 'DOWN'
    price           NUMERIC(18,6)   NOT NULL,
    reference_price NUMERIC(18,6),
    reference_swing_time TIMESTAMPTZ,
    reference_swing_id BIGINT,              -- V1.2.1: 关联 cm_swing_points.id
    break_size      NUMERIC(18,6),          -- V1.3: 突破距离 (绝对值)
    break_percent   NUMERIC(8,4),           -- V1.3: 突破百分比
    previous_trend  TEXT,
    current_trend   TEXT,
    confidence      NUMERIC(5,2),
    structure_sequence JSONB,
    created_at      TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    UNIQUE (symbol, timeframe, event_time, event_type, direction)
);
CREATE INDEX IF NOT EXISTS idx_{name}_symbol_time
    ON {table} (symbol, timeframe, event_time DESC);
CREATE INDEX IF NOT EXISTS idx_{name}_type_time
    ON {table} (event_type, direction, event_time DESC);
"""

# V1.2.1 + V1.3 迁移
EVENT_TABLE_ALTER_SQL = """
ALTER TABLE {table}
    ADD COLUMN IF NOT EXISTS reference_swing_id BIGINT,
    ADD COLUMN IF NOT EXISTS break_size NUMERIC(18,6),
    ADD COLUMN IF NOT EXISTS break_percent NUMERIC(8,4);
"""

# V1.2.1: 结构快照表 (多周期结构状态汇总)
SNAPSHOT_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS {table} (
    id              BIGSERIAL       PRIMARY KEY,
    symbol          TEXT            NOT NULL,
    snapshot_time   TIMESTAMPTZ     NOT NULL,
    timeframes      JSONB           NOT NULL,
    latest_event    JSONB,
    created_at      TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    UNIQUE (symbol, snapshot_time)
);
CREATE INDEX IF NOT EXISTS idx_{name}_symbol_time
    ON {table} (symbol, snapshot_time DESC);
"""


def ensure_tables(conn):
    """创建 swing_points / structure_states / structure_events / structure_snapshots 表，并执行迁移"""
    for table, sql_template in [
        (args.swing_table, SWING_TABLE_SQL),
        (args.state_table, STATE_TABLE_SQL),
        (args.event_table, EVENT_TABLE_SQL),
        (args.snapshot_table, SNAPSHOT_TABLE_SQL),
    ]:
        schema_name = table.split('.')[0] if '.' in table else 'public'
        tbl_name = table.split('.')[1] if '.' in table else table
        sql = sql_template.format(table=table, name=tbl_name)
        try:
            with conn.cursor() as cur:
                cur.execute(f'CREATE SCHEMA IF NOT EXISTS {schema_name}')
                cur.execute(sql)
            logger.info("表已就绪: %s", table)
        except Exception as e:
            logger.error("建表失败 %s: %s", table, e)
            sys.exit(1)

    # V1.1 迁移: 为 structure_states 增加新列
    try:
        alter_sql = STATE_TABLE_ALTER_SQL.format(table=args.state_table)
        with conn.cursor() as cur:
            cur.execute(alter_sql)
        logger.info("V1.1 迁移完成: %s", args.state_table)
    except Exception as e:
        logger.warning("V1.1 迁移 ALTER 警告 (可忽略): %s", e)

    # V1.2.1 + V1.3 迁移: 为 structure_events 增加新列
    try:
        alter_sql = EVENT_TABLE_ALTER_SQL.format(table=args.event_table)
        with conn.cursor() as cur:
            cur.execute(alter_sql)
    except Exception as e:
        logger.warning("V1.2.1/V1.3 迁移 ALTER 警告 (可忽略): %s", e)

    # V1.3 迁移: 为 swing_points 增加 strength
    try:
        alter_sql = SWING_TABLE_ALTER_SQL.format(table=args.swing_table)
        with conn.cursor() as cur:
            cur.execute(alter_sql)
    except Exception as e:
        logger.warning("V1.3 swing ALTER 警告 (可忽略): %s", e)


# ══════════════════════════════════════════════════════════════════
# 6. 从 DB 读取 K 线
# ══════════════════════════════════════════════════════════════════

def fetch_bars(conn, symbol: str, limit: int) -> List[dict]:
    """从 cm_minute_bars 取最近 limit 根非 synthetic 的 1m K线，按时间升序。"""
    sql = f"""
        SELECT bar_time, open, high, low, close, volume
        FROM {args.bar_table}
        WHERE symbol = %s AND synthetic = FALSE
        ORDER BY bar_time DESC
        LIMIT %s
    """
    try:
        with conn.cursor() as cur:
            cur.execute(sql, (symbol, limit))
            rows = cur.fetchall()
    except Exception as e:
        logger.error("[%s] 读取K线失败: %s", symbol, e)
        return []

    # 反转为时间升序
    bars = []
    for row in reversed(rows):
        bars.append({
            'bar_time': row[0],
            'open': float(row[1]) if row[1] else 0,
            'high': float(row[2]) if row[2] else 0,
            'low': float(row[3]) if row[3] else 0,
            'close': float(row[4]) if row[4] else 0,
            'volume': int(row[5]) if row[5] else 0,
        })
    return bars


def aggregate_bars(bars_1m: List[dict], tf_minutes: int) -> List[dict]:
    """将 1m K线聚合为更大 timeframe 的 K线。
    按 bar_time 对齐到 tf_minutes 分钟边界。"""
    if tf_minutes <= 1:
        return bars_1m
    if not bars_1m:
        return []

    grouped = defaultdict(list)
    for bar in bars_1m:
        bt = bar['bar_time']
        # 对齐到 tf_minutes 分钟边界
        total_minutes = bt.hour * 60 + bt.minute
        aligned_minute = (total_minutes // tf_minutes) * tf_minutes
        aligned_time = bt.replace(hour=aligned_minute // 60,
                                  minute=aligned_minute % 60,
                                  second=0, microsecond=0)
        grouped[aligned_time].append(bar)

    result = []
    for aligned_time in sorted(grouped.keys()):
        group = grouped[aligned_time]
        result.append({
            'bar_time': aligned_time,
            'open': group[0]['open'],
            'high': max(b['high'] for b in group),
            'low': min(b['low'] for b in group),
            'close': group[-1]['close'],
            'volume': sum(b['volume'] for b in group),
        })
    return result


# ══════════════════════════════════════════════════════════════════
# 7. Swing 点检测
# ══════════════════════════════════════════════════════════════════

def detect_swings(bars: List[dict], n: int) -> List[dict]:
    """检测 Swing High 和 Swing Low 点，并计算 strength。

    Swing High: bars[i].high > max(bars[i-n..i-1].high) 且 > max(bars[i+1..i+n].high)
    Swing Low:  bars[i].low  < min(bars[i-n..i-1].low)  且 < min(bars[i+1..i+n].low)

    V1.3 strength 计算:
        Swing High: strength = 突出度 = current_high - max(左右邻居最高价)
        Swing Low:  strength = 突出度 = min(左右邻居最低价) - current_low
        归一化为 1(普通) / 2(明显) / 3(重要)

    只检测有足够左右确认的点(从 index n 到 len-n-1)。
    返回按时间升序的 swing 点列表。
    """
    swings = []
    if len(bars) < 2 * n + 1:
        return swings

    # 收集所有 swing 的突出度，用于归一化
    raw_swings = []

    for i in range(n, len(bars) - n):
        current_high = bars[i]['high']
        current_low = bars[i]['low']

        # 检查 Swing High
        left_highs = [bars[j]['high'] for j in range(i - n, i)]
        right_highs = [bars[j]['high'] for j in range(i + 1, i + n + 1)]
        max_neighbor_high = max(max(left_highs), max(right_highs))
        if current_high > max_neighbor_high:
            prominence = current_high - max_neighbor_high
            raw_swings.append({
                'bar_time': bars[i]['bar_time'],
                'type': 'HIGH',
                'price': current_high,
                'prominence': prominence,
            })

        # 检查 Swing Low
        left_lows = [bars[j]['low'] for j in range(i - n, i)]
        right_lows = [bars[j]['low'] for j in range(i + 1, i + n + 1)]
        min_neighbor_low = min(min(left_lows), min(right_lows))
        if current_low < min_neighbor_low:
            prominence = min_neighbor_low - current_low
            raw_swings.append({
                'bar_time': bars[i]['bar_time'],
                'type': 'LOW',
                'price': current_low,
                'prominence': prominence,
            })

    if not raw_swings:
        return swings

    # 归一化 strength: 按 prominence 分位
    prominences = sorted(s['prominence'] for s in raw_swings)
    p33 = prominences[len(prominences) // 3] if len(prominences) >= 3 else prominences[0]
    p66 = prominences[2 * len(prominences) // 3] if len(prominences) >= 3 else prominences[-1]

    for s in raw_swings:
        if s['prominence'] >= p66:
            strength = 3  # 重要
        elif s['prominence'] >= p33:
            strength = 2  # 明显
        else:
            strength = 1  # 普通
        swings.append({
            'bar_time': s['bar_time'],
            'type': s['type'],
            'price': s['price'],
            'strength': strength,
        })

    # 按时间排序(同一根K线可能同时是 High 和 Low，罕见但理论可能)
    swings.sort(key=lambda s: s['bar_time'])
    return swings


# ══════════════════════════════════════════════════════════════════
# 8. HH/HL/LH/LL 分类 & 趋势判断
# ══════════════════════════════════════════════════════════════════

def classify_structure_sequence(swings: List[dict]) -> List[dict]:
    """对 Swing 序列中的每个点标注结构标签 HH / HL / LH / LL。

    逻辑:
        对 HIGH 类型: 与前一个 HIGH 比较
            当前 > 前一个 → HH
            当前 < 前一个 → LH
            当前 == 前一个 → EH
        对 LOW 类型: 与前一个 LOW 比较
            当前 > 前一个 → HL
            当前 < 前一个 → LL
            当前 == 前一个 → EL

    输入: 按时间升序的 swing 点列表
    输出: 带 'label' 字段的 swing 点列表(前面没有参照的点 label=None)
    """
    if not swings:
        return []

    last_high = None  # 上一个 HIGH 的 price
    last_low = None   # 上一个 LOW 的 price

    labeled = []
    for s in swings:
        entry = dict(s)  # 浅拷贝
        entry['label'] = None

        if s['type'] == 'HIGH':
            if last_high is not None:
                if s['price'] > last_high:
                    entry['label'] = 'HH'
                elif s['price'] < last_high:
                    entry['label'] = 'LH'
                else:
                    entry['label'] = 'EH'
            last_high = s['price']
        elif s['type'] == 'LOW':
            if last_low is not None:
                if s['price'] > last_low:
                    entry['label'] = 'HL'
                elif s['price'] < last_low:
                    entry['label'] = 'LL'
                else:
                    entry['label'] = 'EL'
            last_low = s['price']

        labeled.append(entry)

    return labeled


def determine_trend_from_sequence(labeled_swings: List[dict]) -> dict:
    """根据结构标签序列判断趋势状态。

    V1.1 规则 (比 V1.0 更稳健，减少频繁跳变):
        UP 确认:   需要交替出现 HH + HL + HH (最少 3 个有效标签)
        DOWN 确认: 需要交替出现 LH + LL + LH (最少 3 个有效标签)
        RANGE:     不满足以上任何条件

    confidence 计算:
        UP:  HH+HL+HH = 60,  +HL = 80,  +HH = 90
        DOWN: LH+LL+LH = 60, +LL = 80,  +LH = 90
        RANGE: 30~50 (混乱结构 30, 有一定方向但不确认 50)

    输出: {
        'trend': 'UP' / 'DOWN' / 'RANGE',
        'confidence': float,
        'structure_sequence': list of labels (最近的标签序列),
        'trend_started_at': datetime or None,
        'last_hh': float or None,
        'last_hl': float or None,
        'last_lh': float or None,
        'last_ll': float or None,
        'swing_count': int,
        'determined_at': datetime or None,
    }
    """
    result = {
        'trend': 'RANGE',
        'confidence': 50.0,
        'structure_sequence': [],
        'trend_started_at': None,
        'last_hh': None, 'last_hl': None,
        'last_lh': None, 'last_ll': None,
        'last_hh_time': None, 'last_hl_time': None,
        'last_lh_time': None, 'last_ll_time': None,
        'swing_count': len(labeled_swings),
        'determined_at': labeled_swings[-1]['bar_time'] if labeled_swings else None,
    }

    # 提取有效标签(排除 None / EH / EL)
    valid_labels = [
        s for s in labeled_swings
        if s.get('label') in ('HH', 'HL', 'LH', 'LL')
    ]

    if len(valid_labels) < 3:
        result['confidence'] = 30.0
        result['structure_sequence'] = [s['label'] for s in valid_labels]
        return result

    # 存储最近的标签序列 (用于 JSONB 写入)
    labels_only = [s['label'] for s in valid_labels]
    result['structure_sequence'] = labels_only[-10:]  # 保留最近 10 个

    # 记录最后出现的各类 swing price 和 bar_time
    for s in reversed(labeled_swings):
        if s.get('label') == 'HH' and result['last_hh'] is None:
            result['last_hh'] = s['price']
            result['last_hh_time'] = s['bar_time']
        elif s.get('label') == 'HL' and result['last_hl'] is None:
            result['last_hl'] = s['price']
            result['last_hl_time'] = s['bar_time']
        elif s.get('label') == 'LH' and result['last_lh'] is None:
            result['last_lh'] = s['price']
            result['last_lh_time'] = s['bar_time']
        elif s.get('label') == 'LL' and result['last_ll'] is None:
            result['last_ll'] = s['price']
            result['last_ll_time'] = s['bar_time']

    # ─── 趋势确认：扫描最近的标签序列 ───
    # 从最近标签向前扫描，寻找连续的趋势结构

    # UP 确认: 在最近标签中寻找 HH...HL...HH 的交替模式
    up_count = _count_trend_pattern(labels_only, bullish=True)
    down_count = _count_trend_pattern(labels_only, bullish=False)

    if up_count >= 3 and up_count > down_count:
        result['trend'] = 'UP'
        result['confidence'] = _calc_confidence(up_count)
        result['trend_started_at'] = _find_trend_start(valid_labels, bullish=True)
    elif down_count >= 3 and down_count > up_count:
        result['trend'] = 'DOWN'
        result['confidence'] = _calc_confidence(down_count)
        result['trend_started_at'] = _find_trend_start(valid_labels, bullish=False)
    else:
        result['trend'] = 'RANGE'
        # RANGE confidence: 有一些方向倾向但不确认
        if up_count == 2 or down_count == 2:
            result['confidence'] = 50.0
        else:
            result['confidence'] = 30.0

    return result


def _count_trend_pattern(labels: list, bullish: bool) -> int:
    """从最近标签向前扫描，计算连续趋势模式长度。

    Bullish pattern: 交替出现 HH 和 HL (如 HH, HL, HH, HL, HH)
    Bearish pattern: 交替出现 LH 和 LL (如 LH, LL, LH, LL, LH)

    返回匹配的连续标签数量。
    """
    if bullish:
        target_set = {'HH', 'HL'}
    else:
        target_set = {'LH', 'LL'}

    # 从尾部向前扫描，找最长连续匹配
    count = 0
    for label in reversed(labels):
        if label in target_set:
            count += 1
        else:
            break  # 遇到不属于该趋势的标签就停止

    return count


def _calc_confidence(pattern_count: int) -> float:
    """根据趋势模式匹配数量计算 confidence。

    3 个 → 60
    4 个 → 80
    5+ 个 → 90
    """
    if pattern_count >= 5:
        return 90.0
    elif pattern_count >= 4:
        return 80.0
    elif pattern_count >= 3:
        return 60.0
    else:
        return 50.0


def _find_trend_start(valid_labels: List[dict], bullish: bool) -> Optional[datetime]:
    """找到趋势开始的时间点(连续模式的第一个标签的 bar_time)。"""
    if bullish:
        target_set = {'HH', 'HL'}
    else:
        target_set = {'LH', 'LL'}

    # 从尾部向前扫描，找到连续模式的起始点
    start_idx = len(valid_labels) - 1
    for i in range(len(valid_labels) - 1, -1, -1):
        if valid_labels[i]['label'] in target_set:
            start_idx = i
        else:
            break

    return valid_labels[start_idx]['bar_time'] if start_idx < len(valid_labels) else None


# ─── V1.0 旧版趋势判断 (保留作为参考/回退) ───

def classify_trend_v1(swings: List[dict]) -> dict:
    """[已废弃 - V1.0] 对最近的 Swing 序列做简单 HH/HL/LH/LL 分类，判断趋势。

    注意: 此函数为 V1.0 逻辑，仅比较最近 2 个 High 和 2 个 Low，
    容易频繁跳变。已被 V1.1 的 classify_structure_sequence() +
    determine_trend_from_sequence() 替代。保留用于对比或回退。
    """
    result = {
        'trend': 'RANGE',
        'last_hh': None, 'last_hl': None,
        'last_lh': None, 'last_ll': None,
        'swing_count': len(swings),
        'determined_at': swings[-1]['bar_time'] if swings else None,
    }

    if len(swings) < 4:
        return result

    highs = [s for s in swings if s['type'] == 'HIGH']
    lows = [s for s in swings if s['type'] == 'LOW']

    if len(highs) < 2 or len(lows) < 2:
        return result

    h_prev, h_curr = highs[-2], highs[-1]
    l_prev, l_curr = lows[-2], lows[-1]

    if h_curr['price'] > h_prev['price']:
        high_rel = 'HH'
        result['last_hh'] = h_curr['price']
    elif h_curr['price'] < h_prev['price']:
        high_rel = 'LH'
        result['last_lh'] = h_curr['price']
    else:
        high_rel = 'EH'

    if l_curr['price'] > l_prev['price']:
        low_rel = 'HL'
        result['last_hl'] = l_curr['price']
    elif l_curr['price'] < l_prev['price']:
        low_rel = 'LL'
        result['last_ll'] = l_curr['price']
    else:
        low_rel = 'EL'

    if high_rel == 'HH' and low_rel == 'HL':
        result['trend'] = 'UP'
    elif high_rel == 'LH' and low_rel == 'LL':
        result['trend'] = 'DOWN'
    else:
        result['trend'] = 'RANGE'

    result['determined_at'] = swings[-1]['bar_time']
    return result


# ══════════════════════════════════════════════════════════════════
# 9. 写入 Swing 点和趋势状态
# ══════════════════════════════════════════════════════════════════

def write_swings(conn, symbol: str, timeframe: str, swings: List[dict]) -> int:
    """批量写入 Swing 点(ON CONFLICT 幂等), V1.3 含 strength"""
    if not swings:
        return 0
    sql = f"""
        INSERT INTO {args.swing_table}
            (symbol, timeframe, bar_time, type, price, strength)
        VALUES (%s, %s, %s, %s, %s, %s)
        ON CONFLICT (symbol, timeframe, bar_time, type) DO UPDATE SET
            strength = EXCLUDED.strength
    """
    rows = [(symbol, timeframe, s['bar_time'], s['type'], s['price'],
             s.get('strength', 1)) for s in swings]
    try:
        with conn.cursor() as cur:
            psycopg2.extras.execute_batch(cur, sql, rows)
        return len(rows)
    except Exception as e:
        logger.error("[%s/%s] 写入 Swing 点失败: %s", symbol, timeframe, e)
        return 0


def write_structure_state(conn, symbol: str, timeframe: str, state: dict) -> bool:
    """写入趋势状态(ON CONFLICT 幂等) - V1.1 含 confidence / structure_sequence / trend_started_at / previous_trend / trend_duration_seconds"""
    if state.get('determined_at') is None:
        return False

    # 将 structure_sequence list 转为 JSON 字符串
    seq_json = json.dumps(state.get('structure_sequence', []))

    sql = f"""
        INSERT INTO {args.state_table}
            (symbol, timeframe, trend, previous_trend, last_hh, last_hl, last_lh, last_ll,
             swing_count, confidence, structure_sequence, trend_started_at,
             trend_duration_seconds, determined_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s, %s, %s)
        ON CONFLICT (symbol, timeframe, determined_at)
        DO UPDATE SET
            trend = EXCLUDED.trend,
            previous_trend = EXCLUDED.previous_trend,
            last_hh = EXCLUDED.last_hh,
            last_hl = EXCLUDED.last_hl,
            last_lh = EXCLUDED.last_lh,
            last_ll = EXCLUDED.last_ll,
            swing_count = EXCLUDED.swing_count,
            confidence = EXCLUDED.confidence,
            structure_sequence = EXCLUDED.structure_sequence,
            trend_started_at = EXCLUDED.trend_started_at,
            trend_duration_seconds = EXCLUDED.trend_duration_seconds
    """
    try:
        with conn.cursor() as cur:
            cur.execute(sql, (
                symbol, timeframe, state['trend'],
                state.get('previous_trend'),
                state['last_hh'], state['last_hl'],
                state['last_lh'], state['last_ll'],
                state['swing_count'], state.get('confidence', 50.0),
                seq_json, state.get('trend_started_at'),
                state.get('trend_duration_seconds'),
                state['determined_at'],
            ))
        return True
    except Exception as e:
        logger.error("[%s/%s] 写入趋势状态失败: %s", symbol, timeframe, e)
        return False


# ══════════════════════════════════════════════════════════════════
# 9b. 结构事件检测与写入 (V1.2 BOS / CHoCH)
# ══════════════════════════════════════════════════════════════════

def detect_structure_event(
    symbol: str,
    timeframe: str,
    bar_time,
    close_price: float,
    previous_trend: Optional[str],
    current_trend: str,
    last_hh: Optional[float],
    last_hl: Optional[float],
    last_lh: Optional[float],
    last_ll: Optional[float],
    last_hh_time=None,
    last_hl_time=None,
    last_lh_time=None,
    last_ll_time=None,
    structure_sequence: list = None,
    confidence: float = 50.0,
) -> Optional[dict]:
    """根据当前结构状态判断是否产生 BOS / CHoCH 事件。

    优先级: CHoCH > BOS (同一 bar 触发 CHoCH 则不写 BOS)

    CHoCH_DOWN: previous_trend=UP 且 close < last_hl (上涨结构被破坏)
    CHoCH_UP:   previous_trend=DOWN 且 close > last_lh (下跌结构被破坏)
    BOS_UP:     current_trend=UP 且 close > last_hh (向上结构突破)
    BOS_DOWN:   current_trend=DOWN 且 close < last_ll (向下结构突破)

    RANGE 状态不产生事件。

    返回: event dict 或 None
    """
    if structure_sequence is None:
        structure_sequence = []

    # RANGE 不产生事件
    if previous_trend == 'RANGE' and current_trend == 'RANGE':
        return None

    def _make_event(event_type, direction, ref_price, ref_time):
        """构建事件 dict，自动计算 break_size / break_percent"""
        brk_size = abs(close_price - ref_price) if ref_price else None
        brk_pct = None
        if ref_price and ref_price != 0:
            brk_pct = round((brk_size / ref_price) * 100, 4)
        return {
            'symbol': symbol,
            'timeframe': timeframe,
            'event_time': bar_time,
            'event_type': event_type,
            'direction': direction,
            'price': close_price,
            'reference_price': ref_price,
            'reference_swing_time': ref_time,
            'break_size': round(brk_size, 6) if brk_size is not None else None,
            'break_percent': brk_pct,
            'previous_trend': previous_trend,
            'current_trend': current_trend,
            'confidence': confidence,
            'structure_sequence': structure_sequence,
        }

    # ─── CHoCH 检测 (优先) ───
    if previous_trend == 'UP' and last_hl is not None:
        if close_price < last_hl:
            return _make_event('CHoCH', 'DOWN', last_hl, last_hl_time)

    if previous_trend == 'DOWN' and last_lh is not None:
        if close_price > last_lh:
            return _make_event('CHoCH', 'UP', last_lh, last_lh_time)

    # ─── BOS 检测 ───
    if current_trend == 'UP' and last_hh is not None:
        if close_price > last_hh:
            return _make_event('BOS', 'UP', last_hh, last_hh_time)

    if current_trend == 'DOWN' and last_ll is not None:
        if close_price < last_ll:
            return _make_event('BOS', 'DOWN', last_ll, last_ll_time)

    return None


def write_structure_event(conn, event: Optional[dict]) -> bool:
    """写入结构事件(ON CONFLICT 幂等)。返回 True 表示成功写入新行。"""
    if event is None:
        return False

    seq_json = json.dumps(event.get('structure_sequence', []))

    # V1.2.1: 尝试解析 reference_swing_id
    ref_swing_id = None
    ref_swing_time = event.get('reference_swing_time')
    if ref_swing_time is not None:
        ref_swing_id = _resolve_swing_id(
            conn,
            event['symbol'], event['timeframe'],
            ref_swing_time, event.get('reference_price')
        )

    sql = f"""
        INSERT INTO {args.event_table}
            (symbol, timeframe, event_time, event_type, direction,
             price, reference_price, reference_swing_time, reference_swing_id,
             break_size, break_percent,
             previous_trend, current_trend, confidence, structure_sequence)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)
        ON CONFLICT (symbol, timeframe, event_time, event_type, direction)
        DO NOTHING
    """
    try:
        with conn.cursor() as cur:
            cur.execute(sql, (
                event['symbol'], event['timeframe'],
                event['event_time'], event['event_type'], event['direction'],
                event['price'], event.get('reference_price'),
                ref_swing_time, ref_swing_id,
                event.get('break_size'), event.get('break_percent'),
                event.get('previous_trend'), event.get('current_trend'),
                event.get('confidence'), seq_json,
            ))
            return cur.rowcount == 1
    except Exception as e:
        logger.error("[%s/%s] 写入结构事件失败: %s", event['symbol'], event['timeframe'], e)
        return False


def _resolve_swing_id(conn, symbol: str, timeframe: str,
                      bar_time, price: Optional[float]) -> Optional[int]:
    """根据 symbol/timeframe/bar_time/price 查找 cm_swing_points.id。

    返回匹配的 swing 点 ID，找不到则返回 None。
    """
    sql = f"""
        SELECT id FROM {args.swing_table}
        WHERE symbol = %s AND timeframe = %s AND bar_time = %s
    """
    params = [symbol, timeframe, bar_time]
    if price is not None:
        sql += " AND price = %s"
        params.append(price)
    sql += " LIMIT 1"

    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            row = cur.fetchone()
            return row[0] if row else None
    except Exception:
        return None


# ══════════════════════════════════════════════════════════════════
# 9c. 结构快照写入 (V1.2.1)
# ══════════════════════════════════════════════════════════════════

def write_structure_snapshot(conn, symbol: str, snapshot_time,
                             timeframe_states: dict,
                             latest_event: Optional[dict] = None) -> bool:
    """写入多周期结构快照(ON CONFLICT 幂等)。

    timeframe_states 格式:
        {"1m": {"trend": "UP", "confidence": 60, ...}, "5m": {...}, ...}

    latest_event 格式 (可选):
        {"event_type": "CHoCH", "direction": "UP", "timeframe": "1m", ...}
    """
    if not timeframe_states:
        return False

    tf_json = json.dumps(timeframe_states)
    ev_json = json.dumps(latest_event) if latest_event else None

    sql = f"""
        INSERT INTO {args.snapshot_table}
            (symbol, snapshot_time, timeframes, latest_event)
        VALUES (%s, %s, %s::jsonb, %s::jsonb)
        ON CONFLICT (symbol, snapshot_time)
        DO UPDATE SET
            timeframes = EXCLUDED.timeframes,
            latest_event = EXCLUDED.latest_event
    """
    try:
        with conn.cursor() as cur:
            cur.execute(sql, (symbol, snapshot_time, tf_json, ev_json))
        return True
    except Exception as e:
        logger.error("[%s] 写入结构快照失败: %s", symbol, e)
        return False


# ══════════════════════════════════════════════════════════════════
# 10. 单轮处理
# ══════════════════════════════════════════════════════════════════

# 缓存上次检测到的最新 swing 的 bar_time，避免重复日志
_last_swing_time: dict = {}  # (symbol, timeframe) -> bar_time
_last_trend: dict = {}       # (symbol, timeframe) -> trend string
_trend_started_at_cache: dict = {}  # (symbol, timeframe) -> datetime (趋势开始时间缓存)
_last_event: dict = {}       # (symbol, timeframe) -> latest event dict (for snapshot)
_pending_choch: dict = {}    # V1.3: (symbol, timeframe) -> pending CHoCH event awaiting confirmation

_stats = {
    'swings_written': 0,
    'states_written': 0,
    'events_written': 0,
    'snapshots_written': 0,
    'rounds': 0,
}


def process_symbol_timeframe(conn, symbol: str, timeframe: str, bars_1m: List[dict]):
    """处理单个 symbol + timeframe 的完整流程 (V1.1)"""
    tf_minutes = TF_MINUTES.get(timeframe, 1)
    bars = aggregate_bars(bars_1m, tf_minutes)

    if len(bars) < 2 * args.swing_n + 1:
        return  # K线不够，无法检测

    # 检测 Swing 点
    swings = detect_swings(bars, args.swing_n)
    if not swings:
        return

    # 写入新检测到的 Swing 点
    key = (symbol, timeframe)
    last_time = _last_swing_time.get(key)

    # 只写入比上次更新的 swing 点(增量)
    if last_time is not None:
        new_swings = [s for s in swings if s['bar_time'] > last_time]
    else:
        new_swings = swings  # 首次运行全量写入

    if new_swings:
        n_written = write_swings(conn, symbol, timeframe, new_swings)
        _stats['swings_written'] += n_written
        _last_swing_time[key] = swings[-1]['bar_time']

    # V1.1: 结构序列标注 + 趋势确认
    recent_swings = swings[-args.swing_lookback:]
    labeled = classify_structure_sequence(recent_swings)
    state = determine_trend_from_sequence(labeled)

    # ─── V1.1.1: previous_trend + trend_duration_seconds ───
    prev_trend = _last_trend.get(key)
    state['previous_trend'] = prev_trend

    # 管理 trend_started_at:
    #   趋势变化 → 重置为 determine_trend_from_sequence 计算出的起始时间
    #   趋势未变 → 保留缓存中的起始时间 (duration 持续累加)
    if prev_trend is None or state['trend'] != prev_trend:
        # 趋势变化或首次运行: 用结构分析得出的起始时间
        started = state.get('trend_started_at') or state.get('determined_at')
        _trend_started_at_cache[key] = started
    else:
        # 趋势未变: 保留已有的起始时间
        started = _trend_started_at_cache.get(key)
        if started is None:
            started = state.get('trend_started_at') or state.get('determined_at')
            _trend_started_at_cache[key] = started
        state['trend_started_at'] = started

    # 计算 trend_duration_seconds
    determined = state.get('determined_at')
    if started and determined:
        # 确保两者可比较 (都转为 naive 或 aware)
        if hasattr(started, 'tzinfo') and started.tzinfo is not None:
            if not (hasattr(determined, 'tzinfo') and determined.tzinfo is not None):
                determined = determined.replace(tzinfo=started.tzinfo)
        elif hasattr(determined, 'tzinfo') and determined.tzinfo is not None:
            started = started.replace(tzinfo=determined.tzinfo)
        delta = determined - started
        state['trend_duration_seconds'] = max(0, int(delta.total_seconds()))
    else:
        state['trend_duration_seconds'] = 0

    # 写入趋势状态
    if state['determined_at'] is not None:
        ok = write_structure_state(conn, symbol, timeframe, state)
        if ok:
            _stats['states_written'] += 1

        # 趋势变化时打印 (含 duration)
        if state['trend'] != prev_trend:
            if prev_trend is not None:
                logger.info(
                    "[%s/%s] 趋势变化: %s → %s confidence=%.0f duration=%ds seq=%s",
                    symbol, timeframe, prev_trend, state['trend'],
                    state['confidence'], state.get('trend_duration_seconds', 0),
                    state['structure_sequence'][-5:])
            _last_trend[key] = state['trend']

    # ─── V1.2: 结构事件检测 (BOS / CHoCH) ───
    # 用最新 bar 的 close 作为判断价格
    if bars:
        latest_bar = bars[-1]
        event = detect_structure_event(
            symbol=symbol,
            timeframe=timeframe,
            bar_time=latest_bar['bar_time'],
            close_price=latest_bar['close'],
            previous_trend=prev_trend,
            current_trend=state['trend'],
            last_hh=state['last_hh'],
            last_hl=state['last_hl'],
            last_lh=state['last_lh'],
            last_ll=state['last_ll'],
            last_hh_time=state.get('last_hh_time'),
            last_hl_time=state.get('last_hl_time'),
            last_lh_time=state.get('last_lh_time'),
            last_ll_time=state.get('last_ll_time'),
            structure_sequence=state.get('structure_sequence', []),
            confidence=state.get('confidence', 50.0),
        )
        if event is not None:
            written = write_structure_event(conn, event)
            if written:
                _stats['events_written'] += 1
                _last_event[key] = event
                logger.info(
                    "[%s/%s] 结构事件: %s_%s price=%.2f ref=%.2f brk=%.2f(%.4f%%) confidence=%.0f",
                    symbol, timeframe,
                    event['event_type'], event['direction'],
                    event['price'],
                    event.get('reference_price', 0),
                    event.get('break_size', 0) or 0,
                    event.get('break_percent', 0) or 0,
                    event.get('confidence', 0))

            # V1.3: CHoCH → 记录 pending，等待下一轮确认
            if event['event_type'] == 'CHoCH':
                _pending_choch[key] = event

        # V1.3: CHoCH_CONFIRM 检测
        # 如果有 pending CHoCH，检查趋势是否已经转向确认
        pending = _pending_choch.get(key)
        if pending is not None:
            confirmed = False
            if pending['direction'] == 'DOWN' and state['trend'] == 'DOWN':
                confirmed = True
            elif pending['direction'] == 'UP' and state['trend'] == 'UP':
                confirmed = True

            if confirmed:
                # 生成 CHoCH_CONFIRM 事件
                confirm_event = {
                    'symbol': symbol,
                    'timeframe': timeframe,
                    'event_time': latest_bar['bar_time'],
                    'event_type': 'CHoCH_CONFIRM',
                    'direction': pending['direction'],
                    'price': latest_bar['close'],
                    'reference_price': pending.get('reference_price'),
                    'reference_swing_time': pending.get('reference_swing_time'),
                    'break_size': pending.get('break_size'),
                    'break_percent': pending.get('break_percent'),
                    'previous_trend': pending.get('previous_trend'),
                    'current_trend': state['trend'],
                    'confidence': state.get('confidence', 50.0),
                    'structure_sequence': state.get('structure_sequence', []),
                }
                written = write_structure_event(conn, confirm_event)
                if written:
                    _stats['events_written'] += 1
                    _last_event[key] = confirm_event
                    logger.info(
                        "[%s/%s] 结构事件: CHoCH_CONFIRM_%s (趋势确认反转)",
                        symbol, timeframe, pending['direction'])
                # 清除 pending
                del _pending_choch[key]


def run_once(conn, symbols: list):
    """一轮处理所有合约所有 timeframe，并写入结构快照"""
    for symbol in symbols:
        bars_1m = fetch_bars(conn, symbol, args.lookback_bars)
        if not bars_1m:
            continue
        for tf in TIMEFRAMES:
            if tf not in TF_MINUTES:
                logger.warning("不支持的 timeframe: %s，跳过", tf)
                continue
            process_symbol_timeframe(conn, symbol, tf, bars_1m)

        # V1.2.1: 写入结构快照 (汇总该 symbol 所有 timeframe 的趋势状态)
        tf_states = {}
        for tf in TIMEFRAMES:
            key = (symbol, tf)
            trend = _last_trend.get(key)
            if trend is not None:
                started = _trend_started_at_cache.get(key)
                tf_states[tf] = {
                    'trend': trend,
                    'confidence': None,  # 精确值在 state 里，这里取缓存概要
                }
                if started:
                    tf_states[tf]['trend_started_at'] = str(started)

        if tf_states:
            # 找最近一次事件 (跨所有 timeframe)
            latest_ev = None
            for tf in TIMEFRAMES:
                ev = _last_event.get((symbol, tf))
                if ev is not None:
                    if latest_ev is None or ev['event_time'] > latest_ev['event_time']:
                        latest_ev = ev
            ev_summary = None
            if latest_ev:
                ev_summary = {
                    'event_type': latest_ev['event_type'],
                    'direction': latest_ev['direction'],
                    'timeframe': latest_ev['timeframe'],
                    'event_time': str(latest_ev['event_time']),
                    'price': float(latest_ev['price']),
                }

            snapshot_time = bars_1m[-1]['bar_time'] if bars_1m else datetime.now()
            ok = write_structure_snapshot(conn, symbol, snapshot_time, tf_states, ev_summary)
            if ok:
                _stats['snapshots_written'] += 1

    _stats['rounds'] += 1


# ══════════════════════════════════════════════════════════════════
# 11. 状态打印
# ══════════════════════════════════════════════════════════════════

def _status_loop():
    while not _stop.is_set():
        _stop.wait(args.status_interval)
        if _stop.is_set():
            break
        now_str = datetime.now().strftime('%H:%M:%S')
        # 构建带 confidence 的趋势摘要 (从缓存推算 duration)
        trend_parts = []
        now_ts = datetime.now()
        for (s, tf), t in sorted(_last_trend.items()):
            started = _trend_started_at_cache.get((s, tf))
            if started:
                try:
                    if hasattr(started, 'tzinfo') and started.tzinfo is not None:
                        dur = int((now_ts.replace(tzinfo=started.tzinfo) - started).total_seconds())
                    else:
                        dur = int((now_ts - started).total_seconds())
                    trend_parts.append(f"{s}/{tf}={t}({dur}s)")
                except Exception:
                    trend_parts.append(f"{s}/{tf}={t}")
            else:
                trend_parts.append(f"{s}/{tf}={t}")

        logger.info(
            "[状态 %s] 轮次=%d  Swing写入=%d  趋势写入=%d  事件写入=%d  快照=%d  当前趋势: %s",
            now_str, _stats['rounds'], _stats['swings_written'],
            _stats['states_written'], _stats['events_written'],
            _stats['snapshots_written'],
            '  '.join(trend_parts) or '(无)'
        )


# ══════════════════════════════════════════════════════════════════
# 12. 入口
# ══════════════════════════════════════════════════════════════════

def main():
    logger.info("=" * 60)
    logger.info("  CM Trend Detector (Swing 点趋势识别)")
    logger.info("  DB:         %s:%s/%s",
                DB_CONFIG['host'], DB_CONFIG['port'], DB_CONFIG['dbname'])
    logger.info("  K线源表:    %s", args.bar_table)
    logger.info("  Swing 表:   %s", args.swing_table)
    logger.info("  趋势表:     %s", args.state_table)
    logger.info("  事件表:     %s", args.event_table)
    logger.info("  快照表:     %s", args.snapshot_table)
    logger.info("  Timeframes: %s", ', '.join(TIMEFRAMES))
    logger.info("  Swing N:    %d (左右各%d根确认)", args.swing_n, args.swing_n)
    logger.info("  K线回溯:    %d 根", args.lookback_bars)
    logger.info("  轮询间隔:   %.1fs", args.poll_interval)
    logger.info("=" * 60)

    if not HAS_PSYCOPG2:
        logger.error("缺少 psycopg2 库，无法运行")
        sys.exit(1)

    symbols = load_symbols()
    if not symbols:
        logger.error("合约列表为空")
        sys.exit(1)

    # 验证 timeframe 合法
    for tf in TIMEFRAMES:
        if tf not in TF_MINUTES:
            logger.error("不支持的 timeframe: %s (支持: %s)",
                         tf, ', '.join(TF_MINUTES.keys()))
            sys.exit(1)

    # 验证 DB 连接
    conn = get_db_conn()
    if conn is None:
        logger.error("DB 连接失败，退出")
        sys.exit(1)

    # 建表
    ensure_tables(conn)

    # 启动状态打印线程
    status_thread = threading.Thread(target=_status_loop, daemon=True, name='Status')
    status_thread.start()

    logger.info("系统就绪 (Ctrl+C 停止)")

    # 主循环
    try:
        while not _stop.is_set():
            t0 = time.monotonic()
            conn = get_db_conn()
            if conn is not None:
                try:
                    run_once(conn, symbols)
                except Exception as e:
                    logger.error("处理异常: %s", e)
            elapsed = time.monotonic() - t0
            _stop.wait(max(0.0, args.poll_interval - elapsed))
    finally:
        _stop.set()
        logger.info("已退出。累计: Swing=%d  趋势=%d  事件=%d  快照=%d  轮次=%d",
                    _stats['swings_written'], _stats['states_written'],
                    _stats['events_written'], _stats['snapshots_written'],
                    _stats['rounds'])


if __name__ == '__main__':
    main()
