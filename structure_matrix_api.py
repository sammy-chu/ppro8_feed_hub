#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Structure Matrix API — 多周期结构状态 HTTP 接口 (V1.4)
======================================================

为 Dashboard 前端提供：
    - 每个合约的多周期趋势状态 (1m / 5m / 15m / 1h)
    - 最近结构事件 (BOS / CHoCH / CHoCH_CONFIRM)
    - 结构快照数据
    - K线数据 + Swing / Event 叠加标记
    - 事件复盘 (replay)
    - 事件统计

端点:
    GET /api/matrix                  全部合约结构矩阵
    GET /api/matrix/{symbol}         单合约结构矩阵
    GET /api/events?symbol=&type=    最近结构事件
    GET /api/snapshot/{symbol}       最新结构快照
    GET /api/bars                    K线数据 (V1.4)
    GET /api/overlays               Swing + Event 叠加标记 (V1.4)
    GET /api/replay                  事件复盘 (V1.4)
    GET /api/stats/events            事件统计 (V1.4)
    GET /health                      健康检查

用法:
    python structure_matrix_api.py
    python structure_matrix_api.py --port 8080
    python structure_matrix_api.py --host 0.0.0.0 --port 9000

依赖:
    pip install psycopg2-binary flask
"""

import os
import sys
import json
import argparse
from datetime import datetime, date
from decimal import Decimal

try:
    import psycopg2
    import psycopg2.extras
except ImportError:
    print("错误: pip install psycopg2-binary")
    sys.exit(1)

try:
    from flask import Flask, jsonify, request
except ImportError:
    print("错误: pip install flask")
    sys.exit(1)


# ── 参数 ──

parser = argparse.ArgumentParser(description='Structure Matrix API')
parser.add_argument('--host', type=str, default='0.0.0.0', help='监听地址')
parser.add_argument('--port', type=int, default=8088, help='监听端口')
parser.add_argument('--debug', action='store_true', help='Flask debug 模式')
api_args = parser.parse_args()

DB_CONFIG = {
    'host':     os.getenv('DB_HOST',     '192.168.31.177'),
    'port':     int(os.getenv('DB_PORT', '5432')),
    'dbname':   os.getenv('DB_NAME',     'ppro8_market_data'),
    'user':     os.getenv('DB_USER',     'postgres'),
    'password': os.getenv('DB_PASSWORD', 'postgres'),
    'connect_timeout': 10,
}

STATE_TABLE    = 'market_data.cm_structure_states'
EVENT_TABLE    = 'market_data.cm_structure_events'
SNAPSHOT_TABLE = 'market_data.cm_structure_snapshots'
BAR_TABLE      = 'market_data.cm_minute_bars'
SWING_TABLE    = 'market_data.cm_swing_points'

app = Flask(__name__, static_folder='public', static_url_path='/public')


# ── JSON 序列化助手 ──

def _json_serial(obj):
    """处理 datetime / Decimal / date 等非标准 JSON 类型"""
    if isinstance(obj, (datetime, date)):
        return obj.isoformat()
    if isinstance(obj, Decimal):
        return float(obj)
    raise TypeError(f"Type {type(obj)} not serializable")


def _to_dict(row, cur):
    """将 DictCursor row 转为可 JSON 序列化的 dict"""
    if row is None:
        return None
    d = dict(row)
    for k, v in d.items():
        if isinstance(v, (datetime, date)):
            d[k] = v.isoformat()
        elif isinstance(v, Decimal):
            d[k] = float(v)
    return d


def _label_swings(swings):
    """为 swing 点列表添加 structure_label (HH/HL/LH/LL)。
    输入: 按时间升序的 swing dict 列表 (需有 type, price)
    """
    last_high = None
    last_low = None
    for s in swings:
        s['structure_label'] = None
        price = s.get('price')
        if price is None:
            continue
        if isinstance(price, Decimal):
            price = float(price)
        if s.get('type') == 'HIGH':
            if last_high is not None:
                if price > last_high:
                    s['structure_label'] = 'HH'
                elif price < last_high:
                    s['structure_label'] = 'LH'
                else:
                    s['structure_label'] = 'EH'
            last_high = price
        elif s.get('type') == 'LOW':
            if last_low is not None:
                if price > last_low:
                    s['structure_label'] = 'HL'
                elif price < last_low:
                    s['structure_label'] = 'LL'
                else:
                    s['structure_label'] = 'EL'
            last_low = price
    return swings


# ── DB 连接 ──

def get_conn():
    try:
        conn = psycopg2.connect(**DB_CONFIG)
        conn.autocommit = True
        return conn
    except Exception as e:
        return None


# ── API: 健康检查 ──

@app.route('/health')
def health():
    conn = get_conn()
    if conn is None:
        return jsonify({'status': 'error', 'message': 'DB connection failed'}), 503
    conn.close()
    return jsonify({'status': 'ok', 'time': datetime.now().isoformat()})


# ── API: 全部合约结构矩阵 ──

@app.route('/api/matrix')
def get_matrix_all():
    conn = get_conn()
    if conn is None:
        return jsonify({'error': 'DB connection failed'}), 503

    sql = f"""
        SELECT DISTINCT ON (symbol, timeframe)
            symbol,
            timeframe,
            trend,
            previous_trend,
            confidence,
            trend_started_at,
            trend_duration_seconds,
            structure_sequence,
            determined_at
        FROM {STATE_TABLE}
        ORDER BY symbol, timeframe, determined_at DESC
    """

    try:
        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute(sql)
            rows = cur.fetchall()
    finally:
        conn.close()

    # 按 symbol 分组
    matrix = {}
    for row in rows:
        sym = row['symbol']
        if sym not in matrix:
            matrix[sym] = {'symbol': sym, 'timeframes': {}}
        matrix[sym]['timeframes'][row['timeframe']] = {
            'trend': row['trend'],
            'previous_trend': row['previous_trend'],
            'confidence': float(row['confidence']) if row['confidence'] else None,
            'trend_duration_seconds': row['trend_duration_seconds'],
            'structure_sequence': row['structure_sequence'],
            'determined_at': row['determined_at'].isoformat() if row['determined_at'] else None,
        }

    return app.response_class(
        response=json.dumps(list(matrix.values()), default=_json_serial),
        status=200,
        mimetype='application/json'
    )


# ── API: 单合约结构矩阵 ──

@app.route('/api/matrix/<path:symbol>')
def get_matrix_symbol(symbol):
    conn = get_conn()
    if conn is None:
        return jsonify({'error': 'DB connection failed'}), 503

    # 获取趋势状态
    state_sql = f"""
        SELECT DISTINCT ON (timeframe)
            timeframe,
            trend,
            previous_trend,
            confidence,
            trend_started_at,
            trend_duration_seconds,
            structure_sequence,
            last_hh, last_hl, last_lh, last_ll,
            determined_at
        FROM {STATE_TABLE}
        WHERE symbol = %s
        ORDER BY timeframe, determined_at DESC
    """

    # 获取最近事件
    event_sql = f"""
        SELECT
            timeframe,
            event_time,
            event_type,
            direction,
            price,
            reference_price,
            break_size,
            break_percent,
            confidence
        FROM {EVENT_TABLE}
        WHERE symbol = %s
        ORDER BY event_time DESC
        LIMIT 10
    """

    try:
        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute(state_sql, (symbol,))
            state_rows = cur.fetchall()

            cur.execute(event_sql, (symbol,))
            event_rows = cur.fetchall()
    finally:
        conn.close()

    if not state_rows:
        return jsonify({'error': f'Symbol not found: {symbol}'}), 404

    result = {
        'symbol': symbol,
        'timeframes': {},
        'recent_events': [],
    }

    for row in state_rows:
        result['timeframes'][row['timeframe']] = {
            'trend': row['trend'],
            'previous_trend': row['previous_trend'],
            'confidence': float(row['confidence']) if row['confidence'] else None,
            'trend_duration_seconds': row['trend_duration_seconds'],
            'structure_sequence': row['structure_sequence'],
            'last_hh': float(row['last_hh']) if row['last_hh'] else None,
            'last_hl': float(row['last_hl']) if row['last_hl'] else None,
            'last_lh': float(row['last_lh']) if row['last_lh'] else None,
            'last_ll': float(row['last_ll']) if row['last_ll'] else None,
            'determined_at': row['determined_at'].isoformat() if row['determined_at'] else None,
        }

    for row in event_rows:
        result['recent_events'].append({
            'timeframe': row['timeframe'],
            'event_time': row['event_time'].isoformat() if row['event_time'] else None,
            'event_type': row['event_type'],
            'direction': row['direction'],
            'price': float(row['price']) if row['price'] else None,
            'reference_price': float(row['reference_price']) if row['reference_price'] else None,
            'break_size': float(row['break_size']) if row['break_size'] else None,
            'break_percent': float(row['break_percent']) if row['break_percent'] else None,
            'confidence': float(row['confidence']) if row['confidence'] else None,
        })

    return app.response_class(
        response=json.dumps(result, default=_json_serial),
        status=200,
        mimetype='application/json'
    )


# ── API: 结构事件查询 ──

@app.route('/api/events')
def get_events():
    conn = get_conn()
    if conn is None:
        return jsonify({'error': 'DB connection failed'}), 503

    symbol = request.args.get('symbol')
    event_type = request.args.get('type')
    direction = request.args.get('direction')
    limit = request.args.get('limit', 50, type=int)

    conditions = []
    params = []

    if symbol:
        conditions.append("symbol = %s")
        params.append(symbol)
    if event_type:
        conditions.append("event_type = %s")
        params.append(event_type.upper())
    if direction:
        conditions.append("direction = %s")
        params.append(direction.upper())

    where = f"WHERE {' AND '.join(conditions)}" if conditions else ""

    sql = f"""
        SELECT
            symbol, timeframe, event_time, event_type, direction,
            price, reference_price, break_size, break_percent,
            previous_trend, current_trend, confidence, structure_sequence
        FROM {EVENT_TABLE}
        {where}
        ORDER BY event_time DESC
        LIMIT %s
    """
    params.append(limit)

    try:
        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
    finally:
        conn.close()

    events = [_to_dict(row, None) for row in rows]
    return app.response_class(
        response=json.dumps(events, default=_json_serial),
        status=200,
        mimetype='application/json'
    )


# ── API: 结构快照 ──

@app.route('/api/snapshot/<path:symbol>')
def get_snapshot(symbol):
    conn = get_conn()
    if conn is None:
        return jsonify({'error': 'DB connection failed'}), 503

    sql = f"""
        SELECT symbol, snapshot_time, timeframes, latest_event
        FROM {SNAPSHOT_TABLE}
        WHERE symbol = %s
        ORDER BY snapshot_time DESC
        LIMIT 1
    """

    try:
        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute(sql, (symbol,))
            row = cur.fetchone()
    finally:
        conn.close()

    if not row:
        return jsonify({'error': f'No snapshot for: {symbol}'}), 404

    result = _to_dict(row, None)
    return app.response_class(
        response=json.dumps(result, default=_json_serial),
        status=200,
        mimetype='application/json'
    )


# ══════════════════════════════════════════════════════════════════
# V1.4: K线 / 叠加标记 / 复盘 / 统计
# ══════════════════════════════════════════════════════════════════

# ── API: K线数据 ──

@app.route('/api/bars')
def get_bars():
    """返回 K线数据。支持 1m 及聚合周期。
    数据源: 始终从 cm_minute_bars 读取，5m/15m/1h 通过聚合生成。
    参数: symbol (必需), timeframe (默认1m), limit (默认300), start, end
    """
    conn = get_conn()
    if conn is None:
        return jsonify({'error': 'DB connection failed'}), 503

    symbol = request.args.get('symbol')
    if not symbol:
        return jsonify({'error': 'symbol is required'}), 400

    timeframe = request.args.get('timeframe', '1m')
    limit = request.args.get('limit', 300, type=int)
    start = request.args.get('start')  # ISO datetime
    end = request.args.get('end')      # ISO datetime

    # 聚合倍数: 请求 5m/300 bars 需要 300*5=1500 根 1m bars
    tf_minutes = {'1m': 1, '5m': 5, '15m': 15, '1h': 60}.get(timeframe, 1)
    fetch_limit = limit * tf_minutes

    # 构建查询 — 始终从 cm_minute_bars 读取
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
    params.append(fetch_limit)

    try:
        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
    finally:
        conn.close()

    # 反转为时间升序
    bars_1m = [_to_dict(r, None) for r in reversed(rows)]

    # 如果 timeframe != 1m，聚合为目标周期
    if tf_minutes > 1:
        bars_1m = _aggregate_bars(bars_1m, tf_minutes)

    return app.response_class(
        response=json.dumps(bars_1m, default=_json_serial),
        status=200,
        mimetype='application/json'
    )


def _aggregate_bars(bars, tf_minutes):
    """将 1m bars 聚合为 tf_minutes 分钟周期"""
    from collections import defaultdict
    if not bars:
        return []

    grouped = defaultdict(list)
    for bar in bars:
        bt_str = bar['bar_time']
        # 解析时间
        if isinstance(bt_str, str):
            try:
                bt = datetime.fromisoformat(bt_str.replace('Z', '+00:00'))
            except Exception:
                bt = datetime.fromisoformat(bt_str)
        else:
            bt = bt_str

        total_minutes = bt.hour * 60 + bt.minute
        aligned_minute = (total_minutes // tf_minutes) * tf_minutes
        aligned_time = bt.replace(hour=aligned_minute // 60,
                                  minute=aligned_minute % 60,
                                  second=0, microsecond=0)
        grouped[aligned_time.isoformat()].append(bar)

    result = []
    for aligned_key in sorted(grouped.keys()):
        group = grouped[aligned_key]
        result.append({
            'bar_time': aligned_key,
            'open': group[0]['open'],
            'high': max(b['high'] for b in group),
            'low': min(b['low'] for b in group),
            'close': group[-1]['close'],
            'volume': sum(b['volume'] or 0 for b in group),
        })
    return result


# ── API: 叠加标记 (Swing + Event) ──

@app.route('/api/overlays')
def get_overlays():
    """返回 K线图叠加标记: swing 点 + 结构事件。
    参数: symbol (必需), timeframe (默认1m), start, end, limit (默认300)
    """
    conn = get_conn()
    if conn is None:
        return jsonify({'error': 'DB connection failed'}), 503

    symbol = request.args.get('symbol')
    if not symbol:
        return jsonify({'error': 'symbol is required'}), 400

    timeframe = request.args.get('timeframe', '1m')
    limit = request.args.get('limit', 300, type=int)
    start = request.args.get('start')
    end = request.args.get('end')

    # ─── Swing points ───
    swing_conds = ["symbol = %s", "timeframe = %s"]
    swing_params = [symbol, timeframe]
    if start:
        swing_conds.append("bar_time >= %s")
        swing_params.append(start)
    if end:
        swing_conds.append("bar_time <= %s")
        swing_params.append(end)

    swing_sql = f"""
        SELECT id, bar_time, type, price, strength
        FROM {SWING_TABLE}
        WHERE {' AND '.join(swing_conds)}
        ORDER BY bar_time DESC
        LIMIT %s
    """
    swing_params.append(limit)

    # ─── Events ───
    event_conds = ["symbol = %s", "timeframe = %s"]
    event_params = [symbol, timeframe]
    if start:
        event_conds.append("event_time >= %s")
        event_params.append(start)
    if end:
        event_conds.append("event_time <= %s")
        event_params.append(end)

    event_sql = f"""
        SELECT id, event_time, event_type, direction, price,
               reference_price, break_size, break_percent,
               confidence, reference_swing_id
        FROM {EVENT_TABLE}
        WHERE {' AND '.join(event_conds)}
        ORDER BY event_time DESC
        LIMIT %s
    """
    event_params.append(limit)

    try:
        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute(swing_sql, swing_params)
            swing_rows = cur.fetchall()

            cur.execute(event_sql, event_params)
            event_rows = cur.fetchall()
    finally:
        conn.close()

    swings = _label_swings([_to_dict(r, None) for r in reversed(swing_rows)])
    events = [_to_dict(r, None) for r in reversed(event_rows)]

    return app.response_class(
        response=json.dumps({'swings': swings, 'events': events}, default=_json_serial),
        status=200,
        mimetype='application/json'
    )


# ── API: 事件复盘 ──

@app.route('/api/replay')
def get_replay():
    """事件复盘: 返回事件前后 K线 + 关联 swing + 附近事件。
    参数: event_id (必需), bars_before (默认100), bars_after (默认50)
    """
    conn = get_conn()
    if conn is None:
        return jsonify({'error': 'DB connection failed'}), 503

    event_id = request.args.get('event_id', type=int)
    if not event_id:
        return jsonify({'error': 'event_id is required'}), 400

    bars_before = request.args.get('bars_before', 100, type=int)
    bars_after = request.args.get('bars_after', 50, type=int)

    # 查找事件
    event_sql = f"""
        SELECT * FROM {EVENT_TABLE} WHERE id = %s
    """
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute(event_sql, (event_id,))
            event_row = cur.fetchone()

        if not event_row:
            conn.close()
            return jsonify({'error': f'Event not found: {event_id}'}), 404

        event = _to_dict(event_row, None)
        symbol = event_row['symbol']
        timeframe = event_row['timeframe']
        event_time = event_row['event_time']

        # 取事件前后 K线
        tf_minutes = {'1m': 1, '5m': 5, '15m': 15, '1h': 60}.get(timeframe, 1)

        # 对 1m: 直接按 bar_time 取
        # 先取 event 前 bars_before 根
        bars_before_sql = f"""
            SELECT bar_time, open, high, low, close, volume
            FROM {BAR_TABLE}
            WHERE symbol = %s AND synthetic = FALSE AND bar_time <= %s
            ORDER BY bar_time DESC
            LIMIT %s
        """
        bars_after_sql = f"""
            SELECT bar_time, open, high, low, close, volume
            FROM {BAR_TABLE}
            WHERE symbol = %s AND synthetic = FALSE AND bar_time > %s
            ORDER BY bar_time ASC
            LIMIT %s
        """

        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute(bars_before_sql, (symbol, event_time, bars_before))
            before_rows = cur.fetchall()

            cur.execute(bars_after_sql, (symbol, event_time, bars_after))
            after_rows = cur.fetchall()

        bars = [_to_dict(r, None) for r in reversed(before_rows)]
        bars += [_to_dict(r, None) for r in after_rows]

        # 聚合 if needed
        if tf_minutes > 1:
            bars = _aggregate_bars(bars, tf_minutes)

        # 取时间范围
        if bars:
            t_start = bars[0]['bar_time']
            t_end = bars[-1]['bar_time']
        else:
            t_start = t_end = event_time.isoformat()

        # 取 swing 点
        swing_sql = f"""
            SELECT id, bar_time, type, price, strength
            FROM {SWING_TABLE}
            WHERE symbol = %s AND timeframe = %s
              AND bar_time >= %s AND bar_time <= %s
            ORDER BY bar_time
        """
        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute(swing_sql, (symbol, timeframe, t_start, t_end))
            swing_rows = cur.fetchall()

        # 取附近事件
        nearby_sql = f"""
            SELECT id, event_time, event_type, direction, price,
                   reference_price, break_size, break_percent, confidence
            FROM {EVENT_TABLE}
            WHERE symbol = %s AND timeframe = %s
              AND event_time >= %s AND event_time <= %s
            ORDER BY event_time
        """
        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute(nearby_sql, (symbol, timeframe, t_start, t_end))
            nearby_rows = cur.fetchall()

    finally:
        conn.close()

    result = {
        'event': event,
        'bars': bars,
        'swings': _label_swings([_to_dict(r, None) for r in swing_rows]),
        'events': [_to_dict(r, None) for r in nearby_rows],
    }

    return app.response_class(
        response=json.dumps(result, default=_json_serial),
        status=200,
        mimetype='application/json'
    )


# ── API: 事件统计 ──

@app.route('/api/stats/events')
def get_event_stats():
    """事件统计: 按类型/方向计数。
    参数: symbol, timeframe, days (默认1)
    """
    conn = get_conn()
    if conn is None:
        return jsonify({'error': 'DB connection failed'}), 503

    symbol = request.args.get('symbol')
    timeframe = request.args.get('timeframe')
    days = request.args.get('days', 1, type=int)

    conditions = [f"event_time >= NOW() - INTERVAL '{days} days'"]
    params = []

    if symbol:
        conditions.append("symbol = %s")
        params.append(symbol)
    if timeframe:
        conditions.append("timeframe = %s")
        params.append(timeframe)

    where = " AND ".join(conditions)

    sql = f"""
        SELECT
            event_type,
            direction,
            COUNT(*) AS cnt,
            AVG(break_size) AS avg_break_size,
            AVG(break_percent) AS avg_break_percent,
            AVG(confidence) AS avg_confidence
        FROM {EVENT_TABLE}
        WHERE {where}
        GROUP BY event_type, direction
        ORDER BY cnt DESC
    """

    try:
        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
    finally:
        conn.close()

    stats = {}
    total = 0
    for row in rows:
        key = f"{row['event_type']}_{row['direction']}"
        stats[key] = {
            'count': row['cnt'],
            'avg_break_size': float(row['avg_break_size']) if row['avg_break_size'] else None,
            'avg_break_percent': float(row['avg_break_percent']) if row['avg_break_percent'] else None,
            'avg_confidence': float(row['avg_confidence']) if row['avg_confidence'] else None,
        }
        total += row['cnt']

    result = {
        'days': days,
        'symbol': symbol,
        'timeframe': timeframe,
        'total_events': total,
        'breakdown': stats,
    }

    return app.response_class(
        response=json.dumps(result, default=_json_serial),
        status=200,
        mimetype='application/json'
    )


# ── 静态页面路由 ──

@app.route('/dashboard')
def dashboard():
    """Serve the Structure Dashboard HTML page"""
    return app.send_static_file('cm-structure-dashboard.html')


# ══════════════════════════════════════════════════════════════════
# CM K线专用接口 (纯 K线, 无结构叠加)
# ══════════════════════════════════════════════════════════════════

@app.route('/api/cm/bars')
def get_cm_bars():
    """CM K线数据 (纯净版, 只读 cm_minute_bars, 不含任何结构数据)。
    参数: symbol (必需), timeframe (默认1m), limit (默认500)
    返回: [{time, open, high, low, close, volume}, ...] 时间升序
    """
    conn = get_conn()
    if conn is None:
        return jsonify({'error': 'DB connection failed'}), 503

    symbol = request.args.get('symbol')
    if not symbol:
        return jsonify({'error': 'symbol is required'}), 400

    timeframe = request.args.get('timeframe', '1m')
    limit = request.args.get('limit', 500, type=int)

    tf_minutes = {'1m': 1, '5m': 5, '15m': 15, '30m': 30, '1h': 60}.get(timeframe, 1)
    fetch_limit = limit * tf_minutes

    sql = f"""
        SELECT bar_time, open, high, low, close, volume
        FROM {BAR_TABLE}
        WHERE symbol = %s AND synthetic = FALSE
        ORDER BY bar_time DESC
        LIMIT %s
    """

    try:
        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute(sql, (symbol, fetch_limit))
            rows = cur.fetchall()
    finally:
        conn.close()

    bars_1m = [_to_dict(r, None) for r in reversed(rows)]
    if tf_minutes > 1:
        bars_1m = _aggregate_bars(bars_1m, tf_minutes)

    return app.response_class(
        response=json.dumps(bars_1m, default=_json_serial),
        status=200,
        mimetype='application/json'
    )


@app.route('/api/cm/swings')
def get_cm_swings():
    """CM Swing 点 (只读 cm_swing_points, 不含结构事件)。
    参数: symbol (必需), timeframe (默认1m), limit (默认30), start, end
    返回: [{id, bar_time, type, price, strength}, ...] 时间升序
    """
    conn = get_conn()
    if conn is None:
        return jsonify({'error': 'DB connection failed'}), 503

    symbol = request.args.get('symbol')
    if not symbol:
        return jsonify({'error': 'symbol is required'}), 400

    timeframe = request.args.get('timeframe', '1m')
    limit = request.args.get('limit', 30, type=int)
    start = request.args.get('start')
    end = request.args.get('end')

    conditions = ["symbol = %s", "timeframe = %s"]
    params = [symbol, timeframe]

    if start:
        conditions.append("bar_time >= %s")
        params.append(start)
    if end:
        conditions.append("bar_time <= %s")
        params.append(end)

    where = " AND ".join(conditions)
    sql = f"""
        SELECT id, bar_time, type, price, strength
        FROM {SWING_TABLE}
        WHERE {where}
        ORDER BY bar_time DESC
        LIMIT %s
    """
    params.append(limit)

    try:
        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
    finally:
        conn.close()

    swings = [_to_dict(r, None) for r in reversed(rows)]
    return app.response_class(
        response=json.dumps(swings, default=_json_serial),
        status=200,
        mimetype='application/json'
    )


@app.route('/api/cm/chart')
def get_cm_chart():
    """统一 CM Dashboard 数据接口 — 一次返回 bars + swings + events + state。
    参数:
        symbol    (必需) 合约代码, 如 MES.U26.CM
        timeframe (默认 1m) 周期: 1m / 5m / 15m / 30m / 1h
        limit     (默认 500) K线数量上限
    返回:
        { symbol, timeframe, bars:[], swings:[], events:[], state:{} }
    字段统一:
        时间 → time, 价格 → price, 事件类型 → event_type
    """
    conn = get_conn()
    if conn is None:
        return jsonify({'error': 'DB connection failed'}), 503

    symbol = request.args.get('symbol')
    if not symbol:
        return jsonify({'error': 'symbol is required'}), 400

    timeframe = request.args.get('timeframe', '1m')
    limit = request.args.get('limit', 500, type=int)

    tf_minutes = {'1m': 1, '5m': 5, '15m': 15, '30m': 30, '1h': 60}.get(timeframe, 1)
    fetch_limit = limit * tf_minutes

    try:
        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            # ── Bars ──
            cur.execute(f"""
                SELECT bar_time, open, high, low, close, volume
                FROM {BAR_TABLE}
                WHERE symbol = %s AND synthetic = FALSE
                ORDER BY bar_time DESC
                LIMIT %s
            """, (symbol, fetch_limit))
            bar_rows = cur.fetchall()

            # ── Swings ──
            cur.execute(f"""
                SELECT bar_time, type, price, strength
                FROM {SWING_TABLE}
                WHERE symbol = %s AND timeframe = %s
                ORDER BY bar_time DESC
                LIMIT %s
            """, (symbol, timeframe, limit))
            swing_rows = cur.fetchall()

            # ── Events ──
            cur.execute(f"""
                SELECT event_time, event_type, direction, price,
                       reference_price, break_size, break_percent, confidence
                FROM {EVENT_TABLE}
                WHERE symbol = %s AND timeframe = %s
                ORDER BY event_time DESC
                LIMIT %s
            """, (symbol, timeframe, limit))
            event_rows = cur.fetchall()

            # ── State (最新一条) ──
            cur.execute(f"""
                SELECT trend, previous_trend, confidence,
                       last_hh, last_hl, last_lh, last_ll,
                       structure_sequence, determined_at
                FROM {STATE_TABLE}
                WHERE symbol = %s AND timeframe = %s
                ORDER BY determined_at DESC
                LIMIT 1
            """, (symbol, timeframe))
            state_row = cur.fetchone()
    finally:
        conn.close()

    # ── 组装 bars ──
    # 注意: _aggregate_bars 要求字段名为 bar_time，聚合完成后再统一为 time
    bars_1m = []
    for r in reversed(bar_rows):
        bars_1m.append({
            'bar_time': r['bar_time'].isoformat() if isinstance(r['bar_time'], (datetime, date)) else r['bar_time'],
            'open': float(r['open']) if r['open'] is not None else None,
            'high': float(r['high']) if r['high'] is not None else None,
            'low': float(r['low']) if r['low'] is not None else None,
            'close': float(r['close']) if r['close'] is not None else None,
            'volume': int(r['volume']) if r['volume'] is not None else 0,
        })

    # 聚合为目标周期
    if tf_minutes > 1:
        bars_1m = _aggregate_bars(bars_1m, tf_minutes)

    # 统一字段: bar_time → time
    for b in bars_1m:
        if 'bar_time' in b:
            b['time'] = b.pop('bar_time')

    # ── 组装 swings (统一字段: time, type, price) ──
    swings = []
    for r in reversed(swing_rows):
        swings.append({
            'time': r['bar_time'].isoformat() if isinstance(r['bar_time'], (datetime, date)) else r['bar_time'],
            'type': r['type'],
            'price': float(r['price']) if r['price'] is not None else None,
            'strength': int(r['strength']) if r['strength'] is not None else None,
        })

    # ── 组装 events (统一字段: time → bar_time 改为 time) ──
    events = []
    for r in reversed(event_rows):
        events.append({
            'event_type': r['event_type'],
            'direction': r['direction'],
            'price': float(r['price']) if r['price'] is not None else None,
            'bar_time': r['event_time'].isoformat() if isinstance(r['event_time'], (datetime, date)) else r['event_time'],
            'reference_price': float(r['reference_price']) if r['reference_price'] is not None else None,
            'break_size': float(r['break_size']) if r['break_size'] is not None else None,
            'break_percent': float(r['break_percent']) if r['break_percent'] is not None else None,
            'confidence': float(r['confidence']) if r['confidence'] is not None else None,
        })

    # ── 组装 state ──
    state = {}
    if state_row:
        state = {
            'trend': state_row['trend'],
            'previous_trend': state_row['previous_trend'],
            'confidence': float(state_row['confidence']) if state_row['confidence'] is not None else None,
            'last_hh': float(state_row['last_hh']) if state_row['last_hh'] is not None else None,
            'last_hl': float(state_row['last_hl']) if state_row['last_hl'] is not None else None,
            'last_lh': float(state_row['last_lh']) if state_row['last_lh'] is not None else None,
            'last_ll': float(state_row['last_ll']) if state_row['last_ll'] is not None else None,
            'structure_sequence': state_row['structure_sequence'],
            'determined_at': state_row['determined_at'].isoformat() if isinstance(state_row['determined_at'], (datetime, date)) else state_row['determined_at'],
        }

    # ── latest_event (最近一条事件，方便前端直接读取) ──
    latest_event = events[-1] if events else None

    result = {
        'symbol': symbol,
        'timeframe': timeframe,
        'bars': bars_1m,
        'swings': swings,
        'events': events,
        'state': state,
        'latest_event': latest_event,
    }

    return app.response_class(
        response=json.dumps(result, default=_json_serial),
        status=200,
        mimetype='application/json'
    )


@app.route('/api/cm/replay')
def get_cm_replay():
    """CM Event Replay — 返回事件信息 + 事件前后 K 线。
    参数:
        event_id      (必需) 事件 ID
        bars_before   (默认 100) 事件前 K 线数量
        bars_after    (默认 50) 事件后 K 线数量
    返回:
        { event:{}, before:[bars], after:[bars] }
    用途:
        复盘"市场结构如何形成" — 观察 BOS/CHoCH 前后的 K 线走势。
    """
    conn = get_conn()
    if conn is None:
        return jsonify({'error': 'DB connection failed'}), 503

    event_id = request.args.get('event_id', type=int)
    if not event_id:
        return jsonify({'error': 'event_id is required'}), 400

    bars_before = request.args.get('bars_before', 100, type=int)
    bars_after = request.args.get('bars_after', 50, type=int)

    try:
        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            # ── 查找事件 ──
            cur.execute(f"""
                SELECT id, symbol, timeframe, event_time, event_type, direction,
                       price, reference_price, break_size, break_percent, confidence
                FROM {EVENT_TABLE}
                WHERE id = %s
            """, (event_id,))
            event_row = cur.fetchone()

            if not event_row:
                conn.close()
                return jsonify({'error': f'Event not found: {event_id}'}), 404

            symbol = event_row['symbol']
            event_time = event_row['event_time']

            # ── 事件前 K 线 (含事件所在 bar) ──
            cur.execute(f"""
                SELECT bar_time, open, high, low, close, volume
                FROM {BAR_TABLE}
                WHERE symbol = %s AND synthetic = FALSE AND bar_time <= %s
                ORDER BY bar_time DESC
                LIMIT %s
            """, (symbol, event_time, bars_before))
            before_rows = cur.fetchall()

            # ── 事件后 K 线 ──
            cur.execute(f"""
                SELECT bar_time, open, high, low, close, volume
                FROM {BAR_TABLE}
                WHERE symbol = %s AND synthetic = FALSE AND bar_time > %s
                ORDER BY bar_time ASC
                LIMIT %s
            """, (symbol, event_time, bars_after))
            after_rows = cur.fetchall()
    finally:
        conn.close()

    # ── 组装 event (统一字段) ──
    event = {
        'id': event_row['id'],
        'symbol': event_row['symbol'],
        'timeframe': event_row['timeframe'],
        'event_type': event_row['event_type'],
        'direction': event_row['direction'],
        'price': float(event_row['price']) if event_row['price'] is not None else None,
        'reference_price': float(event_row['reference_price']) if event_row['reference_price'] is not None else None,
        'break_size': float(event_row['break_size']) if event_row['break_size'] is not None else None,
        'break_percent': float(event_row['break_percent']) if event_row['break_percent'] is not None else None,
        'confidence': float(event_row['confidence']) if event_row['confidence'] is not None else None,
        'time': event_row['event_time'].isoformat() if isinstance(event_row['event_time'], (datetime, date)) else event_row['event_time'],
    }

    # ── 组装 before bars (时间升序) ──
    def format_bar(r):
        return {
            'time': r['bar_time'].isoformat() if isinstance(r['bar_time'], (datetime, date)) else r['bar_time'],
            'open': float(r['open']) if r['open'] is not None else None,
            'high': float(r['high']) if r['high'] is not None else None,
            'low': float(r['low']) if r['low'] is not None else None,
            'close': float(r['close']) if r['close'] is not None else None,
            'volume': int(r['volume']) if r['volume'] is not None else 0,
        }

    before = [format_bar(r) for r in reversed(before_rows)]
    after = [format_bar(r) for r in after_rows]

    result = {
        'event': event,
        'before': before,
        'after': after,
    }

    return app.response_class(
        response=json.dumps(result, default=_json_serial),
        status=200,
        mimetype='application/json'
    )


@app.route('/cm-kline')
def cm_kline_page():
    """Serve the CM K-line (candlestick-only) HTML page"""
    return app.send_static_file('cm-kline.html')


# ── 入口 ──

if __name__ == '__main__':
    print(f"Structure Matrix API (V1.4) starting on {api_args.host}:{api_args.port}")
    print(f"DB: {DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['dbname']}")
    print()
    print("Endpoints:")
    print(f"  GET http://{api_args.host}:{api_args.port}/health")
    print(f"  GET http://{api_args.host}:{api_args.port}/api/matrix")
    print(f"  GET http://{api_args.host}:{api_args.port}/api/matrix/{{symbol}}")
    print(f"  GET http://{api_args.host}:{api_args.port}/api/events?symbol=&type=&direction=&limit=")
    print(f"  GET http://{api_args.host}:{api_args.port}/api/snapshot/{{symbol}}")
    print(f"  GET http://{api_args.host}:{api_args.port}/api/bars?symbol=&timeframe=&limit=")
    print(f"  GET http://{api_args.host}:{api_args.port}/api/overlays?symbol=&timeframe=")
    print(f"  GET http://{api_args.host}:{api_args.port}/api/replay?event_id=")
    print(f"  GET http://{api_args.host}:{api_args.port}/api/stats/events?symbol=&days=")
    print(f"  GET http://{api_args.host}:{api_args.port}/api/cm/bars?symbol=&timeframe=&limit=")
    print(f"  GET http://{api_args.host}:{api_args.port}/api/cm/chart?symbol=&timeframe=&limit=")
    print(f"  GET http://{api_args.host}:{api_args.port}/api/cm/replay?event_id=&bars_before=&bars_after=")
    print(f"  GET http://{api_args.host}:{api_args.port}/dashboard")
    print(f"  GET http://{api_args.host}:{api_args.port}/cm-kline")
    print()
    app.run(host=api_args.host, port=api_args.port, debug=api_args.debug)
