#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Stock K-Line API — 白名单股票实时分钟K线 HTTP/SSE 接口
=====================================================

配套 minute_bars_recorder.py。数据来源:
    - 历史K线: PostgreSQL market_data.minute_bars (recorder 落库)
    - 实时推送: Redis Stream ppro8:bars     (recorder 每关一根bar就 XADD)

前端用 TradingView 的开源库 Lightweight Charts 绘制蜡烛图,
历史数据一次性拉取,实时数据通过 SSE (Server-Sent Events) 增量推送。

端点:
    GET /                      K线页面 (stock-kline.html)
    GET /kline                 同上
    GET /api/stock/symbols     白名单/当日有数据的股票列表
    GET /api/stock/bars        历史K线 (symbol, timeframe, limit)
    GET /api/stock/stream      实时K线 SSE 流 (symbols=AAPL,TSLA)
    GET /health                健康检查

用法:
    python stock_kline_api.py
    python stock_kline_api.py --port 8089
    python stock_kline_api.py --host 0.0.0.0 --port 8089

依赖:
    pip install psycopg2-binary flask redis
"""

import os
import sys
import json
import time
import argparse
from datetime import datetime, date
from decimal import Decimal
from collections import defaultdict

try:
    import psycopg2
    import psycopg2.extras
except ImportError:
    print("错误: pip install psycopg2-binary")
    sys.exit(1)

try:
    from flask import Flask, jsonify, request, Response, stream_with_context
except ImportError:
    print("错误: pip install flask")
    sys.exit(1)

try:
    import redis
except ImportError:
    print("错误: pip install redis")
    sys.exit(1)


# ══════════════════════════════════════════════════════════════════
# 参数
# ══════════════════════════════════════════════════════════════════

parser = argparse.ArgumentParser(description='Stock K-Line API (实时分钟K线)')
parser.add_argument('--host', type=str, default='0.0.0.0', help='监听地址')
parser.add_argument('--port', type=int, default=8089, help='监听端口')
parser.add_argument('--debug', action='store_true', help='Flask debug 模式')
parser.add_argument('--file', type=str, default=None, help='白名单文件路径(默认 BL.txt)')
# DB (与 structure_matrix_api / minute_bars_recorder 共用环境变量)
parser.add_argument('--db-host', type=str, default=os.getenv('DB_HOST', '192.168.31.177'))
parser.add_argument('--db-port', type=int, default=int(os.getenv('DB_PORT', '5432')))
parser.add_argument('--db-name', type=str, default=os.getenv('DB_NAME', 'ppro8_market_data'))
parser.add_argument('--db-user', type=str, default=os.getenv('DB_USER', 'postgres'))
parser.add_argument('--db-pass', type=str, default=os.getenv('DB_PASSWORD', 'postgres'))
# Redis (与 minute_bars_recorder 一致)
parser.add_argument('--redis-host', type=str, default=os.getenv('REDIS_HOST', '127.0.0.1'))
parser.add_argument('--redis-port', type=int, default=int(os.getenv('REDIS_PORT', '6379')))
parser.add_argument('--redis-db', type=int, default=0)
parser.add_argument('--redis-password', type=str, default=os.getenv('REDIS_PASSWORD', None))
parser.add_argument('--key-prefix', type=str, default='ppro8',
                    help='Redis key 前缀(需与 minute_bars_recorder 一致)')
api_args = parser.parse_args()

DB_CONFIG = {
    'host': api_args.db_host,
    'port': api_args.db_port,
    'dbname': api_args.db_name,
    'user': api_args.db_user,
    'password': api_args.db_pass,
    'connect_timeout': 10,
}

PFX = api_args.key_prefix
BARS_STREAM = f"{PFX}:bars"
BAR_TABLE = 'market_data.minute_bars'

TF_MINUTES = {'1m': 1, '5m': 5, '15m': 15, '30m': 30, '1h': 60}

app = Flask(__name__, static_folder='public', static_url_path='/public')


# ══════════════════════════════════════════════════════════════════
# 连接
# ══════════════════════════════════════════════════════════════════

def get_conn():
    try:
        conn = psycopg2.connect(**DB_CONFIG)
        conn.autocommit = True
        return conn
    except Exception as e:
        app.logger.warning("DB 连接失败: %s", e)
        return None


def get_redis():
    return redis.Redis(
        host=api_args.redis_host, port=api_args.redis_port, db=api_args.redis_db,
        password=api_args.redis_password, decode_responses=True,
        socket_keepalive=True,
    )


# ══════════════════════════════════════════════════════════════════
# 辅助
# ══════════════════════════════════════════════════════════════════

def _json_serial(obj):
    if isinstance(obj, (datetime, date)):
        return obj.isoformat()
    if isinstance(obj, Decimal):
        return float(obj)
    raise TypeError(f"Type {type(obj)} not serializable")


def _to_dict(row):
    if row is None:
        return None
    d = dict(row)
    for k, v in d.items():
        if isinstance(v, (datetime, date)):
            d[k] = v.isoformat()
        elif isinstance(v, Decimal):
            d[k] = float(v)
    return d


def _json_response(payload, status=200):
    return app.response_class(
        response=json.dumps(payload, default=_json_serial),
        status=status,
        mimetype='application/json',
    )


def load_whitelist():
    """读取 BL.txt 白名单(与 minute_bars_recorder.load_symbols 逻辑一致)。"""
    candidates = []
    if api_args.file:
        candidates.append(api_args.file)
    script_dir = os.path.dirname(os.path.abspath(__file__))
    for name in ('BL.txt', 'bl.txt'):
        candidates.append(os.path.join(script_dir, name))
    for path in candidates:
        if not os.path.exists(path):
            continue
        for enc in ('utf-8-sig', 'utf-8', 'gbk'):
            try:
                with open(path, 'r', encoding=enc) as f:
                    syms = []
                    for line in f:
                        s = line.strip().split(',')[0].strip().upper()
                        if s and not s.startswith('#'):
                            syms.append(s)
                return syms
            except UnicodeDecodeError:
                continue
    return []


def _aggregate_bars(bars, tf_minutes):
    """将 1m bars 聚合为 tf_minutes 分钟周期(按各自日期内的时间对齐)。"""
    if tf_minutes <= 1 or not bars:
        return bars

    grouped = defaultdict(list)
    for bar in bars:
        bt_str = bar['bar_time']
        if isinstance(bt_str, str):
            try:
                bt = datetime.fromisoformat(bt_str.replace('Z', '+00:00'))
            except Exception:
                bt = datetime.fromisoformat(bt_str)
        else:
            bt = bt_str
        # 去掉 tzinfo, 只用于对齐
        if bt.tzinfo is not None:
            bt = bt.replace(tzinfo=None)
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
            'volume': sum((b['volume'] or 0) for b in group),
            'vwap': group[-1].get('vwap'),
        })
    return result


# ══════════════════════════════════════════════════════════════════
# 健康检查
# ══════════════════════════════════════════════════════════════════

@app.route('/health')
def health():
    conn = get_conn()
    db_ok = conn is not None
    if conn:
        conn.close()
    redis_ok = False
    try:
        redis_ok = bool(get_redis().ping())
    except Exception:
        redis_ok = False
    status = 'ok' if (db_ok and redis_ok) else 'degraded'
    return _json_response({
        'status': status,
        'db': db_ok,
        'redis': redis_ok,
        'time': datetime.now().isoformat(),
    })


# ══════════════════════════════════════════════════════════════════
# 股票列表
# ══════════════════════════════════════════════════════════════════

@app.route('/api/stock/symbols')
def get_symbols():
    """返回股票列表。优先取当日有数据的 symbol,退化为 BL.txt 白名单。"""
    conn = get_conn()
    symbols = []
    if conn is not None:
        try:
            with conn.cursor() as cur:
                cur.execute(
                    f"SELECT DISTINCT symbol FROM {BAR_TABLE} "
                    f"WHERE trade_date = CURRENT_DATE ORDER BY symbol"
                )
                symbols = [r[0] for r in cur.fetchall()]
        except Exception as e:
            app.logger.warning("查询 symbols 失败: %s", e)
        finally:
            conn.close()

    source = 'db'
    if not symbols:
        symbols = load_whitelist()
        source = 'whitelist'

    return _json_response({'symbols': symbols, 'source': source, 'count': len(symbols)})


# ══════════════════════════════════════════════════════════════════
# 历史K线
# ══════════════════════════════════════════════════════════════════

@app.route('/api/stock/bars')
def get_bars():
    """历史K线。参数: symbol(必需), timeframe(默认1m), limit(默认500),
    include_synthetic(默认0), start, end。始终从 minute_bars 读取 1m 再聚合。"""
    symbol = request.args.get('symbol')
    if not symbol:
        return _json_response({'error': 'symbol is required'}, 400)
    symbol = symbol.strip().upper()

    timeframe = request.args.get('timeframe', '1m')
    tf_minutes = TF_MINUTES.get(timeframe, 1)
    limit = request.args.get('limit', 500, type=int)
    include_synth = request.args.get('include_synthetic', '0') in ('1', 'true', 'yes')
    start = request.args.get('start')
    end = request.args.get('end')

    fetch_limit = max(1, limit) * tf_minutes

    conditions = ["symbol = %s"]
    params = [symbol]
    if not include_synth:
        conditions.append("synthetic = FALSE")
    if start:
        conditions.append("bar_time >= %s")
        params.append(start)
    if end:
        conditions.append("bar_time <= %s")
        params.append(end)
    where = " AND ".join(conditions)

    sql = f"""
        SELECT bar_time, open, high, low, close, volume, trade_count, vwap, synthetic
        FROM {BAR_TABLE}
        WHERE {where}
        ORDER BY bar_time DESC
        LIMIT %s
    """
    params.append(fetch_limit)

    conn = get_conn()
    if conn is None:
        return _json_response({'error': 'DB connection failed'}, 503)
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
    except Exception as e:
        return _json_response({'error': f'query failed: {e}'}, 500)
    finally:
        conn.close()

    bars = [_to_dict(r) for r in reversed(rows)]
    if tf_minutes > 1:
        bars = _aggregate_bars(bars, tf_minutes)

    return _json_response(bars)


# ══════════════════════════════════════════════════════════════════
# 实时K线 SSE
# ══════════════════════════════════════════════════════════════════

def _format_stream_bar(fields):
    def _f(key, default=None):
        v = fields.get(key)
        if v is None or v == '':
            return default
        try:
            return float(v)
        except (ValueError, TypeError):
            return default

    return {
        'symbol': fields.get('symbol'),
        'bar_time': fields.get('bar_time'),
        'open': _f('open', 0.0),
        'high': _f('high', 0.0),
        'low': _f('low', 0.0),
        'close': _f('close', 0.0),
        'volume': int(_f('volume', 0) or 0),
        'trade_count': int(_f('trade_count', 0) or 0),
        'vwap': _f('vwap'),
        'synthetic': str(fields.get('synthetic', '')).lower() == 'true',
    }


@app.route('/api/stock/stream')
def stream():
    """SSE 实时K线流。参数: symbols=AAPL,TSLA (可选, 为空则推全部)。
    从 Redis Stream ppro8:bars 的末尾($)开始 tail, 每关一根新bar就推送一次。"""
    symbols_arg = request.args.get('symbols', '')
    symbol_set = {s.strip().upper() for s in symbols_arg.split(',') if s.strip()}
    include_synth = request.args.get('include_synthetic', '0') in ('1', 'true', 'yes')

    @stream_with_context
    def gen():
        r = get_redis()
        last_id = '$'
        # 打开连接提示 + 建议前端重连间隔
        yield "retry: 3000\n"
        yield ": connected\n\n"
        while True:
            try:
                resp = r.xread({BARS_STREAM: last_id}, block=15000, count=500)
            except GeneratorExit:
                break
            except Exception as e:
                yield f"event: error\ndata: {json.dumps({'error': str(e)})}\n\n"
                time.sleep(2)
                try:
                    r = get_redis()
                except Exception:
                    pass
                continue

            if not resp:
                # 心跳, 保持连接不被中间层断开
                yield ": keepalive\n\n"
                continue

            for _stream_key, entries in resp:
                for entry_id, fields in entries:
                    last_id = entry_id
                    bar = _format_stream_bar(fields)
                    if symbol_set and (bar['symbol'] or '').upper() not in symbol_set:
                        continue
                    if bar['synthetic'] and not include_synth:
                        continue
                    yield f"data: {json.dumps(bar, default=_json_serial)}\n\n"

    headers = {
        'Cache-Control': 'no-cache',
        'X-Accel-Buffering': 'no',
        'Connection': 'keep-alive',
        'Access-Control-Allow-Origin': '*',
    }
    return Response(gen(), mimetype='text/event-stream', headers=headers)


# ══════════════════════════════════════════════════════════════════
# 页面
# ══════════════════════════════════════════════════════════════════

@app.route('/')
@app.route('/kline')
def kline_page():
    return app.send_static_file('stock-kline.html')


# ══════════════════════════════════════════════════════════════════
# 入口
# ══════════════════════════════════════════════════════════════════

if __name__ == '__main__':
    print(f"Stock K-Line API starting on {api_args.host}:{api_args.port}")
    print(f"DB:    {DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['dbname']}")
    print(f"Redis: {api_args.redis_host}:{api_args.redis_port}/{api_args.redis_db}  stream={BARS_STREAM}")
    print()
    print("Endpoints:")
    print(f"  GET http://{api_args.host}:{api_args.port}/                     (K线页面)")
    print(f"  GET http://{api_args.host}:{api_args.port}/api/stock/symbols")
    print(f"  GET http://{api_args.host}:{api_args.port}/api/stock/bars?symbol=AAPL&timeframe=1m&limit=500")
    print(f"  GET http://{api_args.host}:{api_args.port}/api/stock/stream?symbols=AAPL")
    print(f"  GET http://{api_args.host}:{api_args.port}/health")
    print()
    # threaded=True 让 SSE 长连接不阻塞其它请求
    app.run(host=api_args.host, port=api_args.port, debug=api_args.debug, threaded=True)
