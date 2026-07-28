#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
l2_book_replay_api.py — 历史订单簿回放 Web 服务
纯读 market_data.l2_order_book_tr，返回区间全部帧 JSON + 静态回放页面。
端点:
    GET /  /replay                    回放页面
    GET /api/replay/symbols[?date=]   股票列表
    GET /api/replay/frames?symbol&start&end&levels
    GET /health
用法: python l2_book_replay_api.py --port 8090
依赖: pip install flask psycopg2-binary
⚠️ 绑 0.0.0.0 无鉴权，仅限可信内网。
"""
import os, sys, json, argparse
from datetime import datetime, date
from decimal import Decimal
from typing import List, Dict

try:
    import psycopg2, psycopg2.extras
except ImportError:
    print("错误: pip install psycopg2-binary"); sys.exit(1)
try:
    from flask import Flask, request
except ImportError:
    print("错误: pip install flask"); sys.exit(1)

parser = argparse.ArgumentParser(description='历史订单簿回放 Web 服务')
parser.add_argument('--host', type=str, default='0.0.0.0')
parser.add_argument('--port', type=int, default=8090)
parser.add_argument('--debug', action='store_true')
parser.add_argument('--table', type=str, default='market_data.l2_order_book_tr')
parser.add_argument('--file', type=str, default='TR.txt', help='股票白名单(下拉用)')
parser.add_argument('--max-frames', type=int, default=20000, help='单次请求最大帧数保护')
parser.add_argument('--db-host', type=str, default=os.getenv('DB_HOST', 'localhost'))
parser.add_argument('--db-port', type=int, default=int(os.getenv('DB_PORT', '5432')))
parser.add_argument('--db-name', type=str, default=os.getenv('DB_NAME', 'ppro8_market_data'))
parser.add_argument('--db-user', type=str, default=os.getenv('DB_USER', 'postgres'))
parser.add_argument('--db-pass', type=str, default=os.getenv('DB_PASSWORD', 'postgres'))
api_args = parser.parse_args()

DB_CONFIG = {'host': api_args.db_host, 'port': api_args.db_port, 'dbname': api_args.db_name,
             'user': api_args.db_user, 'password': api_args.db_pass, 'connect_timeout': 10}
TABLE = api_args.table
app = Flask(__name__, static_folder='public', static_url_path='/public')

def get_conn():
    try:
        conn = psycopg2.connect(**DB_CONFIG); conn.autocommit = True; return conn
    except Exception as e:
        app.logger.warning("DB 连接失败: %s", e); return None

def _json_serial(obj):
    if isinstance(obj, (datetime, date)): return obj.isoformat()
    if isinstance(obj, Decimal): return float(obj)
    raise TypeError(f"Type {type(obj)} not serializable")

def _json(payload, status=200):
    return app.response_class(json.dumps(payload, default=_json_serial),
                              status=status, mimetype='application/json')

@app.route('/health')
def health():
    conn = get_conn(); ok = conn is not None
    if conn: conn.close()
    return _json({'status': 'ok' if ok else 'degraded', 'db': ok,
                  'table': TABLE, 'time': datetime.now().isoformat()})

def load_whitelist():
    script_dir = os.path.dirname(os.path.abspath(__file__))
    for path in ([api_args.file] if os.path.isabs(api_args.file)
                 else [os.path.join(script_dir, api_args.file)]):
        if not os.path.exists(path):
            continue
        for enc in ('utf-8-sig', 'utf-8', 'gbk'):
            try:
                with open(path, 'r', encoding=enc) as f:
                    return [ln.strip().split(',')[0].strip().upper()
                            for ln in f if ln.strip() and not ln.startswith('#')]
            except UnicodeDecodeError:
                continue
    return []

@app.route('/api/replay/symbols')
def symbols():
    syms = load_whitelist()
    return _json({'symbols': syms, 'count': len(syms), 'source': 'whitelist'})

def load_frames(conn, symbol, start, end, levels) -> List[Dict]:
    sql = (f"SELECT snapshot_at, side, level, price, volume, mmid_count, l1_bid, l1_ask "
           f"FROM {TABLE} WHERE symbol=%s AND snapshot_at BETWEEN %s AND %s "
           f"AND level <= %s ORDER BY snapshot_at, side, level")
    frames: List[Dict] = []; cur_ts = None; frame = None
    with conn.cursor() as cur:
        cur.execute(sql, (symbol, start, end, levels))
        for ts, side, lv, price, vol, mmids, l1b, l1a in cur:
            if ts != cur_ts:
                frame = {'ts': ts.isoformat(),
                         'l1_bid': float(l1b) if l1b is not None else None,
                         'l1_ask': float(l1a) if l1a is not None else None,
                         'bids': [], 'asks': []}
                frames.append(frame); cur_ts = ts
            row = {'level': int(lv), 'price': float(price),
                   'vol': int(vol), 'mmid_count': int(mmids)}
            (frame['bids'] if side == 'bid' else frame['asks']).append(row)
    for f in frames:
        f['bids'].sort(key=lambda r: r['level'])
        f['asks'].sort(key=lambda r: r['level'])
    return frames

@app.route('/api/replay/frames')
def frames():
    symbol = (request.args.get('symbol') or '').strip().upper()
    start = request.args.get('start'); end = request.args.get('end')
    levels = request.args.get('levels', 10, type=int)
    if not symbol or not start or not end:
        return _json({'error': 'symbol, start, end are required'}, 400)
    conn = get_conn()
    if conn is None: return _json({'error': 'DB connection failed'}, 503)
    try:
        with conn.cursor() as cur:
            cur.execute(f"SELECT count(DISTINCT snapshot_at) FROM {TABLE} "
                        f"WHERE symbol=%s AND snapshot_at BETWEEN %s AND %s",
                        (symbol, start, end))
            n = cur.fetchone()[0]
        if n == 0:
            return _json({'symbol': symbol, 'count': 0, 'frames': []})
        if n > api_args.max_frames:
            return _json({'error': f'帧数 {n} 超过上限 {api_args.max_frames}，请缩小时间范围'}, 413)
        data = load_frames(conn, symbol, start, end, levels)
    except Exception as e:
        return _json({'error': f'query failed: {e}'}, 500)
    finally:
        conn.close()
    return _json({'symbol': symbol, 'count': len(data), 'frames': data})

@app.route('/')
@app.route('/replay')
def replay_page():
    return app.send_static_file('l2-book-replay.html')

if __name__ == '__main__':
    print(f"L2 Book Replay API on {api_args.host}:{api_args.port}  "
          f"DB={DB_CONFIG['host']}/{DB_CONFIG['dbname']}  table={TABLE}")
    app.run(host=api_args.host, port=api_args.port, debug=api_args.debug, threaded=True)
