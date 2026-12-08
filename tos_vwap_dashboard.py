"""Local, read-only VWAP dashboard served by the TOS worker."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import math
from collections import Counter
from pathlib import Path
import threading
import time
from zoneinfo import ZoneInfo
from tos_vwap import session_date
from tos_vwap_regime import FIELDS, describe
from datetime import datetime


def complete_row(row, state, now):
    required = ('last_price', 'volume', 'vwap', 'vwap_slope', 'sigma',
                'upper_1sigma', 'upper_2sigma', 'upper_3sigma',
                'lower_1sigma', 'lower_2sigma', 'lower_3sigma')
    try:
        values = {key: float(row[key]) for key in required}
        return (all(math.isfinite(value) for value in values.values())
                and values['volume'] > 0 and values['last_price'] > 0
                and values['vwap'] > 0 and values['sigma'] >= 0
                and row['bands_status'] == 'ready'
                and row['session_date'] == session_date(
                    now, ZoneInfo(state.get('timezone', 'Asia/Shanghai')),
                    int(state.get('session_start_hour', '9'))))
    except (KeyError, ValueError, TypeError):
        return False


def snapshot(client, symbols, result_prefix, source_prefix, regime_config=None):
    pipe = client.pipeline(transaction=False)
    for symbol in symbols:
        pipe.hgetall(f'{result_prefix}:{symbol}')
        pipe.hgetall(f'{source_prefix}:l1:{symbol}')
    values = pipe.execute()
    rows = []
    hidden_reasons = Counter()
    now = time.time()
    config = regime_config or dict(regime_window_secs=900, regime_stale_secs=120)
    for i, symbol in enumerate(symbols):
        state, quote = values[2*i:2*i+2]
        row = {key: state.get(key) for key in (
            'volume', 'vwap', 'vwap_slope', 'sigma', 'session_date', 'last_ts',
            'bands_status', 'coverage', 'first_ts', 'session_start_hour', 'session_end_hour',
            'upper_1sigma', 'upper_2sigma', 'upper_3sigma',
            'lower_1sigma', 'lower_2sigma', 'lower_3sigma')}
        row.update({key: state.get(key) for key in FIELDS if key not in ('candidate_since',)})
        row['symbol'] = symbol
        # L1's current last price can continue updating outside the VWAP window.
        row['last_price'] = quote.get('last') or state.get('last_price')
        row['price_ts'] = quote.get('ts') if quote.get('last') else state.get('last_ts')
        if complete_row(row, state, now):
            local = datetime.fromtimestamp(now, ZoneInfo(state.get('timezone', 'Asia/Shanghai')))
            in_window = int(state.get('session_start_hour', 9)) <= local.hour < int(state.get('session_end_hour', 17))
            age = now - float(row.get('regime_ts') or 0)
            stale = float(state.get('regime_stale_secs', config.get('regime_stale_secs', 120)))
            window = float(state.get('regime_window_secs', config.get('regime_window_secs', 900)))
            if not in_window or not 0 <= age <= stale:
                row.update(market_state='insufficient', state_duration_secs=None,
                           regime_reason='窗口外' if not in_window else f'成交采样超过{stale:g}秒未更新')
            row['market_state'] = row.get('market_state') or 'insufficient'
            if row['market_state'] in ('balance', 'bullish', 'bearish', 'transition'):
                row['market_label'], row['regime_reason'] = describe(row)
                rows.append(row)
            else:
                reason = ('窗口外' if not in_window else '采样过期' if not 0 <= age <= stale
                          else '观察跨度不足' if float(row.get('regime_span_secs') or 0) < window * .8
                          else '采样不足或不连续')
                hidden_reasons[reason] += 1
        else:
            hidden_reasons['基础指标未齐全'] += 1
    return dict(rows=rows, updated_at=now, total_symbols=len(symbols),
                complete_symbols=len(rows), hidden_symbols=len(symbols)-len(rows),
                hidden_reasons=dict(hidden_reasons), regime_config=config)


def start_server(client, symbols, result_prefix, source_prefix, host, port, regime_config=None,
                 snapshot_provider=None):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_GET(self):
            path = self.path.split('?', 1)[0]
            if path in ('/', '/vwap', '/vwap.html'):
                body = (Path(__file__).parent / 'public' / 'vwap.html').read_bytes()
                status, content_type = 200, 'text/html; charset=utf-8'
            elif path == '/api/vwap':
                try:
                    payload = (snapshot_provider() if snapshot_provider else
                               snapshot(client, symbols, result_prefix, source_prefix, regime_config))
                    body = json.dumps(payload,
                                      ensure_ascii=False).encode('utf-8')
                    status = 200
                except Exception:
                    body = json.dumps(dict(error='行情服务暂时不可用，请检查 Redis 连接'),
                                      ensure_ascii=False).encode('utf-8')
                    status = 503
                content_type = 'application/json; charset=utf-8'
            else:
                self.send_error(404)
                return
            self.send_response(status)
            self.send_header('Content-Type', content_type)
            self.send_header('Content-Length', str(len(body)))
            self.send_header('Cache-Control', 'no-store')
            self.end_headers()
            self.wfile.write(body)

    server = ThreadingHTTPServer((host, port), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server
