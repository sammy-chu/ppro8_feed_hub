"""Database-backed session VWAP and three independent market-state horizons."""
from collections import Counter
from datetime import datetime, timedelta
from decimal import Decimal
import logging
import math
import os
import threading
import time
from zoneinfo import ZoneInfo


def calculate(symbol, bars, start, cutoff, tick_size=.01):
    """Closed minute bars only. Missing/synthetic bars never create observations."""
    amount = Decimal(0)
    volume = Decimal(0)
    mean = Decimal(0)
    m2 = Decimal(0)
    points = []
    for bar in sorted(bars, key=lambda b: b[0]):
        t, o, h, l, close, size, synthetic = bar
        if t < start or t + timedelta(minutes=1) > cutoff or synthetic:
            continue
        if any(x is None or not x.is_finite() or x <= 0 for x in (h, l, close, size)):
            continue
        if h < l or not l <= close <= h:
            continue
        price = (h + l + close) / 3
        new_volume = volume + size
        delta = price - mean
        m2 += delta * delta * volume * size / new_volume
        mean += delta * size / new_volume
        amount += price * size
        volume = new_volume
        vwap = amount / volume
        sigma = (m2 / volume).sqrt()
        points.append(dict(t=t, close=close, vwap=vwap, sigma=sigma, volume=size))
    if not points:
        return None
    last = points[-1]
    sigma = last['sigma']
    buffer = max(sigma * Decimal('.1'), Decimal(str(tick_size)))
    end = last['t'] + timedelta(minutes=1)
    age = max(0, (cutoff - end).total_seconds())
    expected = int((end-start).total_seconds() // 60)
    missing = max(0, expected-len(points))

    def window(minutes):
        return [p for p in points if p['t'] >= cutoff-timedelta(minutes=minutes)]

    mid, short = window(30), window(5)
    # Count true minute coverage, rather than reusing a stale quote repeatedly.
    mid_ready = len(mid) >= 24 and (mid[-1]['t']-mid[0]['t']).total_seconds() >= 25*60
    short_ready = len(short) >= 4 and (short[-1]['t']-short[0]['t']).total_seconds() >= 3*60
    above = sum(p['close'] > p['vwap'] + max(p['sigma']*Decimal('.1'), Decimal(str(tick_size))) for p in mid)
    below = sum(p['close'] < p['vwap'] - max(p['sigma']*Decimal('.1'), Decimal(str(tick_size))) for p in mid)
    crossings, side = 0, 0
    for p in mid:
        b = max(p['sigma']*Decimal('.1'), Decimal(str(tick_size)))
        observed = 1 if p['close'] > p['vwap']+b else -1 if p['close'] < p['vwap']-b else 0
        if observed:
            crossings += int(bool(side and side != observed))
            side = observed
    delta30 = last['vwap']-mid[0]['vwap'] if mid_ready else None
    trend30 = mid[-1]['close']-mid[0]['close'] if mid_ready else None
    overall, structure, short_state = '样本不足', '样本不足', '样本不足'
    reasons = []
    opening = [p for p in points if p['t'] < start+timedelta(minutes=30)]
    session_change = None
    if len(opening) >= 24 and points[0]['t'] == start and end >= start+timedelta(minutes=35):
        session_change = last['vwap']-opening[-1]['vwap']
        movement = max(sigma*Decimal('.2'), Decimal(str(tick_size))*2)
        overall = ('重心上移' if session_change > movement else
                   '重心下移' if session_change < -movement else '重心基本稳定')
        reasons.append(f'相对开盘后首30分钟累计VWAP变化 {session_change:+.5f}')
    else:
        reasons.append('整体背景需首30分钟至少24根真实K线且覆盖会话起点')
    if mid_ready:
        u, d = above/len(mid), below/len(mid)
        price_move = max(sigma*Decimal('.2'), Decimal(str(tick_size))*2)
        if u >= .8 and trend30 > price_move:
            structure = '向上延续'
        elif d >= .8 and trend30 < -price_move:
            structure = '向下延续'
        elif crossings >= 3 and u >= .15 and d >= .15:
            structure = '双向平衡'
        elif last['close'] > last['vwap']+buffer:
            structure = '高位整理'
        elif last['close'] < last['vwap']-buffer:
            structure = '低位整理'
        else:
            structure = '围绕VWAP整理'
        reasons.append(f'30分钟累计VWAP变化 {delta30:+.5f}，价格变化 {trend30:+.5f}')
    else:
        reasons.append(f'30分钟真实K线 {len(mid)}/至少24根')
    delta5 = None
    if short_ready:
        delta5 = short[-1]['close']-short[0]['close']
        threshold = max(sigma*Decimal('.05'), Decimal(str(tick_size)))
        old = [p for p in points if cutoff-timedelta(minutes=10) <= p['t'] < cutoff-timedelta(minutes=5)]
        previous_delta = old[-1]['close']-old[0]['close'] if len(old) >= 4 else None
        if delta5 > threshold:
            short_state = '上涨加速' if previous_delta is not None and previous_delta > threshold and delta5 > previous_delta*Decimal('1.5') else '短期反弹' if last['close'] < last['vwap'] else '短期上涨'
        elif delta5 < -threshold:
            short_state = '下跌加速' if previous_delta is not None and previous_delta < -threshold and delta5 < previous_delta*Decimal('1.5') else '短期回落'
        else:
            short_state = '短期横盘'
        reasons.append(f'5分钟价格变化 {delta5:+.5f}')
    else:
        reasons.append(f'5分钟真实K线 {len(short)}/至少4根')
    history_start_ok = points[0]['t'] == start
    if not history_start_ok or missing:
        reasons.append(f'会话分钟覆盖缺口 {missing}，不补造K线')
    fresh = age <= 180
    if not fresh:
        overall = structure = short_state = '数据过期'
        reasons.append(f'最后K线已过期 {age:.0f}秒')
    row = dict(symbol=symbol, last_price=str(last['close']), price_ts=end.timestamp(),
               volume=str(volume), vwap=str(last['vwap']), sigma=str(sigma),
               price_z=str((last['close']-last['vwap'])/sigma) if sigma else None,
               deviation_pct=str((last['close']/last['vwap']-1)*100),
               overall_state=overall, structure_state=structure, short_state=short_state,
               regime_reason='；'.join(reasons),
               data_time=end.isoformat(sep=' ', timespec='minutes'),
               session_date=start.date().isoformat(), bars_count=len(points),
               missing_minutes=missing, coverage='minute_bar_coverage_unverified',
               data_age_secs=age, fresh=fresh, above_pct=above/len(mid)*100 if mid else None,
               below_pct=below/len(mid)*100 if mid else None, crossings_window=crossings,
               vwap_change_30m=str(delta30) if delta30 is not None else None,
               vwap_change_session=str(session_change) if session_change is not None else None,
               price_change_5m=str(delta5) if delta5 is not None else None,
               samples_30m=len(mid), samples_5m=len(short),
               source='minute_bars_hlc3')
    for n in (1, 2, 3):
        row[f'upper_{n}sigma'] = str(last['vwap']+n*sigma)
        row[f'lower_{n}sigma'] = str(last['vwap']-n*sigma)
    return row


def connect_database():
    import psycopg2
    conn = psycopg2.connect(host=os.getenv('DB_HOST', 'localhost'),
                            port=os.getenv('DB_PORT', '5432'),
                            dbname=os.getenv('DB_NAME', 'ppro8_market_data'),
                            user=os.getenv('DB_USER', 'postgres'),
                            password=os.getenv('DB_PASSWORD', 'postgres'), connect_timeout=5)
    conn.set_session(readonly=True, autocommit=True)
    with conn.cursor() as cursor:
        cursor.execute("SET statement_timeout='30000'")
    return conn


class KlineService:
    def __init__(self, symbols, zone, start_hour=9, end_hour=17, tick_size=.01):
        self.symbols = symbols
        self.zone = zone
        self.start_hour, self.end_hour, self.tick_size = start_hour, end_hour, tick_size
        self.lock = threading.Lock()
        self.bars = {}
        self.day = None
        self.last_full = 0
        self.last_cutoff = None
        self.conn = None
        self.payload = dict(rows=[], total_symbols=len(symbols), complete_symbols=0,
                            hidden_reasons={'历史加载中': len(symbols)}, updated_at=None,
                            mode='kline', error=None)

    def refresh(self, now=None):
        now = now or datetime.now(self.zone)
        day = now.date() if now.hour >= self.start_hour else now.date()-timedelta(days=1)
        start = datetime.combine(day, datetime.min.time()).replace(hour=self.start_hour, tzinfo=self.zone)
        end = start.replace(hour=self.end_hour)
        cutoff = min(now.replace(second=0, microsecond=0), end)
        full = self.day != day or time.time()-self.last_full >= 300
        since = start if full or self.last_cutoff is None else max(start, self.last_cutoff-timedelta(minutes=10))
        if self.conn is None or self.conn.closed:
            self.conn = connect_database()
        incoming = {}
        with self.conn.cursor() as cursor:
            cursor.execute('''SELECT symbol,bar_time,open,high,low,close,volume,synthetic
                FROM market_data.minute_bars
                WHERE trade_date=%s AND bar_time >= %s AND bar_time < %s
                  AND symbol=ANY(%s) AND volume>0 AND NOT synthetic
                ORDER BY symbol,bar_time''',
                (day, since.replace(tzinfo=None), cutoff.replace(tzinfo=None), self.symbols))
            while True:
                batch = cursor.fetchmany(10000)
                if not batch:
                    break
                for symbol, t, *values in batch:
                    incoming.setdefault(symbol, {})[t] = (t.replace(tzinfo=self.zone), *values)
        if full:
            self.bars = incoming
        else:
            # Replace the overlap, including deletions or bars no longer valid.
            for symbol, saved in self.bars.items():
                for t in [t for t in saved if t >= since.replace(tzinfo=None)]:
                    del saved[t]
            for symbol, values in incoming.items():
                self.bars.setdefault(symbol, {}).update(values)
        rows = []
        for symbol, saved in self.bars.items():
            row = calculate(symbol, saved.values(), start, cutoff, self.tick_size)
            if row:
                # Wall-clock freshness remains meaningful after the session ends.
                row['data_age_secs'] = max(0, (now-datetime.fromisoformat(row['data_time'])).total_seconds())
                if row['data_age_secs'] > 180:
                    row.update(fresh=False, overall_state='数据过期', structure_state='数据过期', short_state='数据过期')
                rows.append(row)
        payload = dict(rows=rows, total_symbols=len(self.symbols), complete_symbols=len(rows),
                       hidden_symbols=len(self.symbols)-len(rows),
                       hidden_reasons={'没有有效分钟K线': len(self.symbols)-len(rows)},
                       updated_at=now.timestamp(), mode='kline', error=None,
                       source='market_data.minute_bars', window='会话 / 30分钟 / 5分钟')
        with self.lock:
            self.payload = payload
        self.day, self.last_cutoff = day, cutoff
        if full:
            self.last_full = time.time()

    def snapshot(self):
        with self.lock:
            result = dict(self.payload)
        now = time.time()
        cached_rows = result.get('rows', [])
        result['rows'] = []
        hidden = Counter(result.get('hidden_reasons', {}))
        for cached in cached_rows:
            row = dict(cached)
            if now-float(row['price_ts']) > 180:
                row.update(fresh=False, overall_state='数据过期',
                           structure_state='数据过期', short_state='数据过期')
            states = [row.get(k) for k in ('overall_state', 'structure_state', 'short_state')]
            if not row.get('fresh', False) or '数据过期' in states:
                hidden['数据过期'] += 1
            elif any(s in (None, '', '样本不足') for s in states):
                hidden['样本不足'] += 1
            else:
                result['rows'].append(row)
        result['hidden_reasons'] = dict(hidden)
        result['complete_symbols'] = len(result['rows'])
        result['hidden_symbols'] = result['total_symbols']-len(result['rows'])
        return result

    def worker(self, stop):
        while not stop.is_set():
            try:
                self.refresh()
            except Exception:
                logging.exception('分钟K线加载失败，将重试')
                if self.conn:
                    self.conn.close()
                self.conn = None
                with self.lock:
                    self.payload = dict(self.payload, error='数据库读取失败；当前显示上次成功结果')
            stop.wait(10)
        if self.conn:
            self.conn.close()


def run(args, symbols):
    import signal
    from tos_vwap_dashboard import start_server
    stop = threading.Event()
    service = KlineService(symbols, ZoneInfo(args.timezone), args.session_start_hour,
                           args.session_end_hour, args.tick_size)
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    server = start_server(None, symbols, '', '', args.web_host, args.web_port,
                          snapshot_provider=service.snapshot)
    logging.info('分钟K线三层状态页面 http://%s:%s', args.web_host, server.server_port)
    worker = threading.Thread(target=service.worker, args=(stop,), daemon=True)
    worker.start()
    try:
        while not stop.wait(1):
            pass
    finally:
        stop.set()
        server.shutdown()
        server.server_close()
        worker.join(timeout=35)
