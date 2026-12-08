"""Incremental TOS VWAP consumer. See docs/tos_vwap.md."""

import argparse
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation
import logging
import json
import os
from pathlib import Path
import signal
import threading
import time
from zoneinfo import ZoneInfo
from tos_vwap_regime import reset as reset_regime, update as update_regime


def next_stream_id(cursor):
    """Inclusive successor for Redis versions without exclusive XRANGE bounds."""
    milliseconds, sequence = map(int, cursor.split('-'))
    maximum = (1 << 64) - 1
    if sequence == maximum:
        return f'{milliseconds + 1}-0'
    return f'{milliseconds}-{sequence + 1}'


def session_date(ts, timezone, start_hour):
    local = datetime.fromtimestamp(ts, timezone)
    return (local.date() - timedelta(days=local.hour < start_hour)).isoformat()


def accumulate(previous, entries, timezone, start_hour=0, end_hour=None, tick_size=.01):
    """Return a new persisted state; invalid entries still advance the cursor."""
    state = dict(previous)
    samples = json.loads(state.get('slope_samples', '[]'))
    for entry_id, fields in entries:
        state['cursor'] = entry_id
        try:
            price = Decimal(fields['price'])
            size = Decimal(fields['size'])
            ts = float(fields['ts'])
            if end_hour is not None:
                hour = datetime.fromtimestamp(ts, timezone).hour
                if not start_hour <= hour < end_hour:
                    continue
            day = session_date(ts, timezone, start_hour)
            if not price.is_finite() or not size.is_finite() or price <= 0 or size <= 0:
                continue
        except (KeyError, ValueError, TypeError, InvalidOperation, OverflowError, OSError):
            continue
        if day < state.get('session_date', day):
            continue
        if day != state.get('session_date'):
            reset_regime(state)
            samples = []
            state.pop('vwap_slope', None)
            state.update(session_date=day, notional='0', volume='0', trades='0',
                         first_ts=str(ts), coverage='available_stream_only')
            for field in ('weighted_m2', 'variance_mean', 'sigma', 'variance'):
                state.pop(field, None)
            for level in (1, 2, 3):
                state.pop(f'upper_{level}sigma', None)
                state.pop(f'lower_{level}sigma', None)
        notional = Decimal(state['notional']) + price * size
        volume = Decimal(state['volume']) + size
        old_volume = Decimal(state['volume'])
        if old_volume == 0 or 'weighted_m2' in state:
            # Weighted Welford avoids subtracting two large squared price sums.
            old_mean = Decimal(state.get('variance_mean', str(price)))
            delta = price - old_mean
            mean = old_mean + delta * size / volume
            m2 = (Decimal(state.get('weighted_m2', '0')) +
                  delta * delta * old_volume * size / volume)
            variance = m2 / volume
            sigma = variance.sqrt()
            state.update(weighted_m2=str(m2), variance_mean=str(mean),
                         variance=str(variance), sigma=str(sigma), bands_status='ready')
            vwap = notional / volume
            for level in (1, 2, 3):
                state[f'upper_{level}sigma'] = str(vwap + level * sigma)
                state[f'lower_{level}sigma'] = str(vwap - level * sigma)
        else:
            # An old VWAP checkpoint has no second moment; it cannot be recovered
            # from volume and notional alone. Keep VWAP and wait for a new session.
            state['bands_status'] = 'unavailable_legacy_state'
        state.setdefault('first_ts', str(ts))
        state.update(notional=str(notional), volume=str(volume),
                     vwap=str(notional / volume), trades=str(int(state['trades']) + 1),
                     last_price=str(price), last_ts=str(ts))
        if not samples or ts >= samples[-1][0]:
            sample = [ts, state['vwap']]
            if samples and int(samples[-1][0]) == int(ts):
                samples[-1] = sample
            else:
                samples.append(sample)
            while len(samples) > 1 and samples[1][0] <= ts - 60:
                samples.pop(0)
            elapsed = ts - samples[0][0]
            state.pop('vwap_slope', None)
            if 60 <= elapsed <= 120:
                state['vwap_slope'] = str((Decimal(state['vwap']) - Decimal(samples[0][1]))
                                           * 60 / Decimal(str(elapsed)))
        state['slope_samples'] = json.dumps(samples)
        update_regime(state, ts, float(price), tick_size)
    return state


def poll_symbol(client, symbol, prefix, timezone, batch_size, start_hour=9,
                result_prefix=None, end_hour=17, tick_size=.01, regime_config=None):
    """Atomically checkpoint totals and cursor; WATCH prevents duplicate consumers."""
    from redis.exceptions import WatchError
    default_prefix = f'{prefix}:vwap:overnight:{start_hour:02d}00-{end_hour:02d}00'
    key = f'{result_prefix or default_prefix}:{symbol}'
    stream = f'{prefix}:tos:{symbol}'
    with client.pipeline() as pipe:
        try:
            pipe.watch(key)
            previous = pipe.hgetall(key)
            zone = str(timezone)
            if previous.get('timezone', zone) != zone:
                raise ValueError(f'{key}: saved timezone differs from {zone}')
            if previous.get('session_start_hour', str(start_hour)) != str(start_hour):
                raise ValueError(f'{key}: saved session start differs from {start_hour}')
            if previous and previous.get('session_end_hour') != str(end_hour):
                raise ValueError(f'{key}: saved session window differs; use a new --result-prefix')
            current_day = session_date(time.time(), timezone, start_hour)
            if previous.get('session_date', '') < current_day:
                previous = dict(cursor=previous.get('cursor', '0-0'),
                                session_date=current_day, notional='0', volume='0', trades='0',
                                coverage='available_stream_only')
            cursor = previous.get('cursor', '0-0')
            entries = pipe.xrange(stream, min=next_stream_id(cursor), max='+', count=batch_size)
            if not entries:
                return None, False
            if regime_config:
                if any(previous.get(k) != str(v) for k, v in regime_config.items()):
                    for field in ('candidate_state', 'candidate_since'):
                        previous.pop(field, None)
                previous.update({k: str(v) for k, v in regime_config.items()})
            state = accumulate(previous, entries, timezone, start_hour, end_hour, tick_size)
            state.update(symbol=symbol, timezone=zone, session_start_hour=str(start_hour),
                         session_end_hour=str(end_hour),
                         updated_at=str(time.time()))
            pipe.multi()
            pipe.delete(key)
            pipe.hset(key, mapping=state)
            pipe.execute()
            return state, len(entries) == batch_size
        except WatchError:
            return None, True


def load_symbols(path):
    for encoding in ('utf-8-sig', 'gbk'):
        try:
            lines = Path(path).read_text(encoding=encoding).splitlines()
            return list(dict.fromkeys(line.split(',')[0].strip().upper()
                        for line in lines if line.strip() and not line.lstrip().startswith('#')))
        except UnicodeDecodeError:
            continue
    raise ValueError(f'Cannot decode symbol file: {path}')


def main():
    parser = argparse.ArgumentParser(description='TOS 实时 VWAP（Redis 增量消费，重启续算）')
    parser.add_argument('--file', required=True, help='股票列表，如 BL.txt')
    parser.add_argument('--source', choices=('kline', 'tos'), default='kline',
                        help='默认数据库分钟K线三层状态；tos 保留旧逐笔模式')
    parser.add_argument('--interval', type=float, default=0.5)
    parser.add_argument('--batch-size', type=int, default=2000)
    parser.add_argument('--timezone', default='Asia/Shanghai')
    parser.add_argument('--session-start-hour', type=int, default=9,
                        choices=range(24), help='会话起点小时，默认北京时间 09:00')
    parser.add_argument('--session-end-hour', type=int, default=17,
                        choices=range(1, 25), help='结束小时（不含），默认北京时间 17:00')
    parser.add_argument('--result-prefix', help='结果 key 前缀，默认 ppro8:vwap:overnight:0900-1700')
    parser.add_argument('--key-prefix', default='ppro8')
    parser.add_argument('--redis-host', default=os.getenv('REDIS_HOST', '127.0.0.1'))
    parser.add_argument('--redis-port', type=int, default=int(os.getenv('REDIS_PORT', '6379')))
    parser.add_argument('--redis-db', type=int, default=0)
    parser.add_argument('--redis-password', default=os.getenv('REDIS_PASSWORD'))
    parser.add_argument('--web-host', default='127.0.0.1')
    parser.add_argument('--web-port', type=int, default=8792, help='本地页面端口')
    parser.add_argument('--tick-size', type=float, default=.01, help='状态穿越缓冲的最小价格单位')
    parser.add_argument('--state-window-minutes', type=int, default=15, help='市场状态观察分钟数，默认15')
    parser.add_argument('--state-min-samples', type=int, default=24)
    parser.add_argument('--state-max-gap', type=int, default=120, help='允许的最大采样空档秒数')
    parser.add_argument('--state-stale-seconds', type=int, default=120, help='状态数据过期秒数')
    args = parser.parse_args()
    if args.interval <= 0 or args.batch_size <= 0:
        parser.error('interval 和 batch-size 必须大于 0')
    if args.session_start_hour >= args.session_end_hour:
        parser.error('结束小时必须大于开始小时（同日窗口）')
    import math
    if not math.isfinite(args.tick_size) or args.tick_size <= 0:
        parser.error('tick-size 必须是有限正数')
    if (args.state_window_minutes < 5 or args.state_min_samples < 3
            or args.state_min_samples > args.state_window_minutes * 12 + 1
            or args.state_max_gap <= 0 or args.state_stale_seconds <= 0):
        parser.error('状态窗口至少5分钟，采样点至少3且不超过窗口容量，空档及过期秒数须为正')
    regime_config = dict(regime_window_secs=args.state_window_minutes * 60,
                         regime_min_samples=args.state_min_samples,
                         regime_max_gap_secs=args.state_max_gap,
                         regime_stale_secs=args.state_stale_seconds)
    import redis
    zone = ZoneInfo(args.timezone)
    symbols = load_symbols(args.file)
    if not symbols:
        parser.error('股票列表为空')
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    if args.source == 'kline':
        from vwap_kline_service import run
        run(args, symbols)
        return
    client = redis.Redis(host=args.redis_host, port=args.redis_port, db=args.redis_db,
                         password=args.redis_password, decode_responses=True,
                         socket_connect_timeout=5, socket_timeout=5)
    stop = threading.Event()
    from tos_vwap_dashboard import start_server
    result_prefix = args.result_prefix or (f'{args.key_prefix}:vwap:overnight:'
                    f'{args.session_start_hour:02d}00-{args.session_end_hour:02d}00')
    server = start_server(client, symbols, result_prefix, args.key_prefix,
                          args.web_host, args.web_port, regime_config)
    logging.info('VWAP 页面：http://%s:%s', args.web_host, server.server_port)
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    logging.warning('VWAP 从可用 Stream 数据累计；截断或断流可能导致全天数据不完整。日期基于 hub 接收时间 ts。')
    while not stop.is_set():
        backlog = False
        try:
            for symbol in symbols:
                if stop.is_set():
                    break
                state, more = poll_symbol(client, symbol, args.key_prefix, zone, args.batch_size,
                                          args.session_start_hour, args.result_prefix,
                                          args.session_end_hour, args.tick_size, regime_config)
                backlog |= more
        except redis.RedisError as exc:
            logging.error('Redis 连接失败，将重试: %s', exc)
            stop.wait(max(args.interval, 1))
            continue
        stop.wait(0 if backlog else args.interval)
    server.shutdown()
    server.server_close()


if __name__ == '__main__':
    main()
