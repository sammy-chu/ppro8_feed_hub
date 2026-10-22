import argparse
import csv
import json
import logging
import os
import time
from collections import deque
from dataclasses import asdict
from detection_common.ticks import Tick, normalize
from detection_common.storage import Store

log = logging.getLogger(__name__)


def parser(description):
    p = argparse.ArgumentParser(description=description)
    p.add_argument('--file', required=True, help='Symbol whitelist, e.g. BL.txt')
    p.add_argument('--interval', type=float, default=1)
    p.add_argument('--batch-size', type=int, default=1000)
    p.add_argument('--tick-map', help='Replay CSV with symbol,trade_id,price,size,ts,market_time/event_time')
    p.add_argument('--trade-date')
    p.add_argument('--tz', default='Asia/Shanghai', help='PPro8 MarketTime timezone')
    p.add_argument('--db', action='store_true', help='Use PostgreSQL instead of local SQLite checkpoints')
    p.add_argument('--state-file', help='SQLite checkpoint path (default: detector-name.sqlite3)')
    p.add_argument('--db-host', default=os.getenv('DB_HOST','localhost'))
    p.add_argument('--db-port', type=int, default=int(os.getenv('DB_PORT',5432)))
    p.add_argument('--db-name', default=os.getenv('DB_NAME','ppro8_market_data'))
    p.add_argument('--db-user', default=os.getenv('DB_USER','postgres'))
    p.add_argument('--db-pass', default=os.getenv('DB_PASSWORD','postgres'))
    p.add_argument('--redis-host', default=os.getenv('REDIS_HOST','127.0.0.1'))
    p.add_argument('--redis-port', type=int, default=int(os.getenv('REDIS_PORT',6379)))
    p.add_argument('--redis-db', type=int, default=0)
    p.add_argument('--redis-password', default=os.getenv('REDIS_PASSWORD'))
    p.add_argument('--key-prefix', default=os.getenv('REDIS_KEY_PREFIX','ppro8'))
    p.add_argument('--once', action='store_true', help='Read one batch per symbol then exit')
    return p


class Runner:
    def __init__(self, detector, store, args):
        self.detector, self.store, self.args = detector, store, args
        self.config = dict(detector=asdict(detector.config), timezone=args.tz,
                           trade_date=args.trade_date, input=args.tick_map or 'redis')
        self.states = {}
        self.stats = dict(ticks=0, signals=0, duplicate=0, late=0, invalid=0)

    def state(self, symbol):
        if symbol not in self.states:
            self.states[symbol] = self.store.load(symbol)
            stored = self.states[symbol]
            if stored and stored.get('config') != self.config:
                merged = self._merge_config(stored.get('config'), self.config)
                if merged is None:
                    raise ValueError('Checkpoint configuration differs; use a new --state-file or restore original settings')
                stored['config'] = merged
        return self.states[symbol]

    @staticmethod
    def _merge_config(old, new):
        """补齐旧 checkpoint 缺失的配置字段；任一已有字段值不同则返回 None（不可迁移）。"""
        if old == new:
            return old
        if not isinstance(old, dict) or not isinstance(new, dict):
            return None
        merged = dict(old)
        for key, value in new.items():
            if key not in merged:
                merged[key] = value
            elif isinstance(value, dict) and isinstance(merged[key], dict):
                sub = Runner._merge_config(merged[key], value)
                if sub is None:
                    return None
                merged[key] = sub
            elif merged[key] != value:
                return None
        return merged

    def consume(self, symbol, entries, now=None):
        # Never mutate the cached checkpoint before the DB transaction succeeds.
        previous = self.state(symbol)
        state = json.loads(json.dumps(previous)) if previous else None
        if not previous and not entries:
            return
        if state is None:
            state = dict(trade_date='', observed_since=0, last_time=0,
                         ticks=[], seen=[], config=self.config)
        parsed = []
        for entry_id, fields in entries:
            try:
                tick = normalize(symbol, fields.get('trade_id') or entry_id, fields,
                                 self.args.tz, self.args.trade_date)
                parsed.append((tick, entry_id))
            except (ValueError, KeyError, TypeError, ArithmeticError):
                self.stats['invalid'] += 1
        def identity(value):
            parts = value.split('-')
            return (0,tuple(map(int,parts))) if all(p.isdigit() for p in parts) else (1,value)
        parsed.sort(key=lambda item:(item[0].event_time, identity(item[0].trade_id)))
        events = []
        history = deque(Tick(**t) for t in state['ticks'])
        seen = set(state['seen'])
        for tick, entry_id in parsed:
            if state and tick.trade_date < state['trade_date']:
                self.stats['late'] += 1
                continue
            if state is None or tick.trade_date != state['trade_date']:
                if state:
                    state['ticks'] = [t.dump() for t in history]
                    state['seen'] = list(seen)
                    episode = state.get('episode') or {}
                    expiry_time = max(tick.event_time,episode.get('expires_at',0)+0.001)
                    expiry = self.detector.expire(state, expiry_time)
                    self.store.save(symbol,state,events+expiry)
                    events = []
                state = dict(trade_date=tick.trade_date, observed_since=tick.event_time,
                             last_time=tick.event_time, ticks=[], seen=[], config=self.config)
                history, seen = deque(), set()
            if tick.trade_id in seen:
                self.stats['duplicate'] += 1
                continue
            if tick.event_time < state['last_time']:
                self.stats['late'] += 1
                continue
            state['last_time'] = tick.event_time
            while history and history[0].event_time < tick.event_time-self.detector.history_seconds:
                seen.discard(history.popleft().trade_id)
            history.append(tick)
            seen.add(tick.trade_id)
            events.extend(self.detector.process(state,tick,history))
            self.stats['ticks'] += 1
        if state is None:
            # Preserve progress even when all records in a batch are malformed.
            state = previous
        if state:
            state['ticks'] = [t.dump() for t in history]
            state['seen'] = list(seen)
            if entries:
                state['cursor'] = entries[-1][0]
            if now is not None:
                events.extend(self.detector.expire(state,now))
            emitted = self.store.save(symbol,state,events)
            self.states[symbol] = state
            for event in emitted:
                self.stats['signals'] += 1
                print(json.dumps(event,ensure_ascii=False), flush=True)


def run(detector, args):
    if args.interval <= 0 or args.batch_size <= 0:
        raise ValueError('interval and batch-size must be positive')
    logging.basicConfig(level=logging.INFO,format='%(asctime)s %(levelname)s %(message)s')
    with open(args.file,encoding='utf-8-sig') as f:
        symbols = list(dict.fromkeys(line.split(',')[0].strip() for line in f
                                    if line.strip() and not line.lstrip().startswith('#')))
    if not symbols:
        raise ValueError('Empty whitelist')
    db = dict(host=args.db_host,port=args.db_port,dbname=args.db_name,
              user=args.db_user,password=args.db_pass) if args.db else None
    store = detector.make_store(args.state_file, db) if hasattr(detector, 'make_store') \
        else Store(detector.name, args.state_file, db)
    runner = Runner(detector,store,args)
    log.info('%s symbols=%s config=%s storage=%s', detector.name,len(symbols),runner.config,
             'PostgreSQL' if args.db else 'SQLite')
    try:
        if args.tick_map:
            groups = {}
            with open(args.tick_map,newline='',encoding='utf-8-sig') as f:
                for i,row in enumerate(csv.DictReader(f)):
                    if row['symbol'] in symbols:
                        groups.setdefault(row['symbol'],[]).append((str(row.get('trade_id') or i+1),row))
            for symbol,entries in groups.items():
                runner.consume(symbol,entries)
            log.info('Replay complete: %s',runner.stats)
            return
        import redis
        client = redis.Redis(host=args.redis_host,port=args.redis_port,db=args.redis_db,
                             password=args.redis_password,decode_responses=True,
                             socket_timeout=10, socket_connect_timeout=5)
        client.ping()
        last_report = 0
        while True:
            for offset in range(0,len(symbols),200):
                batch = symbols[offset:offset+200]
                pipe = client.pipeline(transaction=False)
                for symbol in batch:
                    state = runner.state(symbol)
                    cursor = state.get('cursor','0-0') if state else '0-0'
                    if cursor == '0-0':
                        start_id = '-'
                    else:
                        _ms, _seq = cursor.split('-', 1)
                        start_id = f"{int(_ms)}-{int(_seq) + 1}"
                    pipe.xrange(f'{args.key_prefix}:tos:{symbol}',min=start_id,
                                max='+',count=args.batch_size)
                for symbol,entries in zip(batch,pipe.execute()):
                    # Do not expire by wall clock while draining retained historical backlog.
                    runner.consume(symbol,entries,now=time.time() if not entries else None)
            if time.monotonic()-last_report >= 30:
                log.info('stats=%s',runner.stats)
                last_report = time.monotonic()
            if args.once:
                return
            time.sleep(args.interval)
    except KeyboardInterrupt:
        log.info('Stopped; committed checkpoints retained')
    finally:
        store.close()
