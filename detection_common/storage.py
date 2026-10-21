"""Atomic checkpoints + append-only event/final records, SQLite or PostgreSQL."""
import json
import sqlite3


class Store:
    def __init__(self, detector, path=None, db=None):
        if not detector.replace('_', '').isalnum():
            raise ValueError('Invalid detector name')
        self.pg = db is not None
        self.profile = detector.removeprefix('microstructure_')
        family = 'microstructure' if detector.startswith('microstructure_') else detector
        self.prefix = ('market_data.' if self.pg else '')+family
        if self.pg:
            import psycopg2
            self.conn = psycopg2.connect(**db)
        else:
            self.conn = sqlite3.connect(path or f'{detector}.sqlite3')
        with self.conn:
            cur = self.conn.cursor()
            if self.pg:
                cur.execute('SELECT pg_advisory_xact_lock(1738202602)')
                cur.execute('CREATE SCHEMA IF NOT EXISTS market_data')
            cur.execute(f'''CREATE TABLE IF NOT EXISTS {self.prefix}_state (
                symbol TEXT NOT NULL, profile TEXT NOT NULL, trade_date TEXT NOT NULL,
                status TEXT, stage TEXT, payload TEXT NOT NULL,
                PRIMARY KEY (symbol,profile))''')
            cur.execute(f'''CREATE TABLE IF NOT EXISTS {self.prefix}_event (
                event_key TEXT PRIMARY KEY, symbol TEXT NOT NULL,
                profile TEXT NOT NULL, trade_date TEXT NOT NULL, kind TEXT NOT NULL,
                event_time DOUBLE PRECISION, payload TEXT NOT NULL)''')
            index_name = self.prefix.split('.')[-1]+'_event_symbol_time'
            cur.execute(f'''CREATE INDEX IF NOT EXISTS {index_name}
                ON {self.prefix}_event (symbol,trade_date,event_time)''')
            if detector == 'rzai':
                cur.execute(f'''CREATE TABLE IF NOT EXISTS {self.prefix}_final (
                    event_key TEXT PRIMARY KEY, symbol TEXT NOT NULL,
                    trade_date TEXT NOT NULL, payload TEXT NOT NULL)''')
            cur.close()

    def load(self, symbol):
        cur = self.conn.cursor()
        mark = '%s' if self.pg else '?'
        cur.execute(f'SELECT payload FROM {self.prefix}_state WHERE symbol = {mark} AND profile = {mark}',
                    (symbol,self.profile))
        row = cur.fetchone()
        cur.close()
        return json.loads(row[0]) if row else None

    def save(self, symbol, state, events):
        mark = '%s' if self.pg else '?'
        emitted = []
        with self.conn:
            cur = self.conn.cursor()
            current = state.get('episode') or state.get('cluster') or {}
            cur.execute(f'''INSERT INTO {self.prefix}_state
                (symbol,profile,trade_date,status,stage,payload)
                VALUES ({','.join([mark]*6)}) ON CONFLICT (symbol,profile)
                DO UPDATE SET payload=excluded.payload, trade_date=excluded.trade_date,
                status=excluded.status,stage=excluded.stage''',
                (symbol,self.profile,state['trade_date'],current.get('status','WARMUP'),
                 current.get('stage'),json.dumps(state)))
            for event in events:
                # Date isolates reused upstream trade IDs across sessions.
                key = f"{symbol}:{self.profile}:{state['trade_date']}:{event['key']}"
                payload = json.dumps(dict(symbol=symbol, trade_date=state['trade_date'], **event))
                cur.execute(f'''INSERT INTO {self.prefix}_event
                    (event_key,symbol,profile,trade_date,kind,event_time,payload)
                    VALUES ({','.join([mark]*7)}) ON CONFLICT (event_key) DO NOTHING''',
                    (key,symbol,self.profile,state['trade_date'],event['kind'],event.get('event_time'),payload))
                if cur.rowcount:
                    emitted.append(json.loads(payload))
                if event['kind'] == 'FINAL':
                    cur.execute(f'''INSERT INTO {self.prefix}_final
                        (event_key,symbol,trade_date,payload)
                        VALUES ({','.join([mark]*4)}) ON CONFLICT (event_key) DO NOTHING''',
                        (key,symbol,state['trade_date'],payload))
            cur.close()
        return emitted

    def close(self):
        self.conn.close()
