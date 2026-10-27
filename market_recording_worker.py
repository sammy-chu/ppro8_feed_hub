"""Independent durable L1/L2/TOS recorder. Never connects to PPro8 or Redis.

Restart this process freely while Hub's bounded handoff buffer has capacity.
SQLite is the authoritative raw archive, not a temporary JSONL export spool.
"""
import argparse
from datetime import datetime, timezone, timedelta
import json
import logging
from pathlib import Path
import signal
import socket
import sqlite3
import threading
import time

from recording_ipc import atomic_json, receive_frame, send_frame

LOCAL = timezone(timedelta(hours=8))
LOG = logging.getLogger(__name__)


class SessionArchive:
    def __init__(self, output, hello):
        session = hello.get('session_id', '')
        if (hello.get('type') != 'hello' or hello.get('version') != 1 or
                len(session) != 32 or any(c not in '0123456789abcdef' for c in session)):
            raise ValueError('Invalid recording session handshake')
        self.hello = hello
        self.symbols = set(hello['symbols'])
        self.feeds = set(hello['feeds'])
        self.output = Path(output).resolve()
        folder = self.output / 'ipc_sessions'
        folder.mkdir(parents=True, exist_ok=True)
        # Keep reconnects (including archives created by older workers) in the
        # same database. The prefix is the Hub session start in Beijing time,
        # not a promise that all events belong to that calendar day.
        started = datetime.fromisoformat(hello['started_at'].replace('Z', '+00:00'))
        if started.tzinfo is None:
            raise ValueError('Session started_at must include a timezone')
        legacy = folder / f'{session}.sqlite3'
        dated = folder / f"{started.astimezone(LOCAL):%Y-%m-%d_%H%M%S}_BJT_{session}.sqlite3"
        if legacy.exists() and dated.exists():
            raise ValueError('Multiple archives exist for this session')
        self.path = legacy if legacy.exists() else dated
        self.db = sqlite3.connect(self.path, timeout=10)
        try:
            self.db.execute('PRAGMA journal_mode=WAL')
            self.db.execute('PRAGMA synchronous=FULL')
            self.db.executescript('''
                CREATE TABLE IF NOT EXISTS events (
                    seq INTEGER PRIMARY KEY, symbol TEXT NOT NULL, feed TEXT NOT NULL,
                    received_ns INTEGER NOT NULL, raw TEXT NOT NULL, fields_json TEXT NOT NULL, source_port INTEGER);
                CREATE TABLE IF NOT EXISTS coverage (
                    day TEXT NOT NULL, symbol TEXT NOT NULL, feed TEXT NOT NULL,
                    count INTEGER NOT NULL, first_ns INTEGER NOT NULL, last_ns INTEGER NOT NULL,
                    PRIMARY KEY(day, symbol, feed));
                CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            ''')
            old = self.db.execute("SELECT value FROM metadata WHERE key='hello'").fetchone()
            if old and json.loads(old[0]) != hello:
                raise ValueError('Archive session metadata mismatch')
            with self.db:
                self.db.execute('INSERT OR IGNORE INTO metadata VALUES (?,?)', ('hello', json.dumps(hello)))
            self.metadata = self._load_metadata()
        except BaseException:
            self.db.close()
            raise

    def _load_metadata(self):
        row = self.db.execute("SELECT value FROM metadata WHERE key='source'").fetchone()
        return json.loads(row[0]) if row else dict(subscriptions=[], transport={}, bridge={})

    def update_metadata(self, message):
        if message['type'] == 'heartbeat':
            value = dict(self.metadata, bridge=message['bridge'])
        else:
            value = {key: message[key] for key in ('bridge', 'subscriptions', 'transport')}
        with self.db:
            self.db.execute('INSERT OR REPLACE INTO metadata VALUES (?,?)', ('source', json.dumps(value)))
        self.metadata = value

    def commit_events(self, events):
        if not events:
            raise ValueError('Empty event batch')
        previous = 0
        updates = {}
        # Commit events and coverage in the SAME transaction. A restart after
        # commit but before ACK resends the batch and inserts no duplicate rows.
        with self.db:
            for event in events:
                seq = event['event_seq']
                symbol, feed = event['symbol'], event['feed']
                if (not isinstance(seq, int) or seq <= previous or
                        symbol not in self.symbols or feed not in self.feeds):
                    raise ValueError('Invalid event identity or ordering')
                previous = seq
                ns = event['received_ns']
                day = datetime.fromtimestamp(ns / 1e9, LOCAL).date().isoformat()
                inserted = self.db.execute('INSERT OR IGNORE INTO events VALUES (?,?,?,?,?,?,?)',
                    (seq, symbol, feed, ns, event['raw'], json.dumps(event['fields'], ensure_ascii=False, separators=(',', ':')), event.get('source_port'))).rowcount
                if inserted:
                    key = (day, symbol, feed)
                    count, first, last = updates.get(key, (0, ns, ns))
                    updates[key] = (count+1, min(first, ns), max(last, ns))
            self.db.executemany('''INSERT INTO coverage VALUES (?,?,?,?,?,?)
                ON CONFLICT(day,symbol,feed) DO UPDATE SET
                count=count+excluded.count, first_ns=min(first_ns,excluded.first_ns),
                last_ns=max(last_ns,excluded.last_ns)''',
                [(*key, *value) for key, value in updates.items()])
        return events[-1]['event_seq']

    def write_coverage(self, state='recording', error=None):
        rows = self.db.execute('SELECT day,symbol,feed,count,first_ns,last_ns FROM coverage').fetchall()
        stats = {(day, symbol, feed): (count, first, last) for day, symbol, feed, count, first, last in rows}
        days = sorted({row[0] for row in rows} | {datetime.now(LOCAL).date().isoformat()})
        configured = {(s['symbol'], s['feedtype'].lower()): s for s in self.metadata.get('subscriptions', [])}
        bridge = self.metadata.get('bridge', {})
        for day in days:
            symbols = {}
            for symbol in self.hello['symbols']:
                symbols[symbol] = {}
                for feed in self.hello['feeds']:
                    count, first, last = stats.get((day, symbol, feed), (0, None, None))
                    sub = configured.get((symbol, feed), {})
                    symbols[symbol][feed] = dict(accepted=count, written=count, persisted=count,
                        first_received_ns=first, last_received_ns=last,
                        configured=bool(sub.get('output')), subscription_error=sub.get('error'),
                        status='received' if count else ('configured_no_persisted_messages' if sub.get('output') else 'not_configured'))
            summary = {feed: dict(symbols_expected=len(symbols),
                        symbols_configured=sum(v[feed]['configured'] for v in symbols.values()),
                        symbols_received=sum(v[feed]['persisted'] > 0 for v in symbols.values()),
                        accepted=sum(v[feed]['persisted'] for v in symbols.values()),
                        written=sum(v[feed]['persisted'] for v in symbols.values()),
                        persisted=sum(v[feed]['persisted'] for v in symbols.values())) for feed in self.hello['feeds']}
            report = dict(schema_version=2, session_id=self.hello['session_id'],
                started_at=self.hello['started_at'], updated_at=datetime.now(timezone.utc).isoformat(),
                state=state, error=error, date=day, date_timezone='UTC+08:00',
                storage=dict(layout='sqlite_wal', archive=str(self.path), synchronous='FULL'),
                bridge=bridge, queue_depth=bridge.get('queue_depth', 0),
                transport=self.metadata.get('transport', {}), summary=summary, symbols=symbols,
                meaning='accepted/written/persisted count committed UNIQUE archive rows. queue_depth is last reported Hub unacknowledged handoff, not worker backlog. Hub and upstream losses remain possible.')
            atomic_json(self.output / day / f"coverage_{self.hello['session_id']}.json", report)
        atomic_json(self.output / 'recording_worker_status.json', dict(
            updated_at=datetime.now(timezone.utc).isoformat(), state=state, error=error,
            session_id=self.hello['session_id'], archive=str(self.path)))

    def close(self):
        self.db.close()


def consume_connection(sock, output, stop, report_interval=10):
    hello = receive_frame(sock)
    archive = SessionArchive(output, hello)
    last_report = 0
    try:
        send_frame(sock, dict(type='ready', version=1))
        while not stop.is_set():
            message = receive_frame(sock)
            kind = message.get('type')
            if kind == 'events':
                seq = archive.commit_events(message['events'])
                send_frame(sock, dict(type='ack', session_id=hello['session_id'], seq=seq))
            elif kind in ('metadata', 'heartbeat'):
                archive.update_metadata(message)
                if kind == 'heartbeat':
                    send_frame(sock, dict(type='alive'))
            else:
                raise ValueError('Unknown recording message type')
            if time.monotonic()-last_report >= report_interval:
                archive.write_coverage()
                last_report = time.monotonic()
    except (KeyboardInterrupt, SystemExit):
        archive.write_coverage('stopped')
        raise
    except Exception as exc:
        try:
            archive.write_coverage('disconnected', str(exc))
        except Exception:
            LOG.exception('Cannot update recorder failure status')
        raise
    else:
        archive.write_coverage('stopped')
    finally:
        archive.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--port', type=int, default=18786)
    parser.add_argument('--output', default=str(Path(__file__).resolve().parent / 'market_archive'))
    parser.add_argument('--report-interval', type=float, default=10)
    parser.add_argument('--retry-interval', type=float, default=1)
    args = parser.parse_args()
    if not 1 <= args.port <= 65535 or args.report_interval <= 0 or args.retry_interval <= 0:
        parser.error('Invalid worker limits')
    logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')
    stop = threading.Event()
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    LOG.info('Recording worker ready; waiting for Hub at 127.0.0.1:%d; output=%s', args.port, args.output)
    while not stop.is_set():
        try:
            with socket.create_connection(('127.0.0.1', args.port), timeout=5) as sock:
                sock.settimeout(20)
                LOG.info('Connected to Hub recording bridge')
                consume_connection(sock, args.output, stop, args.report_interval)
        except (OSError, EOFError, ValueError, KeyError, sqlite3.Error) as exc:
            LOG.warning('Recording connection unavailable; will retry without resubscribing: %s', exc)
            try:
                atomic_json(Path(args.output) / 'recording_worker_status.json', dict(
                    state='waiting', error=str(exc), updated_at=datetime.now(timezone.utc).isoformat()))
            except OSError:
                LOG.exception('Cannot write worker status')
            stop.wait(args.retry_interval)


if __name__ == '__main__':
    main()
