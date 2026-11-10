"""Independent durable L1/L2/TOS recorder. Never connects to PPro8 or Redis.

Restart this process freely while Hub's bounded handoff buffer has capacity.
SQLite is the authoritative raw archive, not a temporary JSONL export spool.
"""
import argparse
from contextlib import nullcontext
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
from realtime_replay_recorder import ReplaySink, ReplayOutputLock, BackgroundRecovery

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
        value = json.loads(row[0]) if row else dict(subscriptions=[], transport={}, bridge={})
        bridge = self.db.execute("SELECT value FROM metadata WHERE key='bridge'").fetchone()
        if bridge:
            value['bridge'] = json.loads(bridge[0])
        return value

    def update_metadata(self, message):
        if message['type'] == 'heartbeat':
            # Heartbeats must not reserialize all subscriptions/port diagnostics.
            value = dict(self.metadata, bridge=message['bridge'])
            with self.db:
                self.db.execute('INSERT OR REPLACE INTO metadata VALUES (?,?)',
                                ('bridge', json.dumps(message['bridge'])))
        else:
            value = {key: message[key] for key in ('bridge', 'subscriptions', 'transport')}
            with self.db:
                self.db.execute('INSERT OR REPLACE INTO metadata VALUES (?,?)', ('source', json.dumps(value)))
                self.db.execute("DELETE FROM metadata WHERE key='bridge'")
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
        self.render_coverage(rows, state, error)

    def render_coverage(self, rows, state='recording', error=None):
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
                writer=getattr(self, 'writer_metrics', {}),
                meaning='accepted/written/persisted count committed UNIQUE archive rows. queue_depth is last reported Hub unacknowledged handoff, not worker backlog. Hub and upstream losses remain possible.')
            atomic_json(self.output / day / f"coverage_{self.hello['session_id']}.json", report)
        atomic_json(self.output / 'recording_worker_status.json', dict(
            updated_at=datetime.now(timezone.utc).isoformat(), state=state, error=error,
            session_id=self.hello['session_id'], archive=str(self.path)))

    def close(self):
        self.db.close()


def load_symbol_groups(paths):
    groups = {}
    for filename in paths:
        path = Path(filename)
        name = path.stem
        if name.casefold() in {key.casefold() for key in groups}:
            raise ValueError(f'Duplicate recording group name: {name}')
        for encoding in ('utf-8-sig', 'utf-8', 'gbk'):
            try:
                content = path.read_text(encoding=encoding)
                break
            except UnicodeDecodeError:
                continue
        else:
            raise ValueError(f'Unsupported symbol file encoding: {path}')
        groups[name] = {line.strip().split(',')[0].strip().upper()
                        for line in content.splitlines()
                        if line.strip() and not line.startswith('#')}
    return groups


class GroupedArchive:
    """ACK a batch only after every group's durable commit succeeds.

    A retry after a partial commit is safe because each archive deduplicates seq.
    Symbols in multiple files are deliberately saved to every matching group.
    """
    def __init__(self, output, hello, groups):
        self.archives = []
        missing = set(hello['symbols']) - set().union(*groups.values())
        if missing:
            raise ValueError(f'Symbol files do not cover Hub symbols: {sorted(missing)[:10]}')
        try:
            for name, symbols in groups.items():
                greeting = dict(hello, symbols=sorted(set(hello['symbols']) & symbols))
                self.archives.append(SessionArchive(Path(output) / name, greeting))
        except BaseException:
            self.close()
            raise

    def commit_events(self, events):
        if not events:
            raise ValueError('Empty event batch')
        previous = 0
        for event in events:
            seq = event['event_seq']
            if (not isinstance(seq, int) or seq <= previous or
                    not any(event['symbol'] in a.symbols and event['feed'] in a.feeds
                            for a in self.archives)):
                raise ValueError('Invalid event identity or ordering')
            previous = seq
        for archive in self.archives:
            batch = [event for event in events if event['symbol'] in archive.symbols]
            if batch:
                archive.commit_events(batch)
        return events[-1]['event_seq']

    def update_metadata(self, message):
        for archive in self.archives:
            archive.update_metadata(message)

    def write_coverage(self, state='recording', error=None):
        for archive in self.archives:
            archive.write_coverage(state, error)

    def close(self):
        for archive in self.archives:
            archive.close()


class DualArchive:
    """Both durable destinations must commit before the caller sends an ACK.

    Commits are sequential, not a distributed transaction. Replays after a
    partial commit are safe because both destinations deduplicate Hub sequences.
    """
    def __init__(self, raw, replay):
        self.raw = raw
        self.replay = replay
        self.metrics = dict(batches=0, events=0, raw_commit_ms=0.0, replay_commit_ms=0.0,
                            max_commit_ms=0.0)

    def commit_events(self, events):
        self.replay.check_health()
        started = time.monotonic()
        seq = self.raw.commit_events(events)
        raw_done = time.monotonic()
        replay_seq = self.replay.commit_events(events)
        done = time.monotonic()
        if seq != replay_seq:
            raise ValueError('Raw/replay commit sequence mismatch')
        self.metrics = dict(batches=self.metrics['batches']+1,
                            events=self.metrics['events']+len(events),
                            raw_commit_ms=self.metrics['raw_commit_ms']+(raw_done-started)*1000,
                            replay_commit_ms=self.metrics['replay_commit_ms']+(done-raw_done)*1000,
                            max_commit_ms=max(self.metrics['max_commit_ms'], (done-started)*1000))
        return seq

    def update_metadata(self, message):
        self.raw.update_metadata(message)
        self.replay.update_metadata(message)

    def write_coverage(self, state='recording', error=None):
        self.raw.write_coverage(state, error)

    def close(self, flush=False):
        try:
            self.replay.close(flush=flush)
        finally:
            self.raw.close()


class CoverageReporter:
    """Coalesce telemetry requests; never render a report on the ACK thread."""
    def __init__(self, archive):
        self.archive = archive
        raw = archive.raw if isinstance(archive, DualArchive) else archive
        self.archives = raw.archives if isinstance(raw, GroupedArchive) else [raw]
        self.wake = threading.Event()
        self.lock = threading.Lock()
        self.pending = None
        self.stopping = False
        self.thread = threading.Thread(target=self._run, name='CoverageReporter')
        self.thread.start()

    def request(self, state='recording', error=None):
        with self.lock:
            self.pending = (state, error)
        self.wake.set()

    def _write(self, source, state, error):
        # A short read transaction captures coverage and metadata together.
        # Release it before JSON rendering so WAL checkpoints aren't pinned.
        view = object.__new__(SessionArchive)
        view.__dict__.update(source.__dict__)
        view.db = sqlite3.connect(source.path.as_uri()+'?mode=ro', uri=True, timeout=1)
        try:
            view.db.execute('BEGIN')
            rows = view.db.execute('SELECT day,symbol,feed,count,first_ns,last_ns FROM coverage').fetchall()
            view.metadata = view._load_metadata()
            view.db.commit()
            view.writer_metrics = dict(getattr(self.archive, 'metrics', {}))
            view.render_coverage(rows, state, error)
        finally:
            view.db.close()

    def _run(self):
        while True:
            self.wake.wait()
            with self.lock:
                job = self.pending
                self.pending = None
                self.wake.clear()
                stopping = self.stopping
            if job:
                for source in self.archives:
                    try:
                        self._write(source, *job)
                    except Exception:
                        LOG.exception('Cannot publish recorder coverage')
            if stopping:
                return

    def close(self, state='stopped', error=None):
        with self.lock:
            self.pending = (state, error)
            self.stopping = True
        self.wake.set()
        self.thread.join()


def consume_connection(sock, output, stop, report_interval=10, groups=None,
                       replay_output=None, replay_options=None):
    hello = receive_frame(sock)
    archive = GroupedArchive(output, hello, groups) if groups else SessionArchive(output, hello)
    if replay_output is not None:
        try:
            replay = ReplaySink(replay_output, hello, **(replay_options or {}))
        except BaseException:
            archive.close()
            raise
        archive = DualArchive(archive, replay)
    try:
        reporter = CoverageReporter(archive)
    except BaseException:
        archive.close()
        raise
    last_report = 0
    final_state, final_error = 'stopped', None
    recovery = None
    try:
        send_frame(sock, dict(type='ready', version=1))
        if replay_output is not None:
            recovery = BackgroundRecovery(replay_output, hello['session_id'],
                                          (replay_options or {}).get('max_pending', 50000)//4)
            recovery.start()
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
                reporter.request()
                last_report = time.monotonic()
    except (KeyboardInterrupt, SystemExit):
        raise
    except Exception as exc:
        final_state, final_error = 'disconnected', str(exc)
        raise
    finally:
        try:
            if recovery:
                recovery.close()
            if isinstance(archive, DualArchive):
                archive.close(flush=stop.is_set())
            else:
                archive.close()
        except BaseException as exc:
            final_state, final_error = 'disconnected', str(exc)
            raise
        finally:
            reporter.close(final_state, final_error)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--port', type=int, default=18786)
    parser.add_argument('--output', default=str(Path(__file__).resolve().parent / 'market_archive'))
    parser.add_argument('--symbol-file', action='append', default=[],
                        help='Split archives by whitelist filename, e.g. --symbol-file BL.txt --symbol-file TR.txt')
    parser.add_argument('--report-interval', type=float, default=10)
    parser.add_argument('--retry-interval', type=float, default=1)
    parser.add_argument('--replay-output', type=Path,
                        help='Also save live replay packages to this directory')
    parser.add_argument('--replay-timezone', default='+08:00')
    parser.add_argument('--replay-chunk-seconds', type=int, default=60)
    parser.add_argument('--replay-max-events', type=int, default=20000)
    parser.add_argument('--replay-flush-interval', type=float, default=60)
    parser.add_argument('--replay-max-pending', type=int, default=50000)
    args = parser.parse_args()
    groups = load_symbol_groups(args.symbol_file)
    if not 1 <= args.port <= 65535 or args.report_interval <= 0 or args.retry_interval <= 0:
        parser.error('Invalid worker limits')
    if args.replay_output is not None:
        import re
        if (not re.fullmatch(r'[+-](?:0\d|1[0-4]):[0-5]\d', args.replay_timezone) or
                min(args.replay_chunk_seconds, args.replay_max_events,
                    args.replay_flush_interval, args.replay_max_pending) <= 0):
            parser.error('Invalid replay timezone or limits')
    logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')
    # Lock once for the entire process, including recovery and reconnects.
    with ReplayOutputLock(args.replay_output) if args.replay_output is not None else nullcontext():
        if args.replay_output is not None:
            LOG.info('Dual recording enabled; replay output=%s', args.replay_output.resolve())
        run_worker(args, groups)


def run_worker(args, groups):
    stop = threading.Event()
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    LOG.info('Recording worker ready; waiting for Hub at 127.0.0.1:%d; output=%s', args.port, args.output)
    while not stop.is_set():
        try:
            with socket.create_connection(('127.0.0.1', args.port), timeout=5) as sock:
                sock.settimeout(20)
                LOG.info('Connected to Hub recording bridge')
                consume_connection(sock, args.output, stop, args.report_interval, groups=groups,
                                   replay_output=args.replay_output,
                                   replay_options=dict(offset=args.replay_timezone,
                                       chunk_seconds=args.replay_chunk_seconds,
                                       max_events=args.replay_max_events,
                                       flush_interval=args.replay_flush_interval,
                                       max_pending=args.replay_max_pending))
        except (OSError, EOFError, ValueError, KeyError, sqlite3.Error, RuntimeError) as exc:
            LOG.warning('Recording connection unavailable; will retry without resubscribing: %s', exc)
            try:
                atomic_json(Path(args.output) / 'recording_worker_status.json', dict(
                    state='waiting', error=str(exc), updated_at=datetime.now(timezone.utc).isoformat()))
            except OSError:
                LOG.exception('Cannot write worker status')
            stop.wait(args.retry_interval)


if __name__ == '__main__':
    main()
