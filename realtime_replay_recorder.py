"""Durable IPC consumer publishing player-compatible replay packages."""
import argparse
from collections import Counter
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import json
import logging
import os
from pathlib import Path
import re
import signal
import socket
import sqlite3
import threading
import time

from recording_ipc import receive_frame, send_frame
from replay_data import convert_event, ExcludedTos, parse_time

LOG = logging.getLogger(__name__)


class QueueWrites:
    """One SQLite writer at a time; foreground durable admission has priority."""
    def __init__(self):
        self.condition = threading.Condition()
        self.active = False
        self.foreground = 0

    @contextmanager
    def transaction(self, background=False):
        with self.condition:
            if not background:
                self.foreground += 1
            try:
                while self.active or (background and self.foreground):
                    self.condition.wait()
                self.active = True
            finally:
                if not background:
                    self.foreground -= 1
        try:
            yield
        finally:
            with self.condition:
                self.active = False
                self.condition.notify_all()


_COORDINATORS = {}
_COORDINATOR_LOCK = threading.Lock()


def queue_writes(path):
    with _COORDINATOR_LOCK:
        return _COORDINATORS.setdefault(str(path.resolve()), QueueWrites())


def encode(value):
    return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(',', ':'))


def publish(path, value):
    """Readers see a whole JSON document; failures propagate before queue deletion."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix('.tmp')
    with temporary.open('w', encoding='utf-8', newline='\n') as handle:
        handle.write(encode(value))
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, path)


class ReplayRecorder:
    def __init__(self, output, hello, offset='+08:00', chunk_seconds=60, max_events=20000, recover=True):
        session = hello.get('session_id', '')
        if (hello.get('type') != 'hello' or hello.get('version') != 1 or
                not re.fullmatch('[a-f0-9]{32}', session)):
            raise ValueError('Invalid recording handshake')
        if not re.fullmatch(r'[+-](?:0\d|1[0-4]):[0-5]\d', offset):
            raise ValueError('Invalid fixed timezone offset')
        if chunk_seconds <= 0 or max_events <= 0:
            raise ValueError('Chunk limits must be positive')
        self.root = Path(output).resolve()
        self.session = session
        self.symbols = set(hello['symbols'])
        self.feeds = set(hello['feeds'])
        if not self.feeds <= {'l1', 'l2', 'tos'}:
            raise ValueError('Unsupported feed')
        self.offset = offset
        self.tz = datetime.fromisoformat('2000-01-01T00:00:00'+offset).tzinfo
        self.chunk_ns = int(chunk_seconds * 10**9)
        self.max_events = max_events
        folder = self.root/'.recorder'
        folder.mkdir(parents=True, exist_ok=True)
        self.writes = queue_writes(folder/f'{session}.sqlite3')
        self.db = sqlite3.connect(folder/f'{session}.sqlite3', timeout=30)
        self.cleanup_batch = 2048
        self.timings = Counter()
        try:
            self.db.execute('PRAGMA journal_mode=WAL')
            self.db.execute('PRAGMA synchronous=FULL')
            self.db.executescript('''
                CREATE TABLE IF NOT EXISTS metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS pending(seq INTEGER PRIMARY KEY,package TEXT NOT NULL,event TEXT NOT NULL);
                CREATE INDEX IF NOT EXISTS by_package ON pending(package,seq);
                CREATE TABLE IF NOT EXISTS packages(name TEXT PRIMARY KEY,state TEXT NOT NULL);
            ''')
            config = encode(dict(hello=hello, offset=offset, chunk_seconds=chunk_seconds, max_events=max_events))
            old = self.db.execute("SELECT value FROM metadata WHERE key='config'").fetchone()
            if old and old[0] != config:
                raise ValueError('Session configuration changed; reuse the original settings')
            with self.writes.transaction(), self.db:
                self.db.execute('INSERT OR IGNORE INTO metadata VALUES (?,?)', ('config', config))
                self.db.execute('INSERT OR IGNORE INTO metadata VALUES (?,?)', ('last_seq', '0'))
                if not self.db.execute("SELECT 1 FROM metadata WHERE key='pending_count'").fetchone():
                    self.db.execute("INSERT INTO metadata SELECT 'pending_count',CAST(count(*) AS TEXT) FROM pending")
            if recover:
                self.flush()
        except BaseException:
            self.db.close()
            raise

    def package_name(self, event):
        symbol = event['symbol']
        # Encode every non-alphanumeric character, including underscore. This
        # preserves + and arbitrary exchange symbols without path/case collisions.
        safe = ''.join(c if c in 'ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789.-' else
                       ''.join(f'_{b:02X}' for b in c.encode('utf-8')) for c in symbol)
        if not safe or len(safe) > 160:
            raise ValueError('Symbol cannot be represented as a package directory')
        day = datetime.fromtimestamp(event['received_ns']//10**9, self.tz).date().isoformat()
        return f'{day}/{safe}_{day}_{self.session}'

    def commit_events(self, events):
        if not events:
            raise ValueError('Empty event batch')
        previous = 0
        inserts = []
        # Validation and JSON serialization never hold SQLite's write lock or
        # the shared writer coordinator. Recheck high-water after acquisition.
        last = int(self.db.execute("SELECT value FROM metadata WHERE key='last_seq'").fetchone()[0])
        for event in events:
            seq = event['event_seq']
            if (type(seq) is not int or seq <= previous or
                    event['symbol'] not in self.symbols or event['feed'] not in self.feeds or
                    type(event['received_ns']) is not int or not isinstance(event['fields'], dict)):
                raise ValueError('Invalid event identity, feed or ordering')
            previous = seq
            if seq > last:
                inserts.append((seq, self.package_name(event), encode(event)))
        with self.writes.transaction(), self.db:
            last = int(self.db.execute("SELECT value FROM metadata WHERE key='last_seq'").fetchone()[0])
            inserts = [row for row in inserts if row[0] > last]
            self.db.executemany('INSERT INTO pending VALUES (?,?,?)', inserts)
            self.db.execute("UPDATE metadata SET value=CAST(value AS INTEGER)+? WHERE key='pending_count'", (len(inserts),))
            self.db.execute("UPDATE metadata SET value=? WHERE key='last_seq'", (str(max(last, previous)),))
        return previous

    def update_metadata(self, message):
        key = 'bridge' if message['type'] == 'heartbeat' else 'source'
        value = encode(message.get('bridge', {}) if key == 'bridge' else message)
        with self.writes.transaction(), self.db:
            self.db.execute('INSERT OR REPLACE INTO metadata VALUES (?,?)', (key, value))

    def cleanup(self, through_seq, stop=None):
        # Purge contiguous primary-key ranges in short foreground-yielding
        # transactions, after all packages through this cursor are durable.
        started = time.monotonic()
        removed = 0
        while stop is None or not stop.is_set():
            with self.writes.transaction(background=True), self.db:
                count = self.db.execute('''DELETE FROM pending WHERE seq IN (
                    SELECT seq FROM pending WHERE seq<=? ORDER BY seq LIMIT ?)''',
                    (through_seq, self.cleanup_batch)).rowcount
            removed += count
            if count < self.cleanup_batch:
                break
            time.sleep(0.001)  # let foreground commits run between cleanup slices
        self.timings['cleanup_s'] += time.monotonic()-started
        return removed

    def initial_state(self, event):
        day = datetime.fromtimestamp(event['received_ns']//10**9, self.tz).date()
        symbol = event['symbol']
        manifest = dict(schema_version=1, symbol=symbol, date=day.isoformat(),
                        date_timezone=self.offset, date_basis='received_time',
                        start_ns=str(parse_time(day.isoformat()+'T00:00:00'+self.offset)),
                        end_ns=str(parse_time((day+timedelta(days=1)).isoformat()+'T00:00:00'+self.offset)),
                        initial_book_complete=False, counts={}, chunks=[],
                        sessions={self.session: dict(first_ns=None, last_ns=None, files=[])},
                        warnings=['Live package; reload after recording to see newly published chunks.',
                                  'Received-time date; initial book is partial and resets at each date/session.',
                                  'Non-realtime TOS and invalid events are excluded.',
                                  'Hub buffering is volatile; upstream or handoff losses remain possible.'])
        return dict(manifest=manifest, book=[], l1=None, last_ns=None)

    def flush_package(self, name, through_seq=9223372036854775807):
        started = time.monotonic()
        saved = self.db.execute('SELECT state FROM packages WHERE name=?', (name,)).fetchone()
        state = json.loads(saved[0]) if saved else None
        processed = state.get('processed_seq', 0) if state else 0
        rows = self.db.execute('SELECT seq,event FROM pending WHERE package=? AND seq>? AND seq<=? ORDER BY seq LIMIT ?',
                               (name, processed, through_seq, self.max_events)).fetchall()
        self.timings['read_s'] += time.monotonic()-started
        if not rows:
            return 0
        if state is None:
            state = self.initial_state(json.loads(rows[0][1]))
        manifest = state['manifest']
        counts = Counter(manifest['counts'])
        book = {(v['side'], v['price'], v['mmid']): v['volume'] for v in state['book']}
        chunk = None
        def snapshot():
            return [dict(side=k[0], price=k[1], mmid=k[2], volume=v) for k, v in sorted(book.items())]
        def finish():
            if chunk is None:
                return
            filename = f"chunk_{int(chunk['ordered_events'][0]['event_seq']):020d}.json"
            began = time.monotonic()
            publish(self.root/name/filename, chunk)
            self.timings['json_s'] += time.monotonic()-began
            manifest['chunks'].append(dict(file=filename, session_id=self.session,
                                          start_ns=chunk['start_ns'], last_ns=chunk['last_ns'],
                                          event_count=len(chunk['ordered_events'])))
        for seq, raw in rows:
            event = json.loads(raw)
            ns, feed = event['received_ns'], event['feed']
            try:
                kind, payload = convert_event(event['symbol'], seq, feed, ns, encode(event['fields']))
            except ExcludedTos:
                counts['tos_excluded'] += 1
                continue
            except (ValueError, TypeError, KeyError):
                counts[feed+'_invalid'] += 1
                continue
            # Parallel Hub callbacks may enqueue slightly regressing receive
            # timestamps. Keep event identity/order and expose raw time too.
            ordered_ns = max(ns, state['last_ns'] or ns)
            if ordered_ns != ns:
                payload['original_received_ns'] = str(ns)
                payload['received_ns'] = str(ordered_ns)
                payload['recv_ts_ms'] = ordered_ns//1000000
                if kind == 'tos':
                    payload['ts_ms'] = ordered_ns//1000000
                counts['timestamp_regressions'] += 1
            state['last_ns'] = ordered_ns
            if chunk and ordered_ns-int(chunk['start_ns']) >= self.chunk_ns:
                finish()
                chunk = None
            if chunk is None:
                chunk = dict(schema_version=1, symbol=event['symbol'], session_id=self.session,
                             partial=True, start_ns=str(ordered_ns), initial_book=snapshot(),
                             initial_l1=state['l1'], ordered_events=[])
            payload['session_id'] = self.session
            chunk['ordered_events'].append(dict(feed=kind, **payload))
            chunk['last_ns'] = str(ordered_ns)
            counts[kind+'_exported'] += 1
            info = manifest['sessions'][self.session]
            info['first_ns'] = ns if info['first_ns'] is None else min(ns, info['first_ns'])
            info['last_ns'] = ns if info['last_ns'] is None else max(ns, info['last_ns'])
            if kind == 'l1':
                state['l1'] = dict(state['l1'] or {}, **payload)
            elif kind == 'l2':
                key = (payload['side'], payload['price'], payload['mmid'])
                if payload['volume'] == 0:
                    book.pop(key, None)
                else:
                    book[key] = payload['volume']
        finish()
        manifest['counts'] = dict(counts)
        state['book'] = snapshot()
        # The committed state is authoritative. A crash before commit replays
        # these rows to identical chunk filenames and replaces the manifest.
        began = time.monotonic()
        publish(self.root/name/'manifest.json', manifest)
        self.timings['json_s'] += time.monotonic()-began
        # Durable publication cursor is committed BEFORE sliced cleanup. If a
        # crash leaves already published rows in pending, skip and clean them on
        # recovery instead of publishing/counting them twice.
        state['processed_seq'] = rows[-1][0]
        encoded_state = encode(state)
        began = time.monotonic()
        with self.writes.transaction(background=True), self.db:
            self.db.execute('INSERT OR REPLACE INTO packages VALUES (?,?)', (name, encoded_state))
            self.db.execute("UPDATE metadata SET value=CAST(value AS INTEGER)-? WHERE key='pending_count'", (len(rows),))
        self.timings['checkpoint_s'] += time.monotonic()-began
        return len(rows)

    def pending_count(self):
        return int(self.db.execute("SELECT value FROM metadata WHERE key='pending_count'").fetchone()[0])

    def flush(self, stop=None):
        # Freeze the round. New arrivals wait for the next round rather than
        # causing endless tiny manifests while this round is being published.
        started = time.monotonic()
        self.timings.clear()
        cutoff = self.db.execute('SELECT max(seq) FROM pending').fetchone()[0]
        rows_written = packages = 0
        if cutoff is not None:
            names = self.db.execute('SELECT package FROM pending WHERE seq<=? GROUP BY package ORDER BY min(seq)', (cutoff,)).fetchall()
            self.timings['scan_s'] += time.monotonic()-started
            for (name,) in names:
                wrote_package = False
                while stop is None or not stop.is_set():
                    count = self.flush_package(name, cutoff)
                    if not count:
                        break
                    rows_written += count
                    wrote_package = True
                packages += int(wrote_package)
                if stop is not None and stop.is_set():
                    break
            else:
                # Every package through this cutoff has a durable cursor now.
                # Purge contiguous primary-key ranges instead of random deletes
                # per stock; admission can run between short transactions.
                self.cleanup(cutoff, stop)
        return dict(events=rows_written, packages=packages,
                    elapsed_s=round(time.monotonic()-started, 3), pending=self.pending_count(),
                    timings={k:round(v,3) for k,v in self.timings.items()})

    def close(self):
        self.db.close()


class ReplaySink:
    """Reusable durable queue with a separate JSON publishing connection."""
    def __init__(self, output, hello, offset='+08:00', chunk_seconds=60,
                 max_events=20000, flush_interval=60, max_pending=50000):
        if flush_interval <= 0 or max_pending <= 0:
            raise ValueError('Replay publishing limits must be positive')
        self.recorder = ReplayRecorder(output, hello, offset, chunk_seconds, max_events, recover=False)
        self.stop = threading.Event()
        self.errors = []
        self.closed = False
        def publishing():
            writer = None
            try:
                writer = ReplayRecorder(output, hello, offset, chunk_seconds, max_events, recover=False)
                last_flush = time.monotonic()
                while not self.stop.wait(0.25):
                    pending = writer.pending_count()
                    if pending >= max_pending or time.monotonic()-last_flush >= flush_interval:
                        stats = writer.flush(self.stop)
                        last_flush = time.monotonic()
                        if stats['events']:
                            LOG.info('Replay published: session=%s events=%d packages=%d elapsed=%.3fs pending=%d timings=%s',
                                     writer.session, stats['events'], stats['packages'], stats['elapsed_s'], stats['pending'], stats['timings'])
            except BaseException as exc:
                self.errors.append(exc)
            finally:
                if writer:
                    writer.close()
        self.publisher = threading.Thread(target=publishing, name='ReplayPublisher')
        try:
            self.publisher.start()
        except BaseException:
            self.recorder.close()
            raise

    def check_health(self):
        if self.errors:
            raise RuntimeError(f'Replay publisher failed: {self.errors[0]}; durable queue retained') from self.errors[0]

    def commit_events(self, events):
        self.check_health()
        seq = self.recorder.commit_events(events)
        self.check_health()
        return seq

    def update_metadata(self, message):
        self.check_health()
        self.recorder.update_metadata(message)

    def close(self, flush=False):
        if self.closed:
            return
        self.closed = True
        self.stop.set()
        self.publisher.join()
        try:
            self.check_health()
            if flush:
                LOG.info('Finishing pending replay chunks before exit')
                self.recorder.flush()
        finally:
            self.recorder.close()


class ReplayOutputLock:
    """Shared by standalone recorder and dual-output worker."""
    def __init__(self, output):
        self.root = Path(output).resolve()
        self.handle = None

    def __enter__(self):
        self.root.mkdir(parents=True, exist_ok=True)
        handle = (self.root/'.recorder.lock').open('a+b')
        try:
            if os.name == 'nt':
                import msvcrt
                if handle.seek(0, 2) == 0:
                    handle.write(b'\0')
                    handle.flush()
                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BaseException:
            handle.close()
            raise
        self.handle = handle
        return self

    def __exit__(self, *exc):
        self.handle.close()


def recover_output(output):
    """Recover prior Hub sessions too; caller must hold ReplayOutputLock."""
    for path in sorted((Path(output)/'.recorder').glob('*.sqlite3')):
        with sqlite3.connect(path) as db:
            config = json.loads(db.execute("SELECT value FROM metadata WHERE key='config'").fetchone()[0])
        db.close()
        recorder = ReplayRecorder(output, config['hello'], config['offset'],
                                  config['chunk_seconds'], config['max_events'])
        recorder.close()


class BackgroundRecovery:
    """Recover other sessions after connecting, yielding to the live queue."""
    def __init__(self, output, session, max_live_pending=12500):
        self.output = Path(output)
        self.session = session
        self.max_live_pending = max(1, max_live_pending)
        self.stop = threading.Event()
        self.thread = threading.Thread(target=self._run, name='ReplayHistoryRecovery')

    def start(self):
        self.thread.start()

    def _run(self):
        live = None
        owner = self
        class PriorityGate:
            def is_set(self):
                while not owner.stop.is_set():
                    try:
                        row = live.execute("SELECT value FROM metadata WHERE key='pending_count'").fetchone()
                        if row and int(row[0]) < owner.max_live_pending:
                            return False
                    except sqlite3.Error:
                        pass
                    owner.stop.wait(0.5)
                return True
        try:
            # Give the first live batch time to commit before starting old I/O.
            if self.stop.wait(1):
                return
            active = self.output/'.recorder'/f'{self.session}.sqlite3'
            live = sqlite3.connect(active.resolve().as_uri()+'?mode=ro', uri=True, timeout=0.25)
            gate = PriorityGate()
            for path in sorted((self.output/'.recorder').glob('*.sqlite3')):
                if path.stem == self.session:
                    continue
                if gate.is_set():
                    break
                recorder = None
                try:
                    db = sqlite3.connect(path.resolve().as_uri()+'?mode=ro', uri=True, timeout=0.25)
                    try:
                        row = db.execute("SELECT value FROM metadata WHERE key='config'").fetchone()
                    finally:
                        db.close()
                    config = json.loads(row[0])
                    recorder = ReplayRecorder(self.output, config['hello'], config['offset'],
                                              config['chunk_seconds'], config['max_events'], recover=False)
                    pending = recorder.pending_count()
                    if pending or recorder.db.execute('SELECT 1 FROM pending LIMIT 1').fetchone():
                        LOG.info('Background replay recovery: session=%s pending=%d; live recording has priority',
                                 path.stem, pending)
                        stats = recorder.flush(gate)
                        LOG.info('Background replay recovery: session=%s events=%d pending=%d',
                                 path.stem, stats['events'], stats['pending'])
                except Exception:
                    LOG.exception('Historical replay recovery failed; queue retained: %s', path)
                finally:
                    if recorder:
                        recorder.close()
        except Exception:
            LOG.exception('Cannot start historical replay recovery; live recording continues')
        finally:
            if live:
                live.close()

    def close(self):
        self.stop.set()
        if self.thread.ident is not None:
            self.thread.join()


def consume(sock, output, stop, args):
    hello = receive_frame(sock)
    sink = ReplaySink(output, hello, args.timezone, args.chunk_seconds,
                      args.max_events, args.flush_interval, args.max_pending)
    recovery = BackgroundRecovery(output, hello['session_id'], args.max_pending//4)
    try:
        send_frame(sock, dict(type='ready', version=1))
        recovery.start()
        while not stop.is_set():
            sink.check_health()
            message = receive_frame(sock)
            kind = message['type']
            if kind == 'events':
                seq = sink.commit_events(message['events'])
                send_frame(sock, dict(type='ack', session_id=hello['session_id'], seq=seq))
            elif kind in ('metadata', 'heartbeat'):
                sink.update_metadata(message)
                if kind == 'heartbeat':
                    send_frame(sock, dict(type='alive'))
            else:
                raise ValueError('Unknown IPC message')
    finally:
        recovery.close()
        sink.close(flush=stop.is_set())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, default=Path(__file__).resolve().parent/'ReplayDATA')
    parser.add_argument('--port', type=int, default=18786)
    parser.add_argument('--timezone', default='+08:00')
    parser.add_argument('--chunk-seconds', type=int, default=60)
    parser.add_argument('--max-events', type=int, default=20000)
    parser.add_argument('--max-pending', type=int, default=50000)
    parser.add_argument('--flush-interval', type=float, default=60)
    parser.add_argument('--recover-only', action='store_true', help='Publish durable pending events without connecting to Hub')
    args = parser.parse_args()
    if (not 1 <= args.port <= 65535 or min(args.chunk_seconds, args.max_events, args.max_pending, args.flush_interval) <= 0
            or not re.fullmatch(r'[+-](?:0\d|1[0-4]):[0-5]\d', args.timezone)):
        parser.error('Invalid port, timezone or limits')
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    with ReplayOutputLock(args.output):
        if args.recover_only:
            recover_output(args.output)
            return
        stop = threading.Event()
        signal.signal(signal.SIGINT, lambda *_: stop.set())
        signal.signal(signal.SIGTERM, lambda *_: stop.set())
        LOG.info('Waiting for Hub on 127.0.0.1:%d; output=%s', args.port, args.output.resolve())
        while not stop.is_set():
            try:
                with socket.create_connection(('127.0.0.1', args.port), timeout=5) as sock:
                    sock.settimeout(20)
                    LOG.info('Connected to Hub recording bridge')
                    consume(sock, args.output, stop, args)
            except (OSError, EOFError, ValueError, KeyError, sqlite3.Error, RuntimeError):
                LOG.exception('Recording interrupted; durable queue retained; retrying')
                stop.wait(1)


if __name__ == '__main__':
    main()
