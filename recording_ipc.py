"""Local recording handoff. Hub owns subscriptions; only the worker owns archives.

ACK means a SQLite FULL-synchronous transaction committed. Hub buffering is
bounded and volatile: no claim of recovery across Hub crashes or long outages.
"""
from collections import deque
from datetime import datetime, timezone
import json
import logging
import queue
from pathlib import Path
import socket
import struct
import tempfile
import threading
import time
import uuid
from callback_diagnostics import current_port, measured, timed_lock

LOG = logging.getLogger(__name__)
MAX_FRAME = 64 * 1024 * 1024


def send_frame(sock, message):
    payload = json.dumps(message, ensure_ascii=False, separators=(',', ':')).encode('utf-8')
    if len(payload) > MAX_FRAME:
        raise ValueError('Recording IPC frame exceeds limit')
    sock.sendall(struct.pack('!I', len(payload)) + payload)


def receive_frame(sock, timeout=None, stop=None):
    deadline = time.monotonic()+timeout if timeout is not None else None
    def exact(size):
        chunks = bytearray()
        while len(chunks) < size:
            if stop is not None and stop.is_set():
                raise EOFError('Recording bridge stopping')
            try:
                chunk = sock.recv(size - len(chunks))
            except socket.timeout:
                if deadline is None or time.monotonic() >= deadline:
                    raise
                continue
            if not chunk:
                raise EOFError('Recording connection closed')
            chunks.extend(chunk)
        return bytes(chunks)
    old_timeout = sock.gettimeout()
    if deadline is not None:
        sock.settimeout(min(0.25, timeout))
    try:
        size = struct.unpack('!I', exact(4))[0]
        if not 0 < size <= MAX_FRAME:
            raise ValueError('Invalid recording IPC frame size')
        return json.loads(exact(size))
    finally:
        if deadline is not None:
            sock.settimeout(old_timeout)


def atomic_json(path, data):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = None
    try:
        with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8',
                                         dir=path.parent, prefix=path.name + '.',
                                         suffix='.tmp', delete=False) as handle:
            temp = Path(handle.name)
            json.dump(data, handle, ensure_ascii=False, separators=(',', ':'))
            # Status is replaceable telemetry, not the durability boundary.
        # Windows readers/scanners may briefly prevent replacing an open file.
        # Bound retries, and propagate unrelated errors immediately.
        for attempt in range(7):
            try:
                temp.replace(path)
                break
            except OSError as exc:
                if getattr(exc, 'winerror', None) not in (5, 32, 33) or attempt == 6:
                    raise
                time.sleep(min(0.025 * 2 ** attempt, 0.2))
    finally:
        if temp is not None:
            try:
                temp.unlink(missing_ok=True)
            except OSError:
                LOG.warning('Cannot remove temporary status file %s', temp, exc_info=True)


class RecordingBridge:
    def __init__(self, output, symbols, feeds=('l2', 'tos'), port=18786,
                 capacity=100000, max_bytes=128 * 1024 * 1024, batch_size=2048,
                 drain_timeout=10, ack_timeout=30):
        if capacity < 1 or max_bytes < 1 or batch_size < 1 or drain_timeout < 0 or ack_timeout <= 0:
            raise ValueError('Invalid recording bridge limits')
        self.symbols = {s.upper() for s in symbols}
        self.feeds = set(feeds)
        if not self.symbols or not self.feeds or not self.feeds <= {'l1', 'l2', 'tos'}:
            raise ValueError('Invalid recording bridge symbols or feeds')
        self.session_id = uuid.uuid4().hex
        self.started_at = datetime.now(timezone.utc).isoformat()
        self.output = Path(output).resolve()
        self.capacity, self.max_bytes = capacity, max_bytes
        self.batch_size, self.drain_timeout = batch_size, drain_timeout
        self.ack_timeout = ack_timeout
        self._connection = None
        self._condition = threading.Condition()
        self._pending = deque()
        # C-level SimpleQueue operations reserve shared capacity without taking
        # the sender's Python lock. Per-port admission locks never touch I/O.
        self._ingress = queue.SimpleQueue()
        self._slots = queue.SimpleQueue()
        for _ in range(capacity):
            self._slots.put(None)
        self._quantum = min(1024, max_bytes)
        self._credits = queue.SimpleQueue()
        for _ in range(max_bytes // self._quantum):
            self._credits.put(None)
        self._lanes = [(threading.Lock(), [0, None, None]) for _ in range(32)]
        self._wake = threading.Event()
        self._bytes = self._sequence = self.accepted = self.dropped = self.acked = 0
        self._gaps = deque(maxlen=1000)
        self._closed = False
        self._stop = threading.Event()
        self._error = None
        self._connected = False
        self._last_ack_at = None
        self._last_disconnect = None
        self._metadata = dict(subscriptions=[], transport={})
        self._listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            # Deliberately loopback-only. One active recording client per Hub.
            self._listener.bind(('127.0.0.1', port))
            self._listener.listen(1)
            self._listener.settimeout(0.2)
        except BaseException:
            self._listener.close()
            raise
        self.port = self._listener.getsockname()[1]
        self._thread = threading.Thread(target=self._run, name='RecordingIPC', daemon=True)
        self._thread.start()

    @measured('record_total')
    def record(self, symbol, raw, fields, received_ns=None, feed='l2'):
        symbol = symbol.upper()
        if symbol not in self.symbols or feed not in self.feeds:
            return False
        # Do not encode JSON or touch files on a market callback thread.
        size = len(raw) * 12 + 512  # conservative UTF-8 + fields/protocol budget
        received_ns = time.time_ns() if received_ns is None else received_ns
        # Copy caller-owned data before entering the shared admission lock.
        event = dict(symbol=symbol, feed=feed, source_port=current_port(),
                     received_ns=received_ns, raw=raw, fields=dict(fields))
        port = event['source_port']
        lane, drops = self._lanes[(port if port is not None else threading.get_ident() >> 4) % len(self._lanes)]
        with timed_lock(lane, 'record_ipc_lock_wait'):
            if self._closed:
                return False
            needed = (size + self._quantum - 1) // self._quantum
            reserved = 0
            slot = False
            try:
                if size > self.max_bytes:
                    raise queue.Empty
                self._slots.get_nowait()
                slot = True
                for _ in range(needed):
                    self._credits.get_nowait()
                    reserved += 1
            except queue.Empty:
                for _ in range(reserved):
                    self._credits.put(None)
                if slot:
                    self._slots.put(None)
                drops[0] += 1
                drops[1] = received_ns if drops[1] is None else min(drops[1], received_ns)
                drops[2] = received_ns if drops[2] is None else max(drops[2], received_ns)
                return False
            self._ingress.put((needed * self._quantum, event))
            # No notify/Condition lock on the callback path. Sender polls at a
            # short bounded interval while idle; active traffic needs no wakeup.
            return True

    def _collect(self):
        """Sender assigns sequence IDs in handoff order, not callback order.

        Caller holds _condition. Callback threads never acquire this lock.
        Slots/byte credits remain reserved through reconnect until durable ACK.
        """
        for _ in range(self._ingress.qsize()):
            try:
                size, event = self._ingress.get_nowait()
            except queue.Empty:
                break
            self._sequence += 1
            event['event_seq'] = self._sequence
            self._pending.append((size, event))
            self._bytes += size
            self.accepted += 1
        for lane, drops in self._lanes:
            with lane:
                count, first, last = drops
                drops[:] = [0, None, None]
            if count:
                self._gaps.append(dict(first_seq=self._sequence+1,
                    last_seq=self._sequence+count, reason='handoff_buffer_full',
                    first_received_ns=first, last_received_ns=last))
                self._sequence += count
                self.dropped += count

    def snapshot(self):
        with self._condition:
            self._collect()
            return dict(session_id=self.session_id, started_at=self.started_at,
                        updated_at=datetime.now(timezone.utc).isoformat(),
                        state='error' if self._error else ('closed' if self._closed else 'recording'),
                        connected=self._connected, ipc_port=self.port,
                        accepted=self.accepted, acked=self.acked, dropped=self.dropped,
                        queue_depth=len(self._pending), buffer_bytes=self._bytes,
                        capacity=self.capacity, max_bytes=self.max_bytes,
                        last_ack_at=self._last_ack_at, last_disconnect=self._last_disconnect,
                        last_seq=self._sequence,
                        gap_ranges=[dict(g) for g in self._gaps],
                        gap_ranges_limit=1000, sequence_basis='handoff_order',
                        buffer_accounting_quantum=self._quantum,
                        meaning='Volatile Hub handoff. ACK is durable commit; buffer overflow drops explicitly. Hub exit can lose unacknowledged events.')

    def write_coverage(self, subscriptions=(), transport=None):
        # Preserve the recorder API used by Hub. Never copy a huge list under
        # the callback lock; the sender handles serialization independently.
        self._metadata = dict(subscriptions=subscriptions, transport=transport or {})
        state = self.snapshot()
        self._write_status(state)
        if state['dropped']:
            LOG.warning('Recording handoff overflow: dropped=%d pending=%d; archive has gaps',
                        state['dropped'], state['queue_depth'])

    def _write_status(self, state):
        try:
            atomic_json(self.output / 'hub_recording_status.json', state)
        except OSError:
            # A telemetry disk failure must not stop subscriptions. The actual
            # archive lives in the worker; its failed commits are never ACKed.
            LOG.exception('Cannot write Hub recording status; subscriptions remain running')

    def check_health(self):
        if self._error:
            raise RuntimeError('Recording IPC server failed') from self._error

    def _serve(self, conn):
        conn.settimeout(self.ack_timeout)
        send_frame(conn, dict(type='hello', version=1, session_id=self.session_id,
                              started_at=self.started_at, symbols=sorted(self.symbols),
                              feeds=sorted(self.feeds)))
        if receive_frame(conn, self.ack_timeout, self._stop) != {'type': 'ready', 'version': 1}:
            raise ValueError('Unsupported recording client')
        with self._condition:
            self._connected = True
        last_meta = float('-inf')
        while not self._stop.is_set():
            if time.monotonic() - last_meta >= 10:
                send_frame(conn, dict(type='metadata', bridge=self.snapshot(), **self._metadata))
                last_meta = time.monotonic()
            with self._condition:
                self._collect()
                batch = []
                estimate = 0
                for size, event in self._pending:
                    if batch and (len(batch) >= self.batch_size or estimate + size > 4 * 1024 * 1024):
                        break
                    batch.append(event)
                    estimate += size
            if not batch:
                send_frame(conn, dict(type='heartbeat', bridge=self.snapshot()))
                if receive_frame(conn, self.ack_timeout, self._stop) != {'type': 'alive'}:
                    raise ValueError('Invalid heartbeat response')
                with self._condition:
                    self._wake.wait(timeout=0.01)
                continue
            send_frame(conn, dict(type='events', events=batch))
            ack = receive_frame(conn, self.ack_timeout, self._stop)
            if ack != dict(type='ack', session_id=self.session_id, seq=batch[-1]['event_seq']):
                raise ValueError('Invalid durable ACK')
            with self._condition:
                # Nothing is removed before the exact batch ACK arrives.
                while self._pending and self._pending[0][1]['event_seq'] <= ack['seq']:
                    size, _ = self._pending.popleft()
                    self._bytes -= size
                    self._slots.put(None)
                    for _ in range(size // self._quantum):
                        self._credits.put(None)
                    self.acked += 1
                self._last_ack_at = datetime.now(timezone.utc).isoformat()
                self._condition.notify_all()

    def _run(self):
        try:
            while not self._stop.is_set():
                try:
                    conn, _ = self._listener.accept()
                except socket.timeout:
                    continue
                with conn:
                    self._connection = conn
                    try:
                        self._serve(conn)
                    except (OSError, EOFError, ValueError, KeyError) as exc:
                        self._last_disconnect = str(exc)
                        LOG.info('Recording worker disconnected; retaining unacknowledged events: %s', exc)
                    finally:
                        self._connection = None
                        with self._condition:
                            self._connected = False
        except BaseException as exc:
            self._error = exc
            LOG.exception('Recording IPC server failed')
        finally:
            self._listener.close()

    def close(self):
        deadline = time.monotonic() + self.drain_timeout
        self._closed = True
        # Wait for each independent admission section; later callbacks observe
        # closed. No accepted ingress can appear after this barrier.
        for lane, _ in self._lanes:
            with lane:
                pass
        with self._condition:
            self._collect()
            while self._pending and time.monotonic() < deadline:
                self._condition.wait(timeout=min(0.1, max(0, deadline-time.monotonic())))
        self._stop.set()
        self._wake.set()
        connection = self._connection
        if connection is not None:
            try:
                connection.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        self._thread.join(timeout=6)
        state = self.snapshot()
        self._write_status(state)
        if state['queue_depth']:
            LOG.error('Hub closing with %d unacknowledged events; volatile buffer will not survive exit', state['queue_depth'])
        self.check_health()
