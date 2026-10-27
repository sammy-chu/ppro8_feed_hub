"""Local recording handoff. Hub owns subscriptions; only the worker owns archives.

ACK means a SQLite FULL-synchronous transaction committed. Hub buffering is
bounded and volatile: no claim of recovery across Hub crashes or long outages.
"""
from collections import deque
from datetime import datetime, timezone
import json
import logging
from pathlib import Path
import socket
import struct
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


def receive_frame(sock):
    def exact(size):
        chunks = bytearray()
        while len(chunks) < size:
            chunk = sock.recv(size - len(chunks))
            if not chunk:
                raise EOFError('Recording connection closed')
            chunks.extend(chunk)
        return bytes(chunks)
    size = struct.unpack('!I', exact(4))[0]
    if not 0 < size <= MAX_FRAME:
        raise ValueError('Invalid recording IPC frame size')
    return json.loads(exact(size))


def atomic_json(path, data):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix('.tmp')
    with temp.open('w', encoding='utf-8') as handle:
        json.dump(data, handle, ensure_ascii=False, separators=(',', ':'))
        handle.flush()
        # Status is replaceable telemetry, not the durability boundary.
    temp.replace(path)


class RecordingBridge:
    def __init__(self, output, symbols, feeds=('l2', 'tos'), port=18786,
                 capacity=100000, max_bytes=128 * 1024 * 1024, batch_size=512,
                 drain_timeout=10):
        if capacity < 1 or max_bytes < 1 or batch_size < 1 or drain_timeout < 0:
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
        self._condition = threading.Condition()
        self._pending = deque()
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
        with timed_lock(self._condition, 'record_ipc_lock_wait'):
            if self._closed:
                return False
            self._sequence += 1
            seq = self._sequence
            if len(self._pending) >= self.capacity or self._bytes + size > self.max_bytes:
                self.dropped += 1
                if self._gaps and self._gaps[-1]['last_seq'] == seq - 1:
                    self._gaps[-1]['last_seq'] = seq
                    self._gaps[-1]['last_received_ns'] = received_ns
                else:
                    self._gaps.append(dict(first_seq=seq, last_seq=seq,
                                           reason='handoff_buffer_full',
                                           first_received_ns=received_ns, last_received_ns=received_ns))
                return False
            event = dict(event_seq=seq, symbol=symbol, feed=feed, source_port=current_port(),
                         received_ns=received_ns, raw=raw, fields=dict(fields))
            self._pending.append((size, event))
            self._bytes += size
            self.accepted += 1
            self._condition.notify_all()
            return True

    def snapshot(self):
        with self._condition:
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
                        gap_ranges_limit=1000,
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
        conn.settimeout(5)
        send_frame(conn, dict(type='hello', version=1, session_id=self.session_id,
                              started_at=self.started_at, symbols=sorted(self.symbols),
                              feeds=sorted(self.feeds)))
        if receive_frame(conn) != {'type': 'ready', 'version': 1}:
            raise ValueError('Unsupported recording client')
        with self._condition:
            self._connected = True
        last_meta = float('-inf')
        while not self._stop.is_set():
            if time.monotonic() - last_meta >= 10:
                send_frame(conn, dict(type='metadata', bridge=self.snapshot(), **self._metadata))
                last_meta = time.monotonic()
            with self._condition:
                batch = []
                estimate = 0
                for size, event in self._pending:
                    if batch and (len(batch) >= self.batch_size or estimate + size > 4 * 1024 * 1024):
                        break
                    batch.append(event)
                    estimate += size
            if not batch:
                send_frame(conn, dict(type='heartbeat', bridge=self.snapshot()))
                if receive_frame(conn) != {'type': 'alive'}:
                    raise ValueError('Invalid heartbeat response')
                with self._condition:
                    self._condition.wait(timeout=0.2)
                continue
            send_frame(conn, dict(type='events', events=batch))
            ack = receive_frame(conn)
            if ack != dict(type='ack', session_id=self.session_id, seq=batch[-1]['event_seq']):
                raise ValueError('Invalid durable ACK')
            with self._condition:
                # Nothing is removed before the exact batch ACK arrives.
                while self._pending and self._pending[0][1]['event_seq'] <= ack['seq']:
                    size, _ = self._pending.popleft()
                    self._bytes -= size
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
                    try:
                        self._serve(conn)
                    except (OSError, EOFError, ValueError, KeyError) as exc:
                        self._last_disconnect = str(exc)
                        LOG.info('Recording worker disconnected; retaining unacknowledged events: %s', exc)
                    finally:
                        with self._condition:
                            self._connected = False
        except BaseException as exc:
            self._error = exc
            LOG.exception('Recording IPC server failed')
        finally:
            self._listener.close()

    def close(self):
        deadline = time.monotonic() + self.drain_timeout
        with self._condition:
            self._closed = True
            while self._pending and time.monotonic() < deadline:
                self._condition.wait(timeout=min(0.1, max(0, deadline-time.monotonic())))
        self._stop.set()
        self._thread.join(timeout=6)
        state = self.snapshot()
        self._write_status(state)
        if state['queue_depth']:
            LOG.error('Hub closing with %d unacknowledged events; volatile buffer will not survive exit', state['queue_depth'])
        self.check_health()
