"""Asynchronous JSONL recorder for decoded PPro8 L2 message lines.

Preserves each received line (including malformed numeric fields), without
deduplication. Dates/hours use UTC+08:00; timestamps use UTC. This records
received text, not the original UDP bytes or packets lost before reception.
"""
from collections import OrderedDict
from datetime import datetime, timezone, timedelta
import json
import logging
import os
from pathlib import Path
import queue
import threading
import time
import uuid


LOCAL = timezone(timedelta(hours=8))
LOG = logging.getLogger(__name__)


class L2RawRecorder:
    def __init__(self, output, symbols, queue_size=10000, flush_interval=0.5,
                 max_open_files=32):
        if queue_size < 1 or flush_interval <= 0 or max_open_files < 1:
            raise ValueError('Recorder limits must be positive')
        self.symbols = {s.upper() for s in symbols}
        if not self.symbols or any(not s or any(c not in
                'ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._+-' for c in s)
                for s in self.symbols):
            raise ValueError('Specify valid L2 recording symbols')
        self.output = Path(output).resolve()
        self.output.mkdir(parents=True, exist_ok=True)
        self.session_id = uuid.uuid4().hex
        self.flush_interval = flush_interval
        self.max_open_files = max_open_files
        self._queue = queue.Queue(maxsize=queue_size)
        self._lock = threading.Lock()
        self._closed = False
        self._error = None
        self.accepted = 0
        self.written = 0
        self._thread = threading.Thread(target=self._run, name='L2RawWriter', daemon=True)
        self._thread.start()

    def record(self, symbol, raw, fields, received_ns=None):
        if symbol.upper() not in self.symbols:
            return False
        with self._lock:
            if self._closed:
                return False
            self.check_health()
            received_ns = time.time_ns() if received_ns is None else received_ns
            stamp = datetime.fromtimestamp(received_ns / 1e9, timezone.utc)
            local = stamp.astimezone(LOCAL)
            record = dict(schema_version=1, type='l2_raw', symbol=symbol.upper(),
                          session_id=self.session_id, event_seq=self.accepted + 1,
                          received_ns=received_ns, received_at=stamp.isoformat(),
                          fields=dict(fields), raw=raw)
            item = (local.strftime('%Y-%m-%d'), symbol.upper(), local.strftime('%H'), record)
            # Backpressure rather than silently dropping received messages.
            while True:
                self.check_health()
                try:
                    self._queue.put(item, timeout=0.1)
                    break
                except queue.Full:
                    continue
            self.accepted += 1
            return True

    def check_health(self):
        if self._error is not None:
            raise RuntimeError('L2 raw recording failed; see log') from self._error

    def close(self):
        with self._lock:
            self._closed = True
        self._thread.join()
        self.check_health()
        LOG.info('L2 raw recorder closed: accepted=%d written=%d', self.accepted, self.written)

    def _run(self):
        files = OrderedDict()

        def sync(handle):
            handle.flush()
            os.fsync(handle.fileno())

        try:
            last_sync = time.monotonic()
            while not self._closed or not self._queue.empty():
                try:
                    day, symbol, hour, record = self._queue.get(timeout=0.1)
                except queue.Empty:
                    record = None
                if record is not None:
                    key = (day, symbol, hour)
                    if key not in files:
                        if len(files) >= self.max_open_files:
                            _, old = files.popitem(last=False)
                            try:
                                sync(old)
                            finally:
                                old.close()
                        folder = self.output / day / symbol
                        folder.mkdir(parents=True, exist_ok=True)
                        files[key] = (folder / f'l2_raw_{hour}_{self.session_id}.jsonl').open('ab')
                    files.move_to_end(key)
                    files[key].write((json.dumps(record, ensure_ascii=False,
                                                separators=(',', ':')) + '\n').encode('utf-8'))
                    self.written += 1
                if time.monotonic() - last_sync >= self.flush_interval:
                    for handle in files.values():
                        sync(handle)
                    last_sync = time.monotonic()
            for handle in files.values():
                sync(handle)
        except Exception as exc:
            self._error = exc
            LOG.exception('L2 RAW RECORDING FAILED: accepted=%d written=%d; queued data may be unsaved',
                          self.accepted, self.written)
        finally:
            for handle in files.values():
                try:
                    handle.close()
                except Exception as exc:
                    self._error = self._error or exc
                    LOG.exception('L2 raw file close failed')
