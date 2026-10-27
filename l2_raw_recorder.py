"""Asynchronous JSONL recorder for decoded PPro8 L1/L2/TOS message lines.

Preserves each received line (including malformed numeric fields), without
deduplication. Dates/hours use UTC+08:00; timestamps use UTC. This records
received text, not the original UDP bytes or packets lost before reception.
"""
from collections import OrderedDict
from contextlib import ExitStack
from datetime import datetime, timezone, timedelta
import json
import logging
import os
from pathlib import Path
import queue
import threading
import time
import uuid
import zlib
from callback_diagnostics import measured, stage, timed_lock


LOCAL = timezone(timedelta(hours=8))
LOG = logging.getLogger(__name__)


class L2RawRecorder:
    def __init__(self, output, symbols, queue_size=10000, flush_interval=0.5,
                 max_open_files=32, feeds=('l2',), shards=0, batch_size=2048):
        if queue_size < 1 or flush_interval <= 0 or max_open_files < 1 or shards < 0 or batch_size < 1:
            raise ValueError('Recorder limits must be positive')
        self.batch_size = batch_size
        self.inflight = 0
        self.writer_stats = dict(batches=0, serialize_ms=0.0, write_ms=0.0, fsync_ms=0.0, fsync_count=0)
        self.shards = shards
        self.feeds = set(feeds)
        if not self.feeds or not self.feeds <= {'l1', 'l2', 'tos'}:
            raise ValueError('Unsupported recording feeds')
        self.coverage = {}
        self._stats_lock = threading.Lock()
        self.started_at = datetime.now(timezone.utc).isoformat()
        self.symbols = {s.upper() for s in symbols}
        # PPro8 symbols can contain internal spaces (e.g. 'GGI U.BL').
        # Keep path separators and Windows-ambiguous trailing dots/spaces out.
        invalid = sorted(s for s in self.symbols if not s or s != s.strip()
                         or s.endswith('.') or any(c not in
                         'ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._+- ' for c in s))
        if not self.symbols or invalid:
            raise ValueError(f'Invalid recording symbols: {invalid!r}; specify a nonempty symbol list')
        self.output = Path(output).resolve()
        self.output.mkdir(parents=True, exist_ok=True)
        self.session_id = uuid.uuid4().hex
        self.flush_interval = flush_interval
        self.max_open_files = max_open_files
        self._queue = queue.Queue(maxsize=queue_size)
        # No global producer lock around timestamp conversion or queue waiting.
        self._lock = threading.Lock()  # sequence allocation only
        self._next_sequence = 0
        self._producer_locks = [threading.Lock() for _ in range(256)]
        self._closed = False
        self._error = None
        self.accepted = 0
        self.written = 0
        self._thread = threading.Thread(target=self._run, name='L2RawWriter', daemon=True)
        self._thread.start()

    @measured('record_total')
    def record(self, symbol, raw, fields, received_ns=None, feed='l2'):
        symbol = symbol.upper()
        if symbol not in self.symbols or feed not in self.feeds:
            return False
        received_ns = time.time_ns() if received_ns is None else received_ns
        stamp = datetime.fromtimestamp(received_ns / 1e9, timezone.utc)
        local = stamp.astimezone(LOCAL)
        day, hour = local.strftime('%Y-%m-%d'), local.strftime('%H')
        record = dict(schema_version=1, type=feed + '_raw', symbol=symbol,
                      session_id=self.session_id, received_ns=received_ns,
                      received_at=stamp.isoformat(), fields=dict(fields), raw=raw)
        producer_lock = self._producer_locks[zlib.crc32(symbol.encode()) % len(self._producer_locks)]
        # Preserve enqueue order for the same symbol without serializing every port.
        with timed_lock(producer_lock, 'record_lock_wait'):
            if self._closed:
                return False
            self.check_health()
            with timed_lock(self._lock, 'record_sequence_wait'):
                self._next_sequence += 1
                record['event_seq'] = self._next_sequence
            item = (day, symbol, hour, feed, record)
            while True:
                self.check_health()
                try:
                    with stage('record_queue_wait'):
                        self._queue.put(item, timeout=0.1)
                    break
                except queue.Full:
                    continue
            with timed_lock(self._stats_lock, 'record_stats_wait'):
                self.accepted += 1
                key = (day, symbol, feed)
                stats = self.coverage.setdefault(key, dict(accepted=0, written=0, first_received_ns=received_ns, last_received_ns=received_ns))
                stats['accepted'] += 1
                stats['first_received_ns'] = min(stats['first_received_ns'], received_ns)
                stats['last_received_ns'] = max(stats['last_received_ns'], received_ns)
            return True

    def check_health(self):
        if self._error is not None:
            raise RuntimeError('L2 raw recording failed; see log') from self._error

    def close(self):
        with ExitStack() as stack:
            for lock in self._producer_locks:
                stack.enter_context(lock)
            self._closed = True
        self._thread.join()
        self.check_health()
        LOG.info('L2 raw recorder closed: accepted=%d written=%d', self.accepted, self.written)

    def write_coverage(self, subscriptions=(), transport=None):
        """Session report: reception evidence, not proof of upstream completeness."""
        with self._stats_lock:
            days = sorted({key[0] for key in self.coverage} | {datetime.now(LOCAL).date().isoformat()})
            rows = {key: dict(value) for key, value in self.coverage.items()}
        configured = {(s['symbol'].upper(), s['feedtype'].lower()): s for s in subscriptions}
        for day in days:
            symbols = {}
            for symbol in sorted(self.symbols):
                symbols[symbol] = {}
                for feed in sorted(self.feeds):
                    stat = rows.get((day, symbol, feed), dict(accepted=0, written=0, first_received_ns=None, last_received_ns=None))
                    sub = configured.get((symbol, feed), {})
                    symbols[symbol][feed] = dict(stat, configured=bool(sub.get('output')), subscription_error=sub.get('error'), status='received' if stat['accepted'] else ('configured_no_messages' if sub.get('output') else 'not_configured'))
            summary = {feed: dict(symbols_expected=len(self.symbols),
                                  symbols_received=sum(v[feed]['accepted'] > 0 for v in symbols.values()),
                                  symbols_configured=sum(v[feed]['configured'] for v in symbols.values()),
                                  accepted=sum(v[feed]['accepted'] for v in symbols.values()),
                                  written=sum(v[feed]['written'] for v in symbols.values())) for feed in sorted(self.feeds)}
            report = dict(schema_version=1, session_id=self.session_id, started_at=self.started_at,
                          updated_at=datetime.now(timezone.utc).isoformat(), date=day, date_timezone='UTC+08:00',
                          storage=dict(layout='sharded' if self.shards else 'per_symbol', shards=self.shards, batch_size=self.batch_size, flush_interval_seconds=self.flush_interval),
                          writer=dict(self.writer_stats, inflight=self.inflight),
                          transport=transport or {},
                          state='error' if self._error else ('closed' if self._closed else 'recording'),
                          error=str(self._error) if self._error else None, queue_depth=self._queue.qsize(),
                          meaning='Reception coverage only; no messages does not prove a gap. Written is not fsynced. Initial full book and upstream completeness are not guaranteed.', summary=summary, symbols=symbols)
            folder = self.output / day
            folder.mkdir(parents=True, exist_ok=True)
            path = folder / f'coverage_{self.session_id}.json'
            temp = path.with_suffix('.tmp')
            with temp.open('w', encoding='utf-8') as handle:
                json.dump(report, handle, ensure_ascii=False, separators=(',', ':'))
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temp, path)

    def _run(self):
        files = OrderedDict()
        dirty = set()

        def sync(handle):
            started = time.perf_counter()
            handle.flush()
            os.fsync(handle.fileno())
            self.writer_stats['fsync_ms'] += (time.perf_counter() - started) * 1000
            self.writer_stats['fsync_count'] += 1

        try:
            last_sync = time.monotonic()
            while not self._closed or not self._queue.empty():
                batch = []
                try:
                    batch.append(self._queue.get(timeout=0.1))
                except queue.Empty:
                    pass
                if batch:
                    for _ in range(self.batch_size - 1):
                        try:
                            batch.append(self._queue.get_nowait())
                        except queue.Empty:
                            break
                    self.inflight = len(batch)
                    started = time.perf_counter()
                    groups = OrderedDict()
                    for day, symbol, hour, feed, record in batch:
                        partition = f'{zlib.crc32(symbol.encode()) % self.shards:03d}' if self.shards else symbol
                        key = (day, partition, hour, feed)
                        payload, counts = groups.setdefault(key, (bytearray(), {}))
                        payload.extend((json.dumps(record, ensure_ascii=False, separators=(',', ':')) + '\n').encode('utf-8'))
                        count, first, last = counts.get(symbol, (0, record['received_ns'], record['received_ns']))
                        counts[symbol] = (count + 1, min(first, record['received_ns']), max(last, record['received_ns']))
                    self.writer_stats['serialize_ms'] += (time.perf_counter() - started) * 1000
                    for key, (payload, counts) in groups.items():
                        day, partition, hour, feed = key
                        if key not in files:
                            if len(files) >= self.max_open_files:
                                old_key, old = files.popitem(last=False)
                                dirty.discard(old_key)
                                try:
                                    sync(old)
                                finally:
                                    old.close()
                            folder = self.output / day / ('_shards' if self.shards else partition)
                            folder.mkdir(parents=True, exist_ok=True)
                            suffix = f'_part{partition}' if self.shards else ''
                            files[key] = (folder / f'{feed}_raw_{hour}{suffix}_{self.session_id}.jsonl').open('ab')
                        files.move_to_end(key)
                        started = time.perf_counter()
                        files[key].write(payload)
                        self.writer_stats['write_ms'] += (time.perf_counter() - started) * 1000
                        dirty.add(key)
                        count = sum(value[0] for value in counts.values())
                        with self._stats_lock:
                            self.written += count
                            for symbol, (n, first, last) in counts.items():
                                stats = self.coverage.setdefault((day, symbol, feed), dict(accepted=0, written=0, first_received_ns=first, last_received_ns=last))
                                stats['written'] += n
                        self.inflight -= count
                    self.writer_stats['batches'] += 1
                if time.monotonic() - last_sync >= self.flush_interval:
                    for key in dirty:
                        sync(files[key])
                    dirty.clear()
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
