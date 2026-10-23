"""Per-consumer callback timing; totals are cumulative milliseconds, not latency percentiles."""
from contextlib import contextmanager
from functools import wraps
import threading
import time

_local = threading.local()


def begin(port=None):
    _local.port = port
    _local.stages = {}
    return time.perf_counter()


def current_port():
    return getattr(_local, 'port', None)


def add(name, seconds):
    stages = getattr(_local, 'stages', None)
    if stages is not None:
        stages[name] = stages.get(name, 0.0) + seconds * 1000


@contextmanager
def stage(name):
    start = time.perf_counter()
    try:
        yield
    finally:
        add(name, time.perf_counter() - start)


@contextmanager
def timed_lock(lock, name):
    start = time.perf_counter()
    lock.acquire()
    add(name, time.perf_counter() - start)
    try:
        yield
    finally:
        lock.release()


def measured(name):
    def decorate(fn):
        @wraps(fn)
        def call(*args, **kwargs):
            with stage(name):
                return fn(*args, **kwargs)
        return call
    return decorate


def finish(stats, start, failed=False):
    elapsed = (time.perf_counter() - start) * 1000
    values = getattr(_local, 'stages', {})
    _local.stages = None
    _local.port = None
    stats['callback_count'] = stats.get('callback_count', 0) + 1
    stats['callback_errors'] = stats.get('callback_errors', 0) + int(failed)
    stats['callback_total_ms'] = stats.get('callback_total_ms', 0.0) + elapsed
    stats['callback_max_ms'] = max(stats.get('callback_max_ms', 0.0), elapsed)
    # Immutable replacement lets reporting copy these maps without mutation races.
    totals = dict(stats.get('stage_total_ms', {}))
    maxima = dict(stats.get('stage_max_ms', {}))
    for name, value in values.items():
        totals[name] = totals.get(name, 0.0) + value
        maxima[name] = max(maxima.get(name, 0.0), value)
    stats['stage_total_ms'], stats['stage_max_ms'] = totals, maxima
