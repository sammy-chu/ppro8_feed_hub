"""Thread-safe admission and telemetry for actual PProApi HTTP attempts."""
from collections import Counter, deque
import json
import math
from pathlib import Path
import threading
import time
from urllib.parse import urlparse, parse_qs
import xml.etree.ElementTree as ET


class RequestDeferred(Exception):
    """Admission cancelled or a nonessential snapshot skipped; never retry immediately."""


class RequestControl:
    def __init__(self, stop, control_path=None, subscription_rate=10, snapshot_rate=10,
                 total_rate=20, soft=500, hard=1000, resume=200, stale_after=60,
                 probe_interval=30, clock=time.monotonic, wall=time.time):
        if not all(math.isfinite(v) and v > 0 for v in
                   (subscription_rate, snapshot_rate, total_rate, stale_after, probe_interval)):
            raise ValueError('Request rates and timeouts must be positive and finite')
        if not 0 <= resume < soft < hard:
            raise ValueError('Require 0 <= resume < soft < hard')
        self.stop, self.path = stop, Path(control_path) if control_path else None
        self.sub_rate, self.lv1_rate, self.total_rate = subscription_rate, snapshot_rate, total_rate
        self.soft, self.hard, self.resume = soft, hard, resume
        self.stale_after, self.probe_interval = stale_after, probe_interval
        self.clock, self.wall = clock, wall
        self.lock = threading.RLock()
        self.manual_sub = self.manual_lv1 = self.auto_pause = False
        self.control_error = None
        self.queue = None
        self.queue_at = self.queue_mono = None
        self.low_samples = 0
        self.next_total = 0
        self.next_kind = Counter()
        self.counts, self.errors, self.retries = Counter(), Counter(), Counter()
        self.events = deque(maxlen=20000)
        self.samples = deque(maxlen=120)
        self.last_request = None
        self.recent_requests = deque(maxlen=100)
        self.probe_path = None
        self.last_probe = float('-inf')
        self.next_control = 0

    def read_controls(self):
        with self.lock:
            if self.clock() < self.next_control:
                return
            self.next_control = self.clock() + 1
            if self.path is None:
                return
            try:
                data = json.loads(self.path.read_text(encoding='utf-8-sig'))
                if not isinstance(data, dict):
                    raise ValueError('control must be an object')
                for key in ('pause_subscriptions', 'pause_lv1_polling'):
                    if key in data and type(data[key]) is not bool:
                        raise ValueError(key + ' must be true or false')
                self.manual_sub = data.get('pause_subscriptions', False)
                self.manual_lv1 = data.get('pause_lv1_polling', False)
                self.control_error = None
            except FileNotFoundError:
                # Missing file means no new instruction; retain a previous pause.
                pass
            except (OSError, ValueError) as exc:
                self.control_error = str(exc)

    def _stale(self):
        return self.queue_mono is not None and self.clock() - self.queue_mono > self.stale_after

    def _rate(self, kind):
        rate = self.lv1_rate if kind == 'GetLv1' else self.sub_rate
        if self.queue is None or self._stale():
            return min(rate, 1)
        if self.queue and self.queue.get('PProApi', 0) > self.soft:
            return min(rate, max(1, rate / 2))
        return rate

    def acquire(self, kind, probe=False):
        while not self.stop.is_set():
            self.read_controls()
            with self.lock:
                if kind == 'GetLv1' and (self.manual_lv1 or self.auto_pause):
                    raise RequestDeferred('snapshot polling paused')
                paused = kind != 'GetLv1' and (self.manual_sub or self.auto_pause)
                if probe and self.manual_sub:
                    raise RequestDeferred('manual subscription pause')
                if not paused or probe:
                    bucket = 'snapshot' if kind == 'GetLv1' else 'subscription'
                    now = self.clock()
                    delay = max(self.next_total, self.next_kind[bucket]) - now
                    if delay <= 0:
                        self.next_total = now + 1 / self.total_rate
                        self.next_kind[bucket] = now + 1 / self._rate(kind)
                        self.counts[kind] += 1
                        self.events.append((now, kind))
                        return
                else:
                    delay = 0.1
            self.stop.wait(min(max(delay, 0.001), 0.1))
        raise RequestDeferred('Hub stopping')

    def observe(self, text):
        try:
            root = ET.fromstring(text or '')
            node = root if root.tag == 'RegistryQueueSize' else root.find('.//RegistryQueueSize')
            if node is None or 'PProApi' not in node.attrib:
                return
            values = {k: int(v) for k, v in node.attrib.items()
                      if k in ('PProApi', 'NCSA', 'EMEA', 'APAC', 'AUNZ')}
            if any(v < 0 for v in values.values()):
                return
        except (ValueError, ET.ParseError):
            return
        with self.lock:
            self.queue, self.queue_at, self.queue_mono = values, self.wall(), self.clock()
            self.samples.append(dict(at=self.queue_at, value=values['PProApi']))
            q = values['PProApi']
            if q >= self.hard:
                self.auto_pause, self.low_samples = True, 0
            elif self.auto_pause:
                self.low_samples = self.low_samples + 1 if q < self.resume else 0
                if self.low_samples >= 2:
                    self.auto_pause, self.low_samples = False, 0

    def call(self, method, url, timeout, retry=False, probe=False):
        parsed = urlparse(url)
        kind = parsed.path.rstrip('/').rsplit('/', 1)[-1] or 'Index'
        params = parse_qs(parsed.query)
        self.acquire(kind, probe)
        start = self.clock()
        success = False
        error_summary = None
        try:
            response = method(url, timeout=timeout)
            self.observe(response.text)
            success = response.status_code == 200
            if success:
                try:
                    xml = ET.fromstring(response.text or '')
                    success = not any((n.text or '').strip().lower() == 'false'
                                      for n in xml.iter('Success'))
                except ET.ParseError:
                    pass
            if not success:
                error_summary = f'HTTP {response.status_code}: {response.text[:240]}'
            if success and kind == 'Register' and params.get('symbol') and not probe:
                with self.lock:
                    self.probe_path = kind + '?' + parsed.query
            return response
        except Exception as exc:
            error_summary = f'{type(exc).__name__}: {str(exc)[:240]}'
            raise
        finally:
            with self.lock:
                self.errors[kind] += not success
                self.retries[kind] += bool(retry)
                self.last_request = dict(type=kind, symbol=params.get('symbol', [''])[0],
                                         feed=params.get('feedtype', [''])[0], retry=bool(retry),
                                         probe=probe, success=success, error_summary=error_summary, at=self.wall(),
                                         elapsed_ms=round((self.clock()-start)*1000, 2))
                self.recent_requests.append(self.last_request)

    def probe_due(self):
        self.read_controls()
        with self.lock:
            now = self.clock()
            if (self.manual_sub or not self.probe_path or now-self.last_probe < self.probe_interval
                    or (self.queue_mono is not None and now-self.queue_mono < self.probe_interval)):
                return None
            self.last_probe = now
            return self.probe_path

    def snapshot(self):
        self.read_controls()
        with self.lock:
            now = self.clock()
            recent = Counter(kind for stamp, kind in self.events if stamp >= now-10)
            stale = self._stale()
            state = ('manual_pause' if self.manual_sub else 'auto_pause' if self.auto_pause
                     else 'stale' if stale else 'slow' if self.queue and self.queue['PProApi'] > self.soft
                     else 'normal' if self.queue else 'awaiting_feedback')
            return dict(state=state, pause_subscriptions=self.manual_sub,
                        pause_lv1_polling=self.manual_lv1, automatic_pause=self.auto_pause,
                        queue=self.queue, queue_updated_at=self.queue_at, queue_stale=stale,
                        queue_age_seconds=round(now-self.queue_mono, 1) if self.queue_mono is not None else None,
                        counts=dict(self.counts), errors=dict(self.errors), retries=dict(self.retries),
                        last_10_seconds=dict(recent), actual_requests_per_second=sum(recent.values())/10,
                        subscription_rate=self._rate('Register'), snapshot_rate=self._rate('GetLv1'),
                        total_rate=self.total_rate, thresholds=dict(soft=self.soft, hard=self.hard, resume=self.resume),
                        last_request=self.last_request, history=list(self.samples),
                        recent_requests=list(self.recent_requests),
                        control_file=str(self.path) if self.path else None, control_error=self.control_error)
