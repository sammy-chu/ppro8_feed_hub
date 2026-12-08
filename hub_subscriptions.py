"""Port planning and bounded, resumable-in-process feed subscription retries."""
import json
import math
from datetime import datetime, timezone, timedelta
import logging
from pathlib import Path
import time
import threading
import heapq
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
import xml.etree.ElementTree as ET

from ppro8_models import FeedType, OutputStatus, RegisterRequest, SetOutputRequest
from recording_ipc import atomic_json

LOG = logging.getLogger(__name__)


def snapshot_today(values):
    try:
        stamp = float(values.get('ts', 0))
        now = time.time()
        zone = timezone(timedelta(hours=8))
        return (math.isfinite(stamp) and 0 < stamp <= now + 5
                and datetime.fromtimestamp(stamp, zone).date() == datetime.fromtimestamp(now, zone).date())
    except (TypeError, ValueError, OverflowError, OSError):
        return False


def load_active_volumes(redis_client, symbols, prefix='ppro8'):
    """Only today's timestamped snapshots contribute to current activity."""
    active = {}
    for offset in range(0, len(symbols), 500):
        batch = symbols[offset:offset+500]
        pipe = redis_client.pipeline(transaction=False)
        for symbol in batch:
            pipe.hgetall(f'{prefix}:lv1:{symbol}')
        for symbol, values in zip(batch, pipe.execute()):
            try:
                volume = float(values.get('volume', 0))
                if snapshot_today(values) and math.isfinite(volume) and volume > 0:
                    active[symbol] = volume
            except (ValueError, TypeError, AttributeError):
                continue
    return active


def load_active_symbols(redis_client, symbols, prefix='ppro8'):
    return set(load_active_volumes(redis_client, symbols, prefix))


def subscription_allowed(symbol, start='14:50', now=None):
    """TR requests open at Beijing time; other markets are unrestricted."""
    hour, minute = map(int, start.split(':'))
    if not (0 <= hour < 24 and 0 <= minute < 60):
        raise ValueError('TR subscription start must be HH:MM')
    current = (now or datetime.now(timezone.utc)).astimezone(timezone(timedelta(hours=8)))
    return not symbol.upper().endswith('.TR') or (current.hour, current.minute) >= (hour, minute)


def response_ok(response):
    if not response or not response.success:
        return False
    # The client treats any HTTP 200 as success. Honor explicit API failures too.
    content = (response.content or '').strip()
    try:
        obj = json.loads(content)
        if isinstance(obj, dict):
            for key, value in obj.items():
                if key.lower() == 'success' and str(value).lower() in ('false', '0'):
                    return False
                if key.lower() in ('error', 'error_message') and value:
                    return False
                if key.lower() in ('status', 'result') and str(value).lower() in ('error', 'failed', 'failure'):
                    return False
    except (ValueError, TypeError):
        pass
    try:
        root = ET.fromstring(content)
        for node in root.iter():
            tag = node.tag.rsplit('}', 1)[-1].lower()
            text = (node.text or '').strip().lower()
            if tag == 'error' and (text or node.attrib):
                return False
            if tag == 'success' and text in ('false', '0'):
                return False
            if tag in ('status', 'result') and text in ('error', 'failed', 'failure'):
                return False
            for key, value in node.attrib.items():
                if key.lower() == 'success' and value.lower() in ('false', '0'):
                    return False
                if key.lower() in ('status', 'result') and value.lower() in ('error', 'failed', 'failure'):
                    return False
    except ET.ParseError:
        pass
    return not content.lower().startswith(('error', 'failed', 'failure'))


class SubscriptionManager:
    def __init__(self, client, symbols, group_size, base_port, callbacks, stop,
                 report_path, ports, retry_rounds=3, retry_delay=5,
                 request_interval=0.01, workers=4, report_interval=5, priority_symbols=(), active_symbols=(),
                 activity_loader=None, activity_refresh=30, active_burst=9, subscribe_all=False,
                 tr_start='14:50', wall_clock=None, historical_volumes=None, file_order=False):
        if group_size < 1 or retry_rounds < 0 or retry_delay < 0 or request_interval < 0 or workers < 1 or report_interval <= 0 or activity_refresh <= 0 or active_burst < 1:
            raise ValueError('Invalid subscription limits')
        count = (len(symbols) + group_size - 1) // group_size
        # Reserve 100 spare TOS ports. L2 starts beyond the entire TOS range.
        l2_base = base_port + max(100, count + 100)
        if base_port < 1 or l2_base + count - 1 > 65535:
            raise ValueError('UDP port plan exceeds 1..65535')
        self.ranges = {'tos': (base_port, l2_base - 1), 'l2': (l2_base, 65535)}
        self.next_ports = {name: bounds[0] for name, bounds in self.ranges.items()}
        self.client, self.stop, self.report_path = client, stop, Path(report_path)
        self.callbacks, self.ports = callbacks, ports
        self.retry_rounds, self.retry_delay = retry_rounds, retry_delay
        self.request_interval = request_interval
        self.workers, self.report_interval = workers, report_interval
        self._state_lock = threading.RLock()
        self._rate_lock = threading.Lock()
        self._report_stop = threading.Event()
        self._report_error = None
        self._sessions = []
        self._state, self._round = 'starting', 0
        self.last_request = 0
        self.last_report = time.monotonic()
        self._progress_sample = (time.monotonic(), 0)
        self.priority_symbols = {s.upper() for s in priority_symbols}
        self.active_symbols = {s.upper() for s in active_symbols}
        self.active_volumes = {s.upper(): float(v) for s, v in active_symbols.items()} if isinstance(active_symbols, dict) else {}
        self.volume_samples = {}
        self.volume_day = datetime.now(timezone(timedelta(hours=8))).date()
        self.file_order = file_order
        self.historical_volumes = historical_volumes or {}
        subscription_allowed('VALIDATE.TR', tr_start)
        self.tr_start, self.wall_clock = tr_start, wall_clock
        self._held = set()
        self.tr_discovery_offset = len(symbols) * 3
        self.subscribe_all = subscribe_all
        self.activity_loader, self.activity_refresh = activity_loader, activity_refresh
        self.active_burst, self._active_streak = active_burst, 0
        self.activity_updated_at = None
        self.activity_error = None
        self._ready = [[], [], []]
        self._delayed = []
        self._wake = threading.Event()
        self.batches = []
        self.errors = None
        for i in range(0, len(symbols), group_size):
            for lane, feedtypes in [('tos', [FeedType.TOS]), ('l2', [FeedType.L2, FeedType.L1])]:
                self.batches.append(dict(lane=lane, port=None, bind_error=None, tasks=[
                    dict(symbol=s, feedtype=ft.value, registered=False, output=False,
                         attempts=0, error=None)
                    for s in symbols[i:i+group_size] for ft in feedtypes]))

        order = {s: i for i, s in enumerate(symbols)}
        feed_order = {FeedType.TOS.value: 0, FeedType.L2.value: 1, FeedType.L1.value: 2}
        self._items = []
        lane_indices = {'tos': 0, 'l2': 0}
        for batch in self.batches:
            batch['planned_port'] = self.ranges[batch['lane']][0] + lane_indices[batch['lane']]
            lane_indices[batch['lane']] += 1
            batch['bind_attempts'] = 0
            batch['bind_ready_at'] = 0
            for task in batch['tasks']:
                task['priority'] = self._priority(task['symbol'])
                task['order_rank'] = order[task['symbol']]*3 + feed_order[task['feedtype']]
                task['rank'] = self._task_rank(task)
                task['generation'] = 0
                task['queued'] = False
                task['exhausted'] = False
                task['register_only'] = False
                task['index'] = len(self._items)
                self._items.append((batch, task))
                if task['feedtype'] == FeedType.L1.value:
                    # L1 全量入队：非活跃股只 Register(供 GetLv1 判断活跃)，活跃股完整订阅
                    task['register_only'] = (task['priority'] == 2 and not subscribe_all)
                    self._enqueue(task)
                elif task['priority'] != 2 or subscribe_all:
                    # 全量录制与订阅范围独立；只有显式全量订阅才调度普通股推送。
                    self._enqueue(task)
        self._spare_start = {lane: low+count for lane, (low, high) in self.ranges.items()}
        self.next_ports = dict(self._spare_start)

    def coverage_snapshot(self):
        with self._state_lock:
            return [dict(symbol=t['symbol'], feedtype=t['feedtype'],
                         output=t['output'] and not t.get('register_only'), error=t['error']) for _, t in self._items]

    def registered_l1_symbols(self):
        """Only query snapshots after L1 registration has been accepted."""
        with self._state_lock:
            return {t['symbol'] for _, t in self._items
                    if t['feedtype'] == FeedType.L1.value and t['registered']}

    def volume_polling_inputs(self):
        with self._state_lock:
            day = datetime.now(timezone(timedelta(hours=8))).date()
            if day != self.volume_day:
                self.active_volumes.clear()
                self.volume_samples.clear()
                self.active_symbols.clear()
                self.volume_day = day
            ready = {t['symbol'] for _, t in self._items if t['feedtype'] == 'L1' and t['registered']
                     and time.monotonic()-t.get('registered_at', 0) >= 2}
            return ready, dict(self.active_volumes)

    def tos_snapshot_eligible(self, symbol):
        with self._state_lock:
            return (self.active_volumes.get(symbol, 0) > 0 and self._allowed(symbol)
                    and any(t['symbol'] == symbol and t['feedtype'] == 'TOS' and t['output']
                            for _, t in self._items))

    def note_volume_times(self, results):
        with self._state_lock:
            for result in results:
                if result is not None:
                    symbol, values = result
                    if values.get('volume') is not None:
                        self.volume_samples[symbol] = (float(values['volume']), float(values['ts']))
                        if float(values['volume']) == 0:
                            self.active_volumes.pop(symbol, None)
                            self.active_symbols.discard(symbol)

    def _priority(self, symbol):
        if self.file_order:
            return 0
        return 0 if symbol in self.priority_symbols else (1 if symbol in self.active_symbols else 2)

    def _task_rank(self, task):
        rank = task['order_rank']
        if task.get('symbol') in self.priority_symbols:
            return (-float('inf'), rank)
        if self.file_order:
            return (0, rank)
        if task['priority'] == 2 and task['symbol'].endswith('.TR'):
            rank -= self.tr_discovery_offset
        volume = (self.historical_volumes.get(task['symbol'], 0) if task['priority'] == 2
                  else self.active_volumes.get(task['symbol'], 0))
        return (-volume, rank)

    def _allowed(self, symbol):
        return subscription_allowed(symbol, self.tr_start, self.wall_clock() if self.wall_clock else None)

    def _enqueue(self, task, ready_at=0):
        task['generation'] += 1
        task['queued'] = True
        if not self._allowed(task['symbol']):
            self._held.add(task['index'])
            return
        entry = (task['rank'], task['index'], task['generation'])
        if ready_at > time.monotonic():
            heapq.heappush(self._delayed, (ready_at, entry))
        else:
            heapq.heappush(self._ready[task['priority']], entry)

    def promote_active(self, symbols):
        with self._state_lock:
            if isinstance(symbols, dict):
                self.active_volumes.update({s.upper(): float(v) for s, v in symbols.items()})
            self.active_symbols.update(s.upper() for s in symbols)
            self.activity_updated_at = time.time()
            self.activity_error = None
            for _, task in self._items:
                task['rank'] = self._task_rank(task)
                if task['symbol'] not in self.active_symbols or task['priority'] == 0:
                    continue
                changed = False
                if task['priority'] == 2:
                    task['priority'] = 1
                    changed = True
                if task.get('register_only'):
                    task['register_only'] = False
                    task['output'] = False  # 已注册，仍需 SetOutput
                    changed = True
                task['rank'] = self._task_rank(task)
                if task['output'] or task['exhausted'] or task.get('active'):
                    continue
                if not task['queued']:
                    self._enqueue(task)
                elif changed and task.get('ready_at', 0) <= time.monotonic():
                    # 优先级/状态变化，重新入队到正确的堆
                    self._enqueue(task)
            for queue in self._ready:
                queue[:] = [(self._items[index][1]['rank'], index, generation) for _, index, generation in queue]
                heapq.heapify(queue)
            self._wake.set()

    def _take_ready(self):
        now = time.monotonic()
        for index in list(self._held):
            task = self._items[index][1]
            if self._allowed(task['symbol']):
                self._held.remove(index)
                self._enqueue(task, task.get('ready_at', 0))
        while self._delayed and self._delayed[0][0] <= now:
            _, entry = heapq.heappop(self._delayed)
            task = self._items[entry[1]][1]
            if task['generation'] == entry[2] and task['queued']:
                heapq.heappush(self._ready[task['priority']], (task['rank'], entry[1], entry[2]))
        for priority in range(3):
            queue = self._ready[priority]
            while queue:
                _, index, generation = queue[0]
                task = self._items[index][1]
                if task['generation'] != generation or not task['queued'] or task['priority'] != priority:
                    heapq.heappop(queue)
                else:
                    break
        if self._ready[0]:
            priority = 0
        elif self._ready[2] and (not self._ready[1] or self._active_streak >= self.active_burst
                                or self._ready[2][0][0][1] < 0):
            priority = 2
            self._active_streak = 0
        elif self._ready[1]:
            priority = 1
            self._active_streak += 1
        else:
            return None
        _, index, _ = heapq.heappop(self._ready[priority])
        batch, task = self._items[index]
        task['queued'] = False
        return batch, task

    def _activity_loop(self):
        while not self._report_stop.wait(self.activity_refresh):
            try:
                self.promote_active(self.activity_loader())
                with self._state_lock:
                    active_count = len(self.active_symbols)
                    active_tasks = [t for _, t in self._items if t['symbol'] in self.active_symbols]
                    active_configured = sum(1 for t in active_tasks if t['output'])
                LOG.info('活跃股票刷新: %d 只，已订阅 %d/%d 个 feed',
                         active_count, active_configured, len(active_tasks))
            except Exception as exc:
                self.activity_error = str(exc)
                LOG.warning('Active symbol refresh failed: %s', exc)

    def _bind(self, batch):
        lane = batch['lane']
        low, high = self.ranges[lane]
        spare = self._spare_start[lane]
        # Bound each attempt; retain the batch for subsequent retry rounds.
        candidate = batch['planned_port']
        for _ in range(min(100, high-low+1)):
            if self.stop.is_set():
                return False
            try:
                bound = self.client.start_udp_listener(candidate, self.callbacks[lane])
            except Exception as exc:
                LOG.warning('UDP %d bind failed: %s', candidate, exc)
                bound = False
            if bound:
                batch['port'] = candidate
                batch['bind_error'] = None
                self.ports[lane].append(candidate)
                if candidate >= spare:
                    self.next_ports[lane] = spare if candidate == high else candidate+1
                return True
            if spare > high:
                break
            candidate = self.next_ports[lane] if candidate == batch['planned_port'] else (spare if candidate == high else candidate+1)
        self.next_ports[lane] = candidate
        batch['bind_error'] = 'No listener bound; will retry within assigned port range'
        LOG.error('%s listener unavailable; %d feed subscriptions pending', lane, len(batch['tasks']))
        return False

    def _worker_init(self):
        if hasattr(self.client, 'open_thread_http_session'):
            session = self.client.open_thread_http_session()
            with self._state_lock:
                self._sessions.append(session)

    def _request(self, method, request):
        # Global rate gate; network I/O happens outside the lock.
        with self._rate_lock:
            delay = max(0, self.request_interval-(time.monotonic()-self.last_request))
            if self.stop.wait(delay):
                return None
            self.last_request = time.monotonic()
        return method(request)

    def _subscribe(self, batch, task):
        if self.stop.is_set():
            return
        with self._state_lock:
            task['attempts'] += 1
            self._round = max(self._round, task['attempts']-1)
            task['active'] = True
            if hasattr(self.client, '_http_local'):
                self.client._http_local.subscription_retry = task['attempts'] > 1
        stage = 'Register'
        try:
            ft = FeedType(task['feedtype'])
            if not task['registered']:
                result = self._request(self.client.register_feed,
                    RegisterRequest(symbol=task['symbol'], feedtype=ft, region=None))
                if self.stop.is_set():
                    return
                if not response_ok(result):
                    raise RuntimeError(f'Register rejected: {getattr(result, "status_code", None)} {str(getattr(result, "content", ""))[:200]}')
                with self._state_lock:
                    task['registered'] = True
                    task['registered_at'] = time.monotonic()
            with self._state_lock:
                if task.get('register_only'):
                    # Promotion checks the same lock, so it cannot skip SetOutput by racing here.
                    task['output'], task['error'] = True, None
                    return
            stage = 'SetOutput'
            if self.stop.is_set():
                return
            result = self._request(self.client.set_output, SetOutputRequest(
                symbol=task['symbol'], feedtype=ft, output=batch['port'],
                status=OutputStatus.ON, region=None))
            if self.stop.is_set():
                return
            if not response_ok(result):
                raise RuntimeError(f'SetOutput rejected: {getattr(result, "status_code", None)} {str(getattr(result, "content", ""))[:200]}')
            with self._state_lock:
                task['output'], task['error'] = True, None
        except Exception as exc:
            with self._state_lock:
                task['error'] = f'{stage}: {exc}'
            LOG.warning('%s %s %s', task['symbol'], task['feedtype'], task['error'])
        finally:
            with self._state_lock:
                task['active'] = False

    def _report_loop(self):
        def publish():
            try:
                self.save_report()
                self._report_error = None
            except OSError as exc:
                # Replaceable monitoring telemetry must not stop market ingestion.
                self._report_error = exc
                LOG.exception('Subscription report write failed; Hub continues, retrying next interval')
        try:
            while not self._report_stop.is_set():
                publish()
                self._report_stop.wait(self.report_interval)
            publish()
        except Exception as exc:
            self._report_error = exc
            self.stop.set()
            LOG.exception('Subscription report writer failed')

    def run(self):
        reporter = threading.Thread(target=self._report_loop, name='SubscriptionReport', daemon=True)
        reporter.start()
        activity = None
        try:
            activity = None
            if self.activity_loader is not None:
                activity = threading.Thread(target=self._activity_loop, name='SubscriptionActivity', daemon=True)
                activity.start()
            with self._state_lock:
                self._state = 'running'
            with ThreadPoolExecutor(max_workers=self.workers, initializer=self._worker_init,
                                    thread_name_prefix='Subscribe') as pool:
                pending = {}
                while not self.stop.is_set():
                    for future in list(pending):
                        if future.done():
                            batch, task = pending.pop(future)
                            future.result()
                            with self._state_lock:
                                if not task['output']:
                                    task['exhausted'] = task['attempts'] >= self.retry_rounds+1
                                    if not task['exhausted']:
                                        task['ready_at'] = time.monotonic()+self.retry_delay
                                        self._enqueue(task, task['ready_at'])
                    while len(pending) < self.workers and not self.stop.is_set():
                        with self._state_lock:
                            item = self._take_ready()
                        if item is None:
                            break
                        batch, task = item
                        if batch['port'] is None:
                            now = time.monotonic()
                            if now < batch['bind_ready_at']:
                                with self._state_lock:
                                    task['ready_at'] = batch['bind_ready_at']
                                    self._enqueue(task, task['ready_at'])
                                continue
                            with self._state_lock:
                                bound = False
                                if batch['bind_attempts'] < self.retry_rounds+1:
                                    batch['bind_attempts'] += 1
                                    bound = self._bind(batch)
                                if not bound:
                                    batch['bind_ready_at'] = now+self.retry_delay
                                    if batch['bind_attempts'] >= self.retry_rounds+1:
                                        task['error'] = 'Listener: '+str(batch['bind_error'])
                                        task['exhausted'] = True
                                    else:
                                        task['ready_at'] = batch['bind_ready_at']
                                        self._enqueue(task, task['ready_at'])
                                    continue
                        with self._state_lock:
                            task['active'] = True
                            pending[pool.submit(self._subscribe, batch, task)] = item
                    with self._state_lock:
                        idle = not pending and not any(self._ready) and not self._delayed and not self._held
                    if idle and self.activity_loader is None:
                        break
                    if pending:
                        wait(pending, timeout=0.1, return_when=FIRST_COMPLETED)
                    else:
                        self._wake.wait(0.1)
                        self._wake.clear()
                # Drain in-flight requests before sessions and listeners are closed.
                for future in pending:
                    future.result()
            with self._state_lock:
                remaining = sum(not t['output'] for _, t in self._items)
                self._state = 'stopped' if self.stop.is_set() else ('incomplete' if remaining else 'finished')
        except Exception as exc:
            self.errors = exc
            self.stop.set()
            with self._state_lock:
                self._state = 'failed'
            LOG.exception('Subscription manager failed')
        finally:
            for session in self._sessions:
                try:
                    session.close()
                except Exception as exc:
                    self.errors = self.errors or exc
                    LOG.exception('Worker HTTP session close failed')
            self._report_stop.set()
            reporter.join()
            if activity is not None:
                activity.join()
            self.errors = self.errors or self._report_error

    def save_report(self):
        with self._state_lock:
            summary = dict(total=0, configured=0, pending=0, registered=0,
                           attempted=0, failed=0, in_progress=0)
            failures, active, batches = [], [], []
            tiers = {f'P{i}': dict(total=0, configured=0, pending=0, retry_waiting=0, exhausted=0) for i in range(3)}
            for batch in self.batches:
                complete = 0
                feed_states = {}
                batch_symbols = list(dict.fromkeys(t['symbol'] for t in batch['tasks']))
                symbol_index = {s: i for i, s in enumerate(batch_symbols)}
                for task in batch['tasks']:
                    flags = feed_states.setdefault(task['feedtype'], dict(configured=0, registered=0, waiting=0, register_only=0))
                    bit = 1 << symbol_index[task['symbol']]
                    for field, enabled in (
                        ('configured', task['output']), ('registered', task['registered']),
                        ('waiting', task['index'] in self._held), ('register_only', task.get('register_only'))):
                        if enabled:
                            flags[field] |= bit
                    tier = tiers[f"P{task['priority']}"]
                    tier['total'] += 1
                    tier['configured'] += bool(task['output'])
                    tier['pending'] += not task['output']
                    tier['exhausted'] += task['exhausted']
                    tier['retry_waiting'] += bool(task['queued'] and task.get('ready_at', 0)>time.monotonic())
                    summary['total'] += 1
                    summary['configured'] += bool(task['output'])
                    summary['registered'] += bool(task['registered'])
                    summary['attempted'] += task['attempts'] > 0
                    complete += bool(task['output'])
                    if task['error'] and not task['output']:
                        failures.append(dict(task, lane=batch['lane'], port=batch['port']))
                    if task.get('active'):
                        active.append(dict(task, lane=batch['lane'], port=batch['port']))
                batches.append(dict(lane=batch['lane'], port=batch['port'],
                    bind_error=batch['bind_error'], total=len(batch['tasks']), configured=complete,
                    symbols=batch_symbols,
                    feed_states={feed: {field: hex(mask) for field, mask in flags.items()}
                                 for feed, flags in feed_states.items()}))
            summary['pending'] = summary['total']-summary['configured']
            summary['failed'], summary['in_progress'] = len(failures), len(active)
            active_tasks = [t for _, t in self._items if t['symbol'] in self.active_symbols]
            active_conf = sum(bool(t['output']) for t in active_tasks)
            active_total = len(active_tasks)
            sample_at = time.monotonic()
            elapsed = sample_at-self._progress_sample[0]
            recent_rate = max(0, summary['configured']-self._progress_sample[1])/elapsed if elapsed > 0 else 0
            self._progress_sample = (sample_at, summary['configured'])
            report = dict(schema_version=4, state=self._state, round=self._round,
                updated_at=time.time(), workers=self.workers,
                meaning='configured = Register and SetOutput accepted; not proof of reception',
                port_ranges=self.ranges, summary=summary, batches=batches,
                failures=failures, in_progress=active, priority_summary=tiers,
                activity_updated_at=self.activity_updated_at, activity_error=self.activity_error,
                tr_subscription_start=self.tr_start, subscription_timezone='Asia/Shanghai',
                subscription_mode='all' if self.subscribe_all else 'active',
                waiting_for_market_open=len(self._held), active_sort='volume_desc',
                active_symbols_count=len(self.active_symbols),
                active_volumes=dict(self.active_volumes),
                recording_session_id=getattr(self, 'recording_session_id', None),
                tos_snapshot=getattr(self, 'tos_snapshot', None),
                historical_priority=getattr(self, 'historical_priority', None),
                discovery_progress=getattr(self, 'discovery_progress', None),
                volume_updated_at={s: self.volume_samples[s][1] for s, v in self.active_volumes.items()
                                   if s in self.volume_samples and self.volume_samples[s][0] == v},
                request_control=self.client.request_control.snapshot()
                    if getattr(self.client, 'request_control', None) is not None else None,
                recent_configured_per_second=recent_rate,
                estimated_pending_seconds=summary['pending']/recent_rate if recent_rate > 0 else None)
        # Serialization and bounded Windows sharing retries occur outside the lock.
        atomic_json(self.report_path, report)
        LOG.info('订阅进度: 总体 %d/%d 失败 %d | 活跃 %d 只 已订 %d/%d | state=%s',
                 summary['configured'], summary['total'], summary['failed'],
                 report['active_symbols_count'], active_conf, active_total, report['state'])
        return summary
