"""Durable, session-bound TOS snapshot requests. Only the Hub calls PProApi."""
import json
from pathlib import Path
import time

from ppro8_models import GetSnapshotRequest, FeedType
from hub_subscriptions import response_ok


def queue_directory(control_file):
    return Path(control_file).with_suffix('.tos-snapshots')


def atomic_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + '.tmp')
    temp.write_text(json.dumps(value, ensure_ascii=False), encoding='utf-8')
    temp.replace(path)


def recent_jobs(directory, limit=5):
    paths = sorted(Path(directory).glob('*.request.json'), key=lambda p: p.stat().st_mtime, reverse=True)
    jobs = []
    for path in paths[:limit]:
        try:
            request = json.loads(path.read_text(encoding='utf-8'))
            status = path.with_name(request['id'] + '.status.json')
            result = json.loads(status.read_text(encoding='utf-8')) if status.exists() else dict(
                id=request['id'], state='queued', total=len(request['symbols']), accepted=0, skipped=0, failed=0)
            result['created_at'] = request['created_at']
            result['session_id'] = request.get('session_id')
            jobs.append(result)
        except (OSError, ValueError, KeyError, TypeError):
            continue
    return jobs


class SnapshotWorker:
    def __init__(self, directory, session_id, client, stop, eligible):
        self.directory, self.session_id = Path(directory), session_id
        self.client, self.stop, self.eligible = client, stop, eligible
        self.handled = set()

    def process(self, path):
        request = json.loads(path.read_text(encoding='utf-8'))
        ident = path.name.removesuffix('.request.json')
        if request['id'] != ident or len(ident) != 32 or any(c not in '0123456789abcdef' for c in ident):
            raise ValueError('Invalid snapshot job id')
        if not isinstance(request['symbols'], list) or not 0 < len(request['symbols']) <= 500:
            raise ValueError('Invalid snapshot batch')
        status_path = path.with_name(ident + '.status.json')
        # Never replay an accepted/partially dispatched job after a Hub restart.
        if status_path.exists():
            previous = json.loads(status_path.read_text(encoding='utf-8'))
            if previous.get('state') == 'running':
                previous.update(state='interrupted', updated_at=time.time())
                atomic_json(status_path, previous)
            return
        status = dict(id=ident, state='running', total=len(request['symbols']), accepted=0, skipped=0,
                      failed=0, updated_at=time.time(), current=None, errors=[])
        if request.get('session_id') != self.session_id or time.time()-request['created_at'] > 600:
            status.update(state='expired', skipped=status['total'])
            atomic_json(status_path, status)
            return
        atomic_json(status_path, status)
        for symbol in dict.fromkeys(request['symbols']):
            if self.stop.is_set():
                status['state'] = 'cancelled'
                break
            status.update(current=symbol, updated_at=time.time())
            atomic_json(status_path, status)
            if not self.eligible(symbol):
                status['skipped'] += 1
                continue
            try:
                response = self.client.get_snapshot(GetSnapshotRequest(symbol=symbol, feedtype=FeedType.TOS))
                if self.stop.is_set():
                    status['state'] = 'cancelled'
                    break
                if response_ok(response):
                    status['accepted'] += 1
                else:
                    raise ValueError(getattr(response, 'error_message', None) or response.content or 'API rejected')
            except Exception as exc:
                status['failed'] += 1
                if len(status['errors']) < 10:
                    status['errors'].append(dict(symbol=symbol, error=str(exc)))
            atomic_json(status_path, status)
        if status['state'] == 'running':
            status['state'] = 'completed'
        status.update(current=None, updated_at=time.time())
        atomic_json(status_path, status)

    def run(self):
        while not self.stop.is_set():
            for path in sorted(self.directory.glob('*.request.json')):
                if self.stop.is_set():
                    break
                if path.name in self.handled:
                    continue
                try:
                    self.process(path)
                except (OSError, ValueError, KeyError, TypeError):
                    pass
                self.handled.add(path.name)
            self.stop.wait(1)
