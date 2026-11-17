from datetime import datetime, timezone
import json
from pathlib import Path
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from http.server import ThreadingHTTPServer
from urllib.request import Request, urlopen

from tos_snapshot_jobs import SnapshotWorker, atomic_json, queue_directory, recent_jobs
from subscription_monitor import SnapshotStore, Handler


class SnapshotTests(unittest.TestCase):
    def request(self, folder, symbols=('A.BL', 'B.BL'), session='session'):
        ident = 'a'*32
        path = Path(folder)/(ident+'.request.json')
        atomic_json(path, dict(id=ident, created_at=time.time(), session_id=session, symbols=list(symbols)))
        return path

    def test_worker_validates_skips_and_does_not_repeat(self):
        with tempfile.TemporaryDirectory() as folder:
            path = self.request(folder)
            sent = []
            client = SimpleNamespace(get_snapshot=lambda req: (
                sent.append((req.symbol, req.feedtype.value)) or SimpleNamespace(success=True, content='OK')))
            worker = SnapshotWorker(folder, 'session', client, threading.Event(), lambda s:s=='A.BL')
            worker.process(path)
            worker.process(path)
            self.assertEqual(sent, [('A.BL', 'TOS')])
            status = recent_jobs(folder)[0]
            self.assertEqual((status['accepted'], status['skipped'], status['state']), (1,1,'completed'))

    def test_wrong_session_expired_and_failed_requests(self):
        with tempfile.TemporaryDirectory() as folder:
            path = self.request(folder, session='old-session')
            def fail(req):
                raise AssertionError('should not send')
            worker = SnapshotWorker(folder, 'session', SimpleNamespace(get_snapshot=fail), threading.Event(), lambda s:True)
            worker.process(path)
            self.assertEqual(recent_jobs(folder)[0]['state'], 'expired')
        with tempfile.TemporaryDirectory() as folder:
            path = self.request(folder, symbols=['A.BL'])
            client = SimpleNamespace(get_snapshot=lambda req: SimpleNamespace(success=False, content='rejected'))
            SnapshotWorker(folder, 'session', client, threading.Event(), lambda s:True).process(path)
            status = recent_jobs(folder)[0]
            self.assertEqual(status['failed'], 1)
            self.assertEqual(status['accepted'], 0)

    def store(self, root):
        control = root/'control.json'
        report = dict(schema_version=4, updated_at=time.time(), active_volumes={'A.BL':100},
                      tos_snapshot=dict(enabled=True, session_id='session', directory=str(queue_directory(control))),
                      recording_session_id='session', batches=[
                          dict(lane=lane, port=7000, total=len(feeds), configured=len(feeds), symbols=['A.BL'],
                               feed_states={f:dict(configured='0x1',registered='0x1') for f in feeds})
                          for lane,feeds in [('tos',['TOS']),('l2',['L1','L2'])]])
        atomic_json(root/'report.json', report)
        now = datetime.now(timezone.utc).isoformat()
        atomic_json(root/'archive'/'BL'/'2026-11-10'/'coverage_session.json', dict(
            session_id='session', updated_at=now, started_at=now,
            symbols={'A.BL':{f:dict(last_received_ns=None) for f in ('tos','l1','l2')}}))
        return SnapshotStore(root/'report.json', root/'archive', control)

    def test_server_revalidates_candidates_and_deduplicates(self):
        with tempfile.TemporaryDirectory() as folder:
            store = self.store(Path(folder))
            job = store.queue_tos_snapshots(['A.BL','A.BL'])
            self.assertEqual(job['total'],1)
            self.assertEqual(len(list(queue_directory(store.control_path).glob('*.request.json'))),1)
            with self.assertRaises(ValueError):
                store.queue_tos_snapshots(['A.BL'])
            with self.assertRaises(ValueError):
                store.queue_tos_snapshots(['UNKNOWN.BL'])

    def test_unknown_reception_or_disabled_hub_cannot_enqueue(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            store=self.store(root)
            coverage=root/'archive'/'BL'/'2026-11-10'/'coverage_session.json'
            coverage.unlink()
            with self.assertRaises(ValueError):
                store.queue_tos_snapshots(['A.BL'])
            self.assertEqual(list(queue_directory(store.control_path).glob('*.request.json')),[])

    def test_http_button_only_queues_a_job(self):
        with tempfile.TemporaryDirectory() as folder:
            store = self.store(Path(folder))
            class TestHandler(Handler):
                pass
            TestHandler.store = store
            server = ThreadingHTTPServer(('127.0.0.1',0),TestHandler)
            thread = threading.Thread(target=server.serve_forever)
            thread.start()
            try:
                url = f'http://127.0.0.1:{server.server_port}'
                request = Request(url+'/api/tos-snapshots',data=b'{"symbols":["A.BL"]}',
                                  headers={'Content-Type':'application/json','Origin':url})
                with urlopen(request) as response:
                    self.assertEqual(response.status,202)
                    self.assertEqual(json.load(response)['job']['total'],1)
                self.assertEqual(recent_jobs(queue_directory(store.control_path))[0]['state'],'queued')
            finally:
                server.shutdown(); server.server_close(); thread.join(2)

    def test_stopping_hub_does_not_dispatch_remaining_snapshots(self):
        with tempfile.TemporaryDirectory() as folder:
            path = self.request(folder)
            stop = threading.Event()
            stop.set()
            client = SimpleNamespace(get_snapshot=lambda r:self.fail('request sent during stop'))
            SnapshotWorker(folder,'session',client,stop,lambda s:True).process(path)
            self.assertEqual(recent_jobs(folder)[0]['state'],'cancelled')


if __name__ == '__main__':
    unittest.main()
