import json
from datetime import datetime, timezone
from pathlib import Path
import tempfile
import time
import unittest
import threading
from http.server import ThreadingHTTPServer
from urllib.request import Request, urlopen
from urllib.error import HTTPError

from subscription_monitor import build_snapshot, summarize_reception, SnapshotStore, Handler


class MonitorTests(unittest.TestCase):
    def report(self):
        return dict(schema_version=4, updated_at=time.time(), active_volumes={'A.BL': 100},
                    batches=[dict(lane='tos', port=7000, total=2, configured=1, symbols=['A.BL', 'B.BL'],
                                  feed_states={'TOS': dict(configured='0x1', registered='0x1', waiting='0x2')}),
                             dict(lane='l2', port=7100, total=4, configured=2, symbols=['A.BL', 'B.BL'],
                                  feed_states={f: dict(configured='0x1', registered='0x1', waiting='0x2')
                                               for f in ('L1', 'L2')})])

    def test_exact_per_symbol_status(self):
        data = build_snapshot(self.report())
        self.assertEqual(data['rows'][0]['status'], 'configured')
        self.assertEqual(data['rows'][1]['status'], 'waiting')
        self.assertEqual(data['counts']['configured'], 1)
        self.assertEqual(data['counts']['active'], 1)

    def test_legacy_partial_is_unknown(self):
        report = self.report()
        for b in report['batches']:
            del b['feed_states']
        data = build_snapshot(report)
        self.assertEqual(data['counts']['configured'], 0)
        self.assertEqual(data['counts']['uncertain'], 2)

    def test_register_only_not_full_subscription(self):
        report = self.report()
        report['batches'][1]['feed_states']['L1']['register_only'] = '0x1'
        self.assertEqual(build_snapshot(report)['counts']['configured'], 0)

    def test_observing_is_not_pending_or_waiting(self):
        report = self.report()
        report['subscription_mode'] = 'active'
        for b in report['batches']:
            for f, flags in b['feed_states'].items():
                flags['waiting'] = '0x0'
                if f == 'L1':
                    flags.update(configured='0x3', registered='0x3', register_only='0x2')
        data = build_snapshot(report)
        self.assertEqual(data['rows'][1]['status'], 'observing')
        self.assertEqual(data['rows'][1]['feeds']['TOS']['status'], 'observing')
        self.assertEqual(data['counts']['observing'], 1)

    def test_missing_reception_is_unknown_not_no_data(self):
        data = build_snapshot(self.report())
        summarize_reception(data)
        self.assertEqual(data['rows'][0]['reception'], 'unknown')
        self.assertEqual(data['rows'][0]['problems'], [])
        data['rows'][0]['received'] = {f: None for f in ('TOS', 'L2', 'L1')}
        summarize_reception(data)
        self.assertIn('active_no_data', data['rows'][0]['problems'])
        data['rows'][0]['received']['TOS'] = 1794000000000000000
        summarize_reception(data)
        self.assertEqual(data['rows'][0]['display_status'], 'received')
        self.assertIn('accepted_missing_feed', data['rows'][0]['problems'])
        self.assertNotIn('active_no_data', data['rows'][0]['problems'])
        self.assertEqual(data['markets'][0]['received_feeds']['TOS'], 1)

    def test_rejects_different_recording_session(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            report = self.report()
            report['recording_session_id'] = 'new-session'
            path = root/'report.json'
            path.write_text(json.dumps(report))
            archive = root/'BL'/'2026-11-10'
            archive.mkdir(parents=True)
            now = datetime.now(timezone.utc).isoformat()
            coverage = dict(session_id='old-session', updated_at=now, started_at=now,
                            symbols={'A.BL': {f: dict(last_received_ns=123) for f in ('tos','l2','l1')}})
            (archive/'coverage_old.json').write_text(json.dumps(coverage))
            snapshot = json.loads(SnapshotStore(path, root).read())
            self.assertEqual(snapshot['rows'][0]['reception'], 'unknown')

    def test_reception_from_differently_named_archive_group(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            report = self.report()
            report['recording_session_id'] = 'current-session'
            path = root/'report.json'
            path.write_text(json.dumps(report))
            archive = root/'combined-list'/'2026-11-30'
            archive.mkdir(parents=True)
            now = datetime.now(timezone.utc).isoformat()
            coverage = dict(session_id='current-session', updated_at=now, started_at=now,
                            symbols={'A.BL': {f: dict(last_received_ns=123) for f in ('tos','l2','l1')}})
            (archive/'coverage_current.json').write_text(json.dumps(coverage))
            snapshot = json.loads(SnapshotStore(path, root).read())
            self.assertEqual(snapshot['rows'][0]['received'], dict(TOS=123, L2=123, L1=123))
            self.assertEqual(snapshot['markets'][0]['received_feeds']['TOS'], 1)

    def test_cache_refresh_and_stale(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / 'report.json'
            report = self.report()
            report['updated_at'] = time.time() - 60
            path.write_text(json.dumps(report), encoding='utf-8')
            store = SnapshotStore(path, Path(folder) / 'archive')
            self.assertTrue(json.loads(store.read())['stale'])
            report['updated_at'] = time.time()
            path.write_text(json.dumps(report), encoding='utf-8')
            store.expires = 0
            self.assertFalse(json.loads(store.read())['stale'])

    def test_controls_are_atomic_preserve_other_switch_and_reject_stale(self):
        with tempfile.TemporaryDirectory() as folder:
            path, control_path = Path(folder)/'report.json', Path(folder)/'control.json'
            report = self.report()
            report['request_control'] = dict(control_file=str(control_path), pause_lv1_polling=True)
            path.write_text(json.dumps(report))
            store = SnapshotStore(path, Path(folder)/'archive', control_path)
            store.update_controls({'pause_subscriptions': True})
            self.assertEqual(json.loads(control_path.read_text()),
                             dict(pause_subscriptions=True, pause_lv1_polling=True))
            with self.assertRaises(ValueError):
                store.update_controls({'pause_subscriptions': 'false'})
            report['updated_at'] = time.time()-60
            path.write_text(json.dumps(report))
            with self.assertRaises(ValueError):
                store.update_controls({'pause_subscriptions': False})

    def test_queue_stats_pass_through_and_controls_reject_wrong_path(self):
        report = self.report()
        report['request_control'] = dict(queue={'PProApi': 1200}, state='auto_pause')
        self.assertEqual(build_snapshot(report)['request_control']['queue']['PProApi'], 1200)
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)/'report.json'
            path.write_text(json.dumps(report))
            store = SnapshotStore(path, folder)
            with self.assertRaises(ValueError):
                store.update_controls({'pause_subscriptions': True})

    def test_http_controls_and_cross_origin_rejection(self):
        with tempfile.TemporaryDirectory() as folder:
            path, control_path = Path(folder)/'report.json', Path(folder)/'control.json'
            report = self.report()
            report['request_control'] = dict(control_file=str(control_path))
            path.write_text(json.dumps(report))
            class TestHandler(Handler):
                store = SnapshotStore(path, folder, control_path)
            server = ThreadingHTTPServer(('127.0.0.1', 0), TestHandler)
            thread = threading.Thread(target=server.serve_forever)
            thread.start()
            url = f'http://127.0.0.1:{server.server_port}'
            try:
                with urlopen(url+'/api/subscriptions') as response:
                    self.assertEqual(json.load(response)['schema_version'], 4)
                payload = b'{"pause_subscriptions":true}'
                request = Request(url+'/api/control', data=payload,
                                  headers={'Content-Type':'application/json', 'Origin':url})
                with urlopen(request) as response:
                    self.assertTrue(json.load(response)['controls']['pause_subscriptions'])
                request = Request(url+'/api/control', data=payload,
                                  headers={'Content-Type':'application/json', 'Origin':'https://example.com'})
                with self.assertRaises(HTTPError) as error:
                    urlopen(request)
                self.assertEqual(error.exception.code, 403)
            finally:
                server.shutdown()
                server.server_close()
                thread.join(2)


if __name__ == '__main__':
    unittest.main()
