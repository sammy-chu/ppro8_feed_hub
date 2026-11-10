import json
from pathlib import Path
import tempfile
import time
import unittest

from subscription_monitor import build_snapshot, SnapshotStore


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


if __name__ == '__main__':
    unittest.main()
