import unittest
from unittest.mock import patch
import callback_diagnostics as d
from diagnose_receive_queues import compare


class DiagnosticsTests(unittest.TestCase):
    def test_stages_are_cumulative_and_clear_after_callback(self):
        stats = {}
        with patch.object(d.time, 'perf_counter', side_effect=[1, 2, 2.5, 3]):
            start = d.begin()
            with d.stage('redis_execute'):
                pass
            d.finish(stats, start, failed=True)
        self.assertEqual(stats['callback_total_ms'], 2000)
        self.assertEqual(stats['stage_total_ms']['redis_execute'], 500)
        self.assertEqual(stats['callback_errors'], 1)
        d.add('redis_execute', 100)
        self.assertEqual(stats['stage_total_ms']['redis_execute'], 500)

    def test_stage_records_failure_and_lock_releases(self):
        import threading
        stats = {}
        start = d.begin()
        lock = threading.Lock()
        with self.assertRaises(ValueError):
            with d.timed_lock(lock, 'lock_wait'), d.stage('failing'):
                raise ValueError('failure')
        self.assertFalse(lock.locked())
        d.finish(stats, start)
        self.assertIn('failing', stats['stage_total_ms'])

    def test_report_delta_uses_same_window(self):
        before = {'7382': dict(received=100, processed=90, dropped=1, callback_count=90, callback_total_ms=450, stage_total_ms={'redis_execute': 180})}
        after = {'7382': dict(received=200, processed=170, dropped=5, callback_count=170, callback_total_ms=1250, stage_total_ms={'redis_execute': 580}, queue_size=25)}
        row = compare(before, after, 10)[0]
        self.assertEqual(row['recv_s'], 10)
        self.assertEqual(row['processed_s'], 8)
        self.assertEqual(row['dropped'], 4)
        self.assertEqual(row['callback_avg_ms'], 10)
        self.assertEqual(row['redis_execute_ms_per_callback'], 5)


    def test_idle_ports_do_not_hide_busy_ports_when_pressure_ties(self):
        after = {'7000': dict(received=0, processed=0),
                 '7432': dict(received=1000, processed=1000)}
        self.assertEqual(compare({}, after, 10)[0]['port'], '7432')
