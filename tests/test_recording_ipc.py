import json
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from recording_ipc import RecordingBridge, receive_frame, send_frame
from market_recording_worker import SessionArchive, consume_connection


ROOT = Path(__file__).resolve().parents[1]


def wait_for(predicate, timeout=4):
    deadline = time.monotonic()+timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return False


def hello(session='a'*32):
    return dict(type='hello', version=1, session_id=session, started_at='2026-10-22T00:00:00+00:00',
                symbols=['A.BL', 'GGI U.BL'], feeds=['l2', 'tos'])


def event(seq, feed='l2'):
    return dict(event_seq=seq, symbol='A.BL', feed=feed, received_ns=1792460786000000000,
                raw='original', fields={'Volume': '0', 'Type': '2'})


class ArchiveTests(unittest.TestCase):
    def test_heartbeat_does_not_rewrite_large_source_metadata(self):
        with tempfile.TemporaryDirectory(dir=ROOT) as folder:
            archive = SessionArchive(folder, hello())
            try:
                archive.update_metadata(dict(type='metadata', bridge={'dropped': 1},
                                             subscriptions=[{'large': 'x'*10000}], transport={}))
                original = archive.db.execute("SELECT value FROM metadata WHERE key='source'").fetchone()[0]
                archive.update_metadata(dict(type='heartbeat', bridge={'dropped': 9}))
                self.assertEqual(archive.db.execute("SELECT value FROM metadata WHERE key='source'").fetchone()[0], original)
                self.assertEqual(archive._load_metadata()['bridge']['dropped'], 9)
            finally:
                archive.close()

    def test_l1_raw_commit_reopen_and_coverage(self):
        with tempfile.TemporaryDirectory(dir=ROOT) as folder:
            greeting = hello()
            greeting['feeds'].append('l1')
            row = event(1, 'l1')
            row['raw'] = 'Message=L1DB,Symbol=A.BL,BidPrice=bad,AskPrice=28.63'
            row['fields'] = dict(Message='L1DB', Symbol='A.BL', BidPrice='bad', AskPrice='28.63')
            archive = SessionArchive(folder, greeting)
            archive.commit_events([row])
            archive.close()
            archive = SessionArchive(folder, greeting)
            try:
                archive.commit_events([row])
                saved = archive.db.execute("SELECT feed,raw,fields_json FROM events").fetchall()
                self.assertEqual(len(saved), 1)
                self.assertEqual(saved[0][:2], ('l1', row['raw']))
                self.assertEqual(json.loads(saved[0][2]), row['fields'])
                archive.write_coverage()
                report = json.loads(next(Path(folder).glob('*/coverage_*.json')).read_text())
                self.assertEqual(report['summary']['l1']['persisted'], 1)
            finally:
                archive.close()

    def test_dated_filename_and_legacy_reconnect(self):
        with tempfile.TemporaryDirectory(dir=ROOT) as folder:
            greeting = hello()
            greeting['started_at'] = '2026-10-22T20:00:00Z'
            archive = SessionArchive(folder, greeting)
            dated = archive.path
            self.assertEqual(dated.name, '2026-10-23_040000_BJT_' + 'a'*32 + '.sqlite3')
            archive.commit_events([event(1)])
            archive.close()
            legacy = dated.with_name('a'*32 + '.sqlite3')
            dated.rename(legacy)
            archive = SessionArchive(folder, greeting)
            try:
                self.assertEqual(archive.path, legacy)
                self.assertEqual(archive.db.execute('SELECT count(*) FROM events').fetchone()[0], 1)
                self.assertFalse(dated.exists())
            finally:
                archive.close()

    def test_commit_reopen_and_dedup_preserves_raw_and_coverage(self):
        with tempfile.TemporaryDirectory(dir=ROOT) as folder:
            archive = SessionArchive(folder, hello())
            self.assertEqual(archive.commit_events([event(1), event(2, 'tos')]), 2)
            archive.close()
            archive = SessionArchive(folder, hello())
            try:
                archive.commit_events([event(1), event(2, 'tos')])
                self.assertEqual(archive.db.execute('SELECT count(*) FROM events').fetchone()[0], 2)
                self.assertEqual(archive.db.execute('SELECT sum(count) FROM coverage').fetchone()[0], 2)
                self.assertEqual(archive.db.execute('SELECT raw, fields_json FROM events WHERE seq=1').fetchone(),
                                 ('original', '{"Volume":"0","Type":"2"}'))
                archive.write_coverage()
                report = json.loads(next(Path(folder).glob('*/coverage_*.json')).read_text())
                self.assertEqual(report['storage']['layout'], 'sqlite_wal')
                self.assertEqual(report['summary']['l2']['persisted'], 1)
                self.assertEqual(archive.db.execute('PRAGMA synchronous').fetchone()[0], 2)
            finally:
                archive.close()

    def test_invalid_batch_rolls_back_events_and_coverage(self):
        with tempfile.TemporaryDirectory(dir=ROOT) as folder:
            archive = SessionArchive(folder, hello())
            try:
                with self.assertRaises(ValueError):
                    archive.commit_events([event(2), event(1)])
                self.assertEqual(archive.db.execute('SELECT count(*) FROM events').fetchone()[0], 0)
                self.assertEqual(archive.db.execute('SELECT count(*) FROM coverage').fetchone()[0], 0)
            finally:
                archive.close()

    def test_metadata_and_gaps_survive_worker_restart(self):
        with tempfile.TemporaryDirectory(dir=ROOT) as folder:
            archive = SessionArchive(folder, hello())
            archive.update_metadata(dict(type='metadata', bridge={'dropped': 3}, subscriptions=[], transport={}))
            archive.close()
            archive = SessionArchive(folder, hello())
            try:
                self.assertEqual(archive.metadata['bridge']['dropped'], 3)
            finally:
                archive.close()


class BridgeTests(unittest.TestCase):
    def test_close_interrupts_long_ack_timeout(self):
        with tempfile.TemporaryDirectory(dir=ROOT) as folder:
            bridge = self.make_bridge(folder, ack_timeout=30)
            sock = socket.create_connection(('127.0.0.1', bridge.port), timeout=2)
            try:
                receive_frame(sock)  # deliberately never send ready
                started = time.monotonic()
                bridge.close()
                self.assertLess(time.monotonic()-started, 2)
                self.assertFalse(bridge._thread.is_alive())
            finally:
                sock.close()

    def test_callbacks_do_not_wait_for_sender_lock(self):
        with tempfile.TemporaryDirectory(dir=ROOT) as folder:
            bridge = self.make_bridge(folder)
            finished = threading.Event()
            try:
                with bridge._condition:
                    worker = threading.Thread(target=lambda: (bridge.record('A.BL', 'one', {}), finished.set()))
                    worker.start()
                    self.assertTrue(finished.wait(1), 'Callback waited for sender lock')
                worker.join(2)
                self.assertEqual(bridge.snapshot()['accepted'], 1)
            finally:
                bridge.close()

    def test_parallel_admission_respects_shared_capacity_and_ids(self):
        from callback_diagnostics import begin, finish
        with tempfile.TemporaryDirectory(dir=ROOT) as folder:
            bridge = self.make_bridge(folder, capacity=1000, max_bytes=1024*1024)
            threads = []
            def produce(port):
                for i in range(100):
                    started = begin(port)
                    bridge.record('A.BL', str(i), {})
                    finish({}, started)
            try:
                for port in range(32):
                    thread = threading.Thread(target=produce, args=(7000+port,))
                    thread.start()
                    threads.append(thread)
                for thread in threads:
                    thread.join(5)
                    self.assertFalse(thread.is_alive())
                state = bridge.snapshot()
                self.assertEqual(state['accepted']+state['dropped'], 3200)
                self.assertEqual(state['accepted'], 1000)
                self.assertLessEqual(state['buffer_bytes'], state['max_bytes'])
                seqs = [event['event_seq'] for _, event in bridge._pending]
                self.assertEqual(seqs, sorted(set(seqs)))
            finally:
                bridge.close()

    def test_credits_are_released_only_after_valid_ack(self):
        with tempfile.TemporaryDirectory(dir=ROOT) as folder:
            bridge = self.make_bridge(folder, max_bytes=1024)
            try:
                self.assertTrue(bridge.record('A.BL', 'one', {}))
                sock, greeting = self.connect(bridge)
                try:
                    batch = self.next_events(sock)
                    self.assertFalse(bridge.record('A.BL', 'two', {}))
                    send_frame(sock, dict(type='ack', session_id=greeting['session_id'], seq=batch[-1]['event_seq']))
                    self.assertTrue(wait_for(lambda: bridge.snapshot()['acked'] == 1))
                    self.assertTrue(bridge.record('A.BL', 'three', {}))
                finally:
                    sock.close()
            finally:
                bridge.close()

    def test_slow_coverage_renderer_does_not_delay_next_ack(self):
        with tempfile.TemporaryDirectory(dir=ROOT) as folder:
            server, client = socket.socketpair()
            server.settimeout(2)
            client.settimeout(2)
            stop = threading.Event()
            entered, release = threading.Event(), threading.Event()
            failures = []
            original = SessionArchive.render_coverage
            def slow(view, *args):
                entered.set()
                release.wait(5)
                return original(view, *args)
            def run():
                try:
                    with client:
                        consume_connection(client, folder, stop, report_interval=0.01)
                except Exception as exc:
                    failures.append(exc)
            with patch.object(SessionArchive, 'render_coverage', slow):
                worker = threading.Thread(target=run)
                worker.start()
                try:
                    send_frame(server, hello())
                    self.assertEqual(receive_frame(server)['type'], 'ready')
                    send_frame(server, dict(type='events', events=[event(1)]))
                    self.assertEqual(receive_frame(server)['seq'], 1)
                    self.assertTrue(entered.wait(2))
                    send_frame(server, dict(type='events', events=[event(2)]))
                    self.assertEqual(receive_frame(server)['seq'], 2)
                finally:
                    release.set()
                    stop.set()
                    try:
                        send_frame(server, dict(type='heartbeat', bridge={}))
                    except OSError:
                        pass
                    worker.join(5)
                    server.close()
                self.assertFalse(worker.is_alive())
                self.assertEqual(failures, [])

    def make_bridge(self, folder, **kwargs):
        return RecordingBridge(folder, ['A.BL', 'GGI U.BL'], port=0, drain_timeout=0, **kwargs)

    def connect(self, bridge):
        sock = socket.create_connection(('127.0.0.1', bridge.port), timeout=2)
        sock.settimeout(3)
        greeting = receive_frame(sock)
        send_frame(sock, dict(type='ready', version=1))
        return sock, greeting

    def next_events(self, sock):
        for _ in range(10):
            frame = receive_frame(sock)
            if frame['type'] == 'events':
                return frame['events']
            if frame['type'] == 'heartbeat':
                send_frame(sock, dict(type='alive'))
        self.fail('No event batch')

    def test_offline_buffer_is_bounded_and_nonblocking_with_explicit_gaps(self):
        with tempfile.TemporaryDirectory(dir=ROOT) as folder:
            bridge = self.make_bridge(folder, capacity=2)
            try:
                # A market callback must neither serialize JSON nor open files.
                with patch('recording_ipc.json.dumps', side_effect=AssertionError('callback JSON')), patch.object(Path, 'open', side_effect=AssertionError('callback file IO')):
                    self.assertTrue(bridge.record('A.BL', 'one', {}))
                    self.assertTrue(bridge.record('GGI U.BL', 'two', {}, feed='tos'))
                    self.assertFalse(bridge.record('A.BL', 'three', {}))
                    self.assertFalse(bridge.record('A.BL', 'four', {}))
                status = bridge.snapshot()
                self.assertEqual(status['dropped'], 2)
                self.assertEqual(status['queue_depth'], 2)
                self.assertEqual(status['gap_ranges'][0]['first_seq'], 3)
                self.assertEqual(status['gap_ranges'][0]['last_seq'], 4)
            finally:
                bridge.close()

    def test_commit_before_disconnect_replays_but_archive_is_not_duplicated(self):
        with tempfile.TemporaryDirectory(dir=ROOT) as folder:
            bridge = self.make_bridge(folder)
            try:
                bridge.record('A.BL', 'same', {'Volume': '0'})
                sock, greeting = self.connect(bridge)
                batch = self.next_events(sock)
                archive = SessionArchive(folder, greeting)
                archive.commit_events(batch)
                archive.close()
                sock.close()  # Crash after commit, BEFORE sending ACK.
                self.assertTrue(wait_for(lambda: not bridge.snapshot()['connected']))
                self.assertEqual(bridge.snapshot()['queue_depth'], 1)
                sock, same_greeting = self.connect(bridge)
                try:
                    self.assertEqual(same_greeting, greeting)
                    resent = self.next_events(sock)
                    self.assertEqual(resent, batch)
                    archive = SessionArchive(folder, same_greeting)
                    try:
                        seq = archive.commit_events(resent)
                        self.assertEqual(archive.db.execute('SELECT count(*) FROM events').fetchone()[0], 1)
                        self.assertEqual(archive.db.execute('SELECT sum(count) FROM coverage').fetchone()[0], 1)
                    finally:
                        archive.close()
                    send_frame(sock, dict(type='ack', session_id=bridge.session_id, seq=seq))
                    self.assertTrue(wait_for(lambda: bridge.snapshot()['acked'] == 1))
                finally:
                    sock.close()
            finally:
                bridge.close()

    def test_wrong_ack_does_not_discard_buffer(self):
        with tempfile.TemporaryDirectory(dir=ROOT) as folder:
            bridge = self.make_bridge(folder)
            try:
                bridge.record('A.BL', 'raw', {})
                sock, _ = self.connect(bridge)
                try:
                    self.next_events(sock)
                    send_frame(sock, dict(type='ack', session_id=bridge.session_id, seq=999))
                    self.assertTrue(wait_for(lambda: not bridge.snapshot()['connected']))
                    self.assertEqual(bridge.snapshot()['queue_depth'], 1)
                finally:
                    sock.close()
            finally:
                bridge.close()

    def test_worker_restart_keeps_hub_session_and_drains_offline_arrivals(self):
        with tempfile.TemporaryDirectory(dir=ROOT) as folder:
            bridge = self.make_bridge(folder)
            failures = []
            def run_worker(stop):
                try:
                    with socket.create_connection(('127.0.0.1', bridge.port), timeout=3) as sock:
                        sock.settimeout(3)
                        consume_connection(sock, folder, stop, report_interval=0.05)
                except Exception as exc:
                    failures.append(exc)
            try:
                session = bridge.session_id
                stop = threading.Event()
                worker = threading.Thread(target=run_worker, args=(stop,))
                worker.start()
                bridge.record('A.BL', 'before', {})
                self.assertTrue(wait_for(lambda: bridge.snapshot()['acked'] == 1))
                stop.set()
                worker.join(4)
                self.assertFalse(worker.is_alive())
                self.assertTrue(wait_for(lambda: not bridge.snapshot()['connected']))
                bridge.record('A.BL', 'during', {})
                bridge.record('GGI U.BL', 'during', {}, feed='tos')
                stop2 = threading.Event()
                worker2 = threading.Thread(target=run_worker, args=(stop2,))
                worker2.start()
                self.assertTrue(wait_for(lambda: bridge.snapshot()['acked'] == 3))
                stop2.set()
                worker2.join(4)
                self.assertFalse(worker2.is_alive())
                self.assertEqual(bridge.session_id, session)
                self.assertFalse(failures, failures)
                archive = SessionArchive(folder, dict(type='hello', version=1, session_id=session,
                    started_at=bridge.started_at, symbols=sorted(bridge.symbols), feeds=sorted(bridge.feeds)))
                try:
                    self.assertEqual(archive.db.execute('SELECT count(*) FROM events').fetchone()[0], 3)
                finally:
                    archive.close()
            finally:
                bridge.close()

    def test_byte_budget_and_final_status_expose_unacknowledged_events(self):
        with tempfile.TemporaryDirectory(dir=ROOT) as folder:
            bridge = self.make_bridge(folder, max_bytes=1000)
            self.assertFalse(bridge.record('A.BL', 'x'*100, {}))
            self.assertTrue(bridge.record('A.BL', 'x', {}))
            bridge.close()
            report = json.loads((Path(folder)/'hub_recording_status.json').read_text())
            self.assertEqual(report['queue_depth'], 1)
            self.assertEqual(report['dropped'], 1)
            self.assertFalse(bridge.record('A.BL', 'after', {}))

    def test_status_disk_failure_does_not_stop_the_bridge(self):
        with tempfile.TemporaryDirectory(dir=ROOT) as folder:
            bridge = self.make_bridge(folder)
            try:
                with patch('recording_ipc.atomic_json', side_effect=OSError('disk full')):
                    with self.assertLogs('recording_ipc', level='ERROR'):
                        bridge.write_coverage()
                bridge.check_health()
                self.assertTrue(bridge.record('A.BL', 'still receiving', {}))
            finally:
                bridge.close()

    def test_failed_commit_is_not_acknowledged_and_retry_can_recover(self):
        with tempfile.TemporaryDirectory(dir=ROOT) as folder:
            bridge = self.make_bridge(folder)
            failures = []
            def failing_worker():
                try:
                    with socket.create_connection(('127.0.0.1', bridge.port), timeout=3) as sock:
                        consume_connection(sock, folder, threading.Event())
                except sqlite3.OperationalError as exc:
                    failures.append(str(exc))
            try:
                bridge.record('A.BL', 'not yet durable', {})
                with patch.object(SessionArchive, 'commit_events', side_effect=sqlite3.OperationalError('disk full')):
                    worker = threading.Thread(target=failing_worker)
                    worker.start()
                    worker.join(4)
                    self.assertFalse(worker.is_alive())
                self.assertEqual(failures, ['disk full'])
                self.assertEqual(bridge.snapshot()['acked'], 0)
                self.assertEqual(bridge.snapshot()['queue_depth'], 1)
                sock, greeting = self.connect(bridge)
                try:
                    archive = SessionArchive(folder, greeting)
                    try:
                        seq = archive.commit_events(self.next_events(sock))
                    finally:
                        archive.close()
                    send_frame(sock, dict(type='ack', session_id=bridge.session_id, seq=seq))
                    self.assertTrue(wait_for(lambda: bridge.snapshot()['acked'] == 1))
                finally:
                    sock.close()
            finally:
                bridge.close()

    def test_real_worker_process_can_restart_without_restarting_bridge(self):
        with tempfile.TemporaryDirectory(dir=ROOT) as folder:
            bridge = self.make_bridge(folder)
            process = None
            def start_worker():
                return subprocess.Popen([sys.executable, str(ROOT/'market_recording_worker.py'),
                    '--port', str(bridge.port), '--output', folder, '--report-interval', '0.1'],
                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                    creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0))
            try:
                process = start_worker()
                for i in range(200):
                    bridge.record('A.BL', str(i), {})
                self.assertTrue(wait_for(lambda: bridge.snapshot()['acked'] == 200, 8))
                process.terminate()
                process.wait(timeout=4)
                self.assertTrue(wait_for(lambda: not bridge.snapshot()['connected']))
                for i in range(200, 400):
                    bridge.record('A.BL', str(i), {})
                process = start_worker()
                self.assertTrue(wait_for(lambda: bridge.snapshot()['acked'] == 400, 8))
                process.terminate()
                process.wait(timeout=4)
                archive = SessionArchive(folder, dict(type='hello', version=1, session_id=bridge.session_id,
                    started_at=bridge.started_at, symbols=sorted(bridge.symbols), feeds=sorted(bridge.feeds)))
                try:
                    self.assertEqual(archive.db.execute('SELECT count(*) FROM events').fetchone()[0], 400)
                    self.assertEqual(archive.db.execute('SELECT sum(count) FROM coverage').fetchone()[0], 400)
                    self.assertEqual([row[0] for row in archive.db.execute('SELECT raw FROM events ORDER BY seq')],
                                     [str(i) for i in range(400)])
                finally:
                    archive.close()
            finally:
                if process and process.poll() is None:
                    process.terminate()
                    process.wait(timeout=4)
                bridge.close()


if __name__ == '__main__':
    unittest.main()
