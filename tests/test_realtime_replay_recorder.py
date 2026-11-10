import json
from pathlib import Path
import tempfile
import unittest
import socket
import threading
import time
from types import SimpleNamespace
from unittest.mock import patch

import realtime_replay_recorder as live
from export_replay_day import export_day
from replay_data import parse_time
from recording_ipc import receive_frame, send_frame


HELLO = dict(type='hello', version=1, session_id='a'*32,
             started_at='2026-11-02T00:00:00+00:00',
             symbols=['AAC+.BL', 'X.BL'], feeds=['l1', 'l2', 'tos'])


def event(seq, feed='l2', fields=None, symbol='AAC+.BL', day='2026-11-02', delta=0):
    return dict(event_seq=seq, symbol=symbol, feed=feed,
                received_ns=parse_time(day+'T12:00:00+08:00')+seq*10**9+delta,
                fields=fields if fields is not None else dict(Side='B', Price='10', Volume='5'), raw='raw')


class RealtimeRecorderTests(unittest.TestCase):
    def test_checkpoint_before_cleanup_recovers_without_duplicate_publication(self):
        with tempfile.TemporaryDirectory() as tmp:
            r = live.ReplayRecorder(tmp, HELLO, recover=False)
            r.commit_events([event(1), event(2)])
            with patch.object(r, 'cleanup', side_effect=OSError('crash after checkpoint')):
                with self.assertRaises(OSError):
                    r.flush()
            self.assertEqual(r.pending_count(), 0)
            self.assertEqual(r.db.execute('SELECT count(*) FROM pending').fetchone()[0], 2)
            r.close()
            r = live.ReplayRecorder(tmp, HELLO)
            try:
                self.assertEqual(r.pending_count(), 0)
                self.assertEqual(r.db.execute('SELECT count(*) FROM pending').fetchone()[0], 0)
                path = next(Path(tmp).rglob('manifest.json'))
                m = json.loads(path.read_text())
                self.assertEqual(m['counts']['l2_exported'], 2)
                self.assertEqual(len(m['chunks']), 1)
            finally:
                r.close()

    def test_ingest_and_publisher_share_single_prioritized_writer(self):
        with tempfile.TemporaryDirectory() as tmp:
            initial = live.ReplayRecorder(tmp, HELLO, recover=False)
            initial.close()
            done = threading.Event()
            failures = []
            def receive():
                r = live.ReplayRecorder(tmp, HELLO, recover=False)
                try:
                    for start in range(1, 2001, 100):
                        r.commit_events([event(seq) for seq in range(start, start+100)])
                        time.sleep(.002)
                except Exception as exc:
                    failures.append(exc)
                finally:
                    r.close()
                    done.set()
            worker = threading.Thread(target=receive)
            worker.start()
            publisher = live.ReplayRecorder(tmp, HELLO, recover=False)
            try:
                deadline = time.monotonic()+15
                while time.monotonic() < deadline:
                    publisher.flush()
                    if done.is_set() and publisher.pending_count() == 0:
                        break
                    time.sleep(.002)
                worker.join(3)
                self.assertFalse(worker.is_alive())
                self.assertEqual(failures, [])
                self.assertEqual(publisher.pending_count(), 0)
                path = next(Path(tmp).rglob('manifest.json'))
                self.assertEqual(json.loads(path.read_text())['counts']['l2_exported'], 2000)
            finally:
                worker.join(5)
                publisher.close()

    def test_foreground_commit_has_priority_over_waiting_cleanup(self):
        coordinator = live.QueueWrites()
        foreground_waiting = threading.Event()
        order = []
        def foreground():
            foreground_waiting.set()
            with coordinator.transaction():
                order.append('foreground')
        def background():
            with coordinator.transaction(background=True):
                order.append('background')
        with coordinator.transaction(background=True):
            bg = threading.Thread(target=background)
            fg = threading.Thread(target=foreground)
            bg.start()
            fg.start()
            self.assertTrue(foreground_waiting.wait(1))
            deadline = time.monotonic()+1
            while coordinator.foreground == 0 and time.monotonic() < deadline:
                time.sleep(.001)
            self.assertEqual(coordinator.foreground, 1)
        fg.join(2)
        bg.join(2)
        self.assertEqual(order, ['foreground', 'background'])

    def test_historical_recovery_yields_to_live_backlog(self):
        with tempfile.TemporaryDirectory() as tmp:
            old = live.ReplayRecorder(tmp, HELLO, recover=False)
            old.commit_events([event(1)])
            old.close()
            active_hello = dict(HELLO, session_id='b'*32)
            active = live.ReplayRecorder(tmp, active_hello, recover=False)
            active.commit_events([event(1)])
            recovery = live.BackgroundRecovery(tmp, active_hello['session_id'], max_live_pending=1)
            visited = threading.Event()
            original = live.ReplayRecorder.flush_package
            def observe(recorder, *args):
                if recorder.session == HELLO['session_id']:
                    visited.set()
                return original(recorder, *args)
            try:
                with patch.object(live.ReplayRecorder, 'flush_package', observe):
                    recovery.start()
                    self.assertFalse(visited.wait(1.3))
                    active.flush()
                    self.assertTrue(visited.wait(3))
                    recovery.close()
                manifests = list(Path(tmp).rglob('manifest.json'))
                self.assertEqual(len(manifests), 2)
            finally:
                recovery.close()
                active.close()

    def test_worker_ack_continues_during_blocked_historical_recovery(self):
        from market_recording_worker import consume_connection
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp)/'replay'
            old = live.ReplayRecorder(output, HELLO, recover=False)
            old.commit_events([event(1)])
            old.close()
            active_hello = dict(HELLO, session_id='b'*32)
            server, client = socket.socketpair()
            server.settimeout(5)
            client.settimeout(5)
            stop, entered, release = threading.Event(), threading.Event(), threading.Event()
            failures = []
            original = live.ReplayRecorder.flush_package
            def slow_old(recorder, *args):
                if recorder.session == HELLO['session_id']:
                    entered.set()
                    release.wait(5)
                return original(recorder, *args)
            def run():
                try:
                    with client:
                        consume_connection(client, Path(tmp)/'raw', stop, replay_output=output,
                                           replay_options=dict(max_pending=1, flush_interval=0.1))
                except Exception as exc:
                    failures.append(exc)
            with patch.object(live.ReplayRecorder, 'flush_package', slow_old):
                worker = threading.Thread(target=run)
                worker.start()
                try:
                    send_frame(server, active_hello)
                    self.assertEqual(receive_frame(server)['type'], 'ready')
                    send_frame(server, dict(type='events', events=[event(1)]))
                    self.assertEqual(receive_frame(server)['seq'], 1)
                    self.assertTrue(entered.wait(3))
                    send_frame(server, dict(type='events', events=[event(2)]))
                    self.assertEqual(receive_frame(server)['seq'], 2)
                finally:
                    stop.set()
                    release.set()
                    try:
                        send_frame(server, dict(type='heartbeat', bridge={}))
                    except OSError:
                        pass
                    worker.join(5)
                    server.close()
                self.assertFalse(worker.is_alive())
                self.assertEqual(failures, [])

    def test_publication_round_excludes_new_arrivals_and_counts_queue(self):
        with tempfile.TemporaryDirectory() as tmp:
            first = live.ReplayRecorder(tmp, HELLO, recover=False)
            second = live.ReplayRecorder(tmp, HELLO, recover=False)
            try:
                first.commit_events([event(1)])
                original = live.publish
                added = []
                def during_publish(path, value):
                    if not added:
                        second.commit_events([event(2)])
                        added.append(True)
                    original(path, value)
                with patch.object(live, 'publish', side_effect=during_publish):
                    stats = first.flush()
                self.assertEqual(stats['events'], 1)
                self.assertEqual(stats['pending'], 1)
                self.assertEqual(first.flush()['events'], 1)
                self.assertEqual(second.pending_count(), 0)
            finally:
                second.close()
                first.close()

    def test_existing_queue_gets_pending_counter_on_upgrade(self):
        with tempfile.TemporaryDirectory() as tmp:
            r = live.ReplayRecorder(tmp, HELLO, recover=False)
            r.commit_events([event(1), event(2)])
            with r.db:
                r.db.execute("DELETE FROM metadata WHERE key='pending_count'")
            r.close()
            r = live.ReplayRecorder(tmp, HELLO, recover=False)
            try:
                self.assertEqual(r.pending_count(), 2)
                r.commit_events([event(1), event(2)])
                self.assertEqual(r.pending_count(), 2)
                r.flush()
                self.assertEqual(r.pending_count(), 0)
            finally:
                r.close()

    def test_reusable_sink_publishes_in_background_and_continues(self):
        with tempfile.TemporaryDirectory() as tmp:
            sink = live.ReplaySink(tmp, HELLO, max_pending=1)
            try:
                for seq in (1, 2):
                    sink.commit_events([event(seq)])
                    deadline = time.monotonic()+5
                    count = 0
                    while time.monotonic() < deadline:
                        sink.check_health()
                        manifests = list(Path(tmp).rglob('manifest.json'))
                        if manifests:
                            count = json.loads(manifests[0].read_text())['counts']['l2_exported']
                            if count == seq:
                                break
                        time.sleep(0.01)
                    self.assertEqual(count, seq)
                self.assertFalse(sink.stop.is_set())
            finally:
                sink.close(flush=True)

    def test_ipc_ack_durable_before_publish_and_clean_stop(self):
        with tempfile.TemporaryDirectory() as tmp:
            server, client = socket.socketpair()
            server.settimeout(5)
            client.settimeout(5)
            stop = threading.Event()
            errors = []
            args = SimpleNamespace(timezone='+08:00', chunk_seconds=60, max_events=20000,
                                   max_pending=50000, flush_interval=60)
            def run():
                try:
                    live.consume(client, tmp, stop, args)
                except BaseException as exc:
                    errors.append(exc)
            worker = threading.Thread(target=run)
            worker.start()
            try:
                send_frame(server, HELLO)
                self.assertEqual(receive_frame(server), dict(type='ready', version=1))
                send_frame(server, dict(type='events', events=[event(1)]))
                self.assertEqual(receive_frame(server), dict(type='ack', session_id=HELLO['session_id'], seq=1))
                # ACK is backed by the on-disk queue even before JSON publication.
                import sqlite3
                with sqlite3.connect(next((Path(tmp)/'.recorder').glob('*.sqlite3'))) as db:
                    self.assertEqual(db.execute('SELECT count(*) FROM pending').fetchone()[0], 1)
                db.close()
                stop.set()
                send_frame(server, dict(type='heartbeat', bridge={}))
                # Consumer may observe stop before reading the heartbeat.
                worker.join(5)
                self.assertFalse(worker.is_alive())
                self.assertEqual(errors, [])
                m = json.loads(next(Path(tmp).rglob('manifest.json')).read_text())
                self.assertEqual(m['counts']['l2_exported'], 1)
            finally:
                stop.set()
                server.close()
                client.close()
                worker.join(5)

    def test_restart_dedup_and_state_continuity(self):
        with tempfile.TemporaryDirectory() as tmp:
            r = live.ReplayRecorder(tmp, HELLO, max_events=1)
            rows = [event(1, 'l1', dict(BidPrice='9', AskPrice='10')), event(2),
                    event(3, 'l1', dict(BidPrice='9.5')),
                    event(4, 'tos', dict(Price='10', Size='2', Type='0'))]
            self.assertEqual(r.commit_events(rows), 4)
            r.flush()
            r.close()
            r = live.ReplayRecorder(tmp, HELLO, max_events=1)
            r.commit_events(rows)
            r.flush()
            r.close()
            manifest_file = next(Path(tmp).rglob('manifest.json'))
            m = json.loads(manifest_file.read_text())
            chunks = [json.loads((manifest_file.parent/c['file']).read_text()) for c in m['chunks']]
            self.assertEqual(len(chunks), 4)
            self.assertEqual(chunks[2]['initial_book'], [dict(side='B', price=10, mmid='', volume=5)])
            self.assertEqual(chunks[3]['initial_l1']['bid'], 9.5)
            self.assertEqual(chunks[3]['initial_l1']['ask'], 10)
            self.assertEqual(m['counts'], dict(l1_exported=2, l2_exported=1, tos_exported=1))
            self.assertEqual(m['symbol'], 'AAC+.BL')

    def test_crash_after_manifest_before_commit_recovers_exactly_once(self):
        with tempfile.TemporaryDirectory() as tmp:
            r = live.ReplayRecorder(tmp, HELLO)
            r.commit_events([event(1), event(2)])
            original = live.publish
            def fail(path, value):
                original(path, value)
                if path.name == 'manifest.json':
                    raise OSError('simulated crash after replacement')
            with patch.object(live, 'publish', side_effect=fail):
                with self.assertRaises(OSError):
                    r.flush()
            r.close()
            r = live.ReplayRecorder(tmp, HELLO)
            self.assertEqual(r.db.execute('SELECT count(*) FROM pending').fetchone()[0], 0)
            r.close()
            m = json.loads(next(Path(tmp).rglob('manifest.json')).read_text())
            self.assertEqual(len(m['chunks']), 1)
            self.assertEqual(m['chunks'][0]['event_count'], 2)
            self.assertEqual(m['counts']['l2_exported'], 2)

    def test_dates_and_sessions_reset_book(self):
        with tempfile.TemporaryDirectory() as tmp:
            r = live.ReplayRecorder(tmp, HELLO)
            r.commit_events([event(1), event(2, day='2026-11-03')])
            r.flush()
            r.close()
            r = live.ReplayRecorder(tmp, dict(HELLO, session_id='b'*32))
            r.commit_events([event(1)])
            r.flush()
            r.close()
            manifests = list(Path(tmp).rglob('manifest.json'))
            self.assertEqual(len(manifests), 3)
            for path in manifests:
                m = json.loads(path.read_text())
                c = json.loads((path.parent/m['chunks'][0]['file']).read_text())
                self.assertEqual(c['initial_book'], [])

    def test_invalid_and_excluded_counted_and_removed_from_queue(self):
        with tempfile.TemporaryDirectory() as tmp:
            r = live.ReplayRecorder(tmp, HELLO)
            r.commit_events([event(1, 'tos', dict(Price='10', Size='1', Type='1')),
                             event(2, fields=dict(Side='B', Price='NaN', Volume='2'))])
            r.flush()
            self.assertEqual(r.db.execute('SELECT count(*) FROM pending').fetchone()[0], 0)
            m = json.loads(next(Path(tmp).rglob('manifest.json')).read_text())
            self.assertEqual(m['counts'], dict(tos_excluded=1, l2_invalid=1))
            self.assertEqual(m['chunks'], [])
            r.close()

    def test_validation_rolls_back_batch_and_configuration(self):
        with tempfile.TemporaryDirectory() as tmp:
            r = live.ReplayRecorder(tmp, HELLO)
            with self.assertRaises(ValueError):
                r.commit_events([event(1), event(2, symbol='OTHER')])
            self.assertEqual(r.db.execute('SELECT count(*) FROM pending').fetchone()[0], 0)
            self.assertEqual(r.db.execute("SELECT value FROM metadata WHERE key='last_seq'").fetchone()[0], '0')
            r.close()
            with self.assertRaises(ValueError):
                live.ReplayRecorder(tmp, HELLO, max_events=1)

    def test_regressing_time_is_explicit_and_chunks_are_ordered(self):
        with tempfile.TemporaryDirectory() as tmp:
            r = live.ReplayRecorder(tmp, HELLO, max_events=1)
            rows = [event(1), event(2, delta=-5*10**9)]
            r.commit_events(rows)
            r.flush()
            r.close()
            p = next(Path(tmp).rglob('manifest.json'))
            m = json.loads(p.read_text())
            c = json.loads((p.parent/m['chunks'][1]['file']).read_text())
            payload = c['ordered_events'][0]
            self.assertEqual(payload['received_ns'], str(rows[0]['received_ns']))
            self.assertEqual(payload['original_received_ns'], str(rows[1]['received_ns']))
            self.assertEqual(m['counts']['timestamp_regressions'], 1)

    def test_live_payload_matches_offline_export(self):
        import sqlite3
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            rows = [event(1), event(2, 'l1', dict(BidPrice='9', AskPrice='10')),
                    event(3, 'tos', dict(Price='10', Size='2', Type='0')),
                    event(4, fields=dict(Side='B', Price='10', Volume='0'))]
            source = root/'source.sqlite3'
            with sqlite3.connect(source) as db:
                db.executescript('CREATE TABLE metadata(key TEXT,value TEXT); CREATE TABLE events(seq INTEGER,symbol TEXT,feed TEXT,received_ns INTEGER,fields_json TEXT);')
                db.execute('INSERT INTO metadata VALUES (?,?)', ('hello', json.dumps(HELLO)))
                for e in rows:
                    db.execute('INSERT INTO events VALUES (?,?,?,?,?)',
                               (e['event_seq'], e['symbol'], e['feed'], e['received_ns'], json.dumps(e['fields'])))
            db.close()
            export_day([source], root/'offline', 'AAC+.BL', '2026-11-02')
            r = live.ReplayRecorder(root/'live', HELLO)
            r.commit_events(rows)
            r.flush()
            r.close()
            def payloads(folder):
                p = next(folder.rglob('manifest.json'))
                m = json.loads(p.read_text())
                return [e for c in m['chunks'] for e in json.loads((p.parent/c['file']).read_text())['ordered_events']]
            self.assertEqual(payloads(root/'live'), payloads(root/'offline'))


if __name__ == '__main__':
    unittest.main()
