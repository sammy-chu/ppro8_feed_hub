import sqlite3
import json
import socket
import threading
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from market_recording_worker import GroupedArchive, DualArchive, consume_connection, load_symbol_groups
from realtime_replay_recorder import ReplaySink, ReplayOutputLock, recover_output
from recording_ipc import send_frame, receive_frame


class GroupedRecordingTests(unittest.TestCase):
    def dual_fixture(self):
        greeting = dict(type='hello', version=1, session_id='c'*32,
                        started_at='2026-11-05T00:00:00+00:00',
                        symbols=['AAC+.BL', 'B.TR'], feeds=['l2'])
        rows = [dict(event_seq=i, symbol=symbol, feed='l2', received_ns=1793836800000000000+i,
                     raw='original', fields=dict(Side='B', Price='10', Volume='2'))
                for i, symbol in enumerate(greeting['symbols'], 1)]
        return greeting, rows, {'BL': {'AAC+.BL'}, 'TR': {'B.TR'}}

    def test_dual_partial_commit_retry_and_lost_ack_deduplicate_both(self):
        greeting, rows, groups = self.dual_fixture()
        with tempfile.TemporaryDirectory() as tmp:
            raw_root, replay_root = Path(tmp)/'raw', Path(tmp)/'replay'
            raw = GroupedArchive(raw_root, greeting, groups)
            sink = ReplaySink(replay_root, greeting)
            archive = DualArchive(raw, sink)
            try:
                # First raw group committed, second failed: no replay commit.
                with patch.object(raw.archives[1], 'commit_events', side_effect=OSError('raw disk')):
                    with self.assertRaises(OSError):
                        archive.commit_events(rows)
                self.assertEqual(sink.recorder.db.execute('SELECT count(*) FROM pending').fetchone()[0], 0)
                # Both raw groups now committed, but replay queue failed.
                with patch.object(sink, 'commit_events', side_effect=OSError('replay disk')):
                    with self.assertRaises(OSError):
                        archive.commit_events(rows)
            finally:
                archive.close()
            # Restart after partial commit; then simulate lost ACK by replaying
            # the successful batch again before publication.
            raw = GroupedArchive(raw_root, greeting, groups)
            sink = ReplaySink(replay_root, greeting)
            archive = DualArchive(raw, sink)
            try:
                self.assertEqual(archive.commit_events(rows), 2)
                self.assertEqual(archive.commit_events(rows), 2)
                for child in raw.archives:
                    self.assertEqual(child.db.execute('SELECT count(*) FROM events').fetchone()[0], 1)
                    self.assertEqual(child.db.execute('SELECT sum(count) FROM coverage').fetchone()[0], 1)
                self.assertEqual(sink.recorder.db.execute('SELECT count(*) FROM pending').fetchone()[0], 2)
            finally:
                archive.close(flush=True)
            manifests = list(replay_root.rglob('manifest.json'))
            self.assertEqual(len(manifests), 2)
            for p in manifests:
                self.assertEqual(json.loads(p.read_text())['counts']['l2_exported'], 1)

    def test_dual_ipc_ack_requires_both_durable_destinations(self):
        greeting, rows, groups = self.dual_fixture()
        for fail in [False, True]:
            with self.subTest(replay_commit_failure=fail), tempfile.TemporaryDirectory() as tmp:
                raw_root, replay_root = Path(tmp)/'raw', Path(tmp)/'replay'
                server, client = socket.socketpair()
                server.settimeout(5)
                client.settimeout(5)
                stop = threading.Event()
                errors = []
                def run():
                    with client:
                        try:
                            consume_connection(client, raw_root, stop, groups=groups,
                                               replay_output=replay_root)
                        except Exception as exc:
                            errors.append(exc)
                from contextlib import nullcontext
                context = patch.object(ReplaySink, 'commit_events', side_effect=OSError('queue disk')) if fail else nullcontext()
                with context:
                    worker = threading.Thread(target=run)
                    worker.start()
                    try:
                        send_frame(server, greeting)
                        self.assertEqual(receive_frame(server), dict(type='ready', version=1))
                        send_frame(server, dict(type='events', events=rows))
                        if fail:
                            with self.assertRaises(EOFError):
                                receive_frame(server)
                        else:
                            self.assertEqual(receive_frame(server), dict(type='ack', session_id=greeting['session_id'], seq=2))
                            for p in raw_root.glob('*/ipc_sessions/*.sqlite3'):
                                with sqlite3.connect(p) as db:
                                    self.assertEqual(db.execute('SELECT count(*) FROM events').fetchone()[0], 1)
                                db.close()
                            with sqlite3.connect(next((replay_root/'.recorder').glob('*.sqlite3'))) as db:
                                self.assertEqual(db.execute('SELECT count(*) FROM pending').fetchone()[0], 2)
                            db.close()
                            stop.set()
                            send_frame(server, dict(type='heartbeat', bridge={}))
                        worker.join(5)
                        self.assertFalse(worker.is_alive())
                        self.assertEqual(bool(errors), fail)
                    finally:
                        stop.set()
                        server.close()
                        worker.join(5)

    def test_shared_replay_lock_and_old_session_recovery(self):
        greeting, rows, _ = self.dual_fixture()
        with tempfile.TemporaryDirectory() as tmp:
            with ReplayOutputLock(tmp):
                with self.assertRaises(OSError):
                    with ReplayOutputLock(tmp):
                        pass
                sink = ReplaySink(tmp, greeting)
                sink.commit_events(rows)
                sink.close()  # disconnect retains the pending queue
                recover_output(tmp)
            self.assertEqual(len(list(Path(tmp).rglob('manifest.json'))), 2)

    def test_publisher_failure_prevents_further_commits_and_closes_raw(self):
        greeting, rows, groups = self.dual_fixture()
        with tempfile.TemporaryDirectory() as tmp:
            raw = GroupedArchive(Path(tmp)/'raw', greeting, groups)
            sink = ReplaySink(Path(tmp)/'replay', greeting)
            archive = DualArchive(raw, sink)
            sink.errors.append(OSError('publish disk'))
            with self.assertRaises(RuntimeError):
                archive.commit_events(rows)
            for child in raw.archives:
                self.assertEqual(child.db.execute('SELECT count(*) FROM events').fetchone()[0], 0)
            with self.assertRaises(RuntimeError):
                archive.close()
            with self.assertRaises(sqlite3.ProgrammingError):
                raw.archives[0].db.execute('SELECT 1')

    def test_split_and_partial_commit_retry(self):
        greeting = dict(type='hello', version=1, session_id='a' * 32,
                        started_at='2026-10-28T00:00:00+00:00',
                        symbols=['A.BL', 'B.TR'], feeds=['l1', 'l2', 'tos'])
        events = [dict(event_seq=i, symbol=symbol, feed=feed, received_ns=1793145600000000000,
                       raw='original', fields={})
                  for i, (symbol, feed) in enumerate(
                      [(s, f) for s in greeting['symbols'] for f in greeting['feeds']], 1)]
        groups = {'BL': {'A.BL'}, 'TR': {'B.TR'}}
        with tempfile.TemporaryDirectory() as folder:
            archive = GroupedArchive(folder, greeting, groups)
            with patch.object(archive.archives[1], 'commit_events', side_effect=sqlite3.OperationalError('disk')):
                with self.assertRaises(sqlite3.OperationalError):
                    archive.commit_events(events)
            archive.close()
            archive = GroupedArchive(folder, greeting, groups)
            try:
                self.assertEqual(archive.commit_events(events), 6)
                archive.commit_events(events)
                archive.write_coverage()
                for child, symbol in zip(archive.archives, greeting['symbols']):
                    self.assertEqual(child.db.execute('SELECT DISTINCT symbol FROM events').fetchall(), [(symbol,)])
                    self.assertEqual(child.db.execute('SELECT count(*) FROM events').fetchone()[0], 3)
                    self.assertEqual(child.db.execute('SELECT sum(count) FROM coverage').fetchone()[0], 3)
                self.assertEqual(len(list(Path(folder).glob('*/ipc_sessions/*.sqlite3'))), 2)
            finally:
                archive.close()

    def test_unmapped_symbol_rejected(self):
        with tempfile.TemporaryDirectory() as folder:
            with self.assertRaises(ValueError):
                GroupedArchive(folder, {'symbols': ['MISSING']}, {'BL': {'A.BL'}})

    def test_file_loading(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / 'BL.txt'
            path.write_text('\ufeffa.bl,extra\n#comment\nA.BL\n', encoding='utf-8')
            self.assertEqual(load_symbol_groups([path]), {'BL': {'A.BL'}})


if __name__ == '__main__':
    unittest.main()
