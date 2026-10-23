import json
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from replay_data import build_initial_book, convert_event, query_replay, list_archives, parse_time, ReplayLimitError, ExcludedTos, MAX_ERROR_EXAMPLES


def _mk_db():
    db = sqlite3.connect(':memory:')
    db.execute('CREATE TABLE events (seq INTEGER PRIMARY KEY, feed TEXT, received_ns INTEGER, fields_json TEXT, symbol TEXT)')
    return db


def _insert(db, seq, feed, received_ns, fields, symbol='AMD.BL'):
    db.execute('INSERT INTO events (seq, feed, received_ns, fields_json, symbol) VALUES (?,?,?,?,?)',
               (seq, feed, received_ns, json.dumps(fields), symbol))


def _make_archive(path, session_id, coverage_rows):
    db = sqlite3.connect(path)
    db.execute('CREATE TABLE coverage (day TEXT, symbol TEXT, feed TEXT, count INTEGER, first_ns INTEGER, last_ns INTEGER)')
    db.execute('CREATE TABLE metadata (key TEXT PRIMARY KEY, value TEXT)')
    db.execute("INSERT INTO metadata VALUES ('hello', ?)", (json.dumps({'session_id': session_id}),))
    db.executemany('INSERT INTO coverage VALUES (?,?,?,?,?,?)', coverage_rows)
    db.commit()
    db.close()


class ReplayDataTest(unittest.TestCase):
    def test_same_ns_ordered_by_seq(self):
        db = _mk_db()
        self.addCleanup(db.close)
        _insert(db, 3, 'l2', 200, {'Price': '10.0', 'Volume': '100', 'Side': 'A'})
        _insert(db, 1, 'l2', 200, {'Price': '10.1', 'Volume': '200', 'Side': 'B'})
        result = query_replay(db, 'AMD.BL', 100, 300)
        self.assertEqual([e['event_seq'] for e in result['events']], ['1', '3'])

    def test_start_inclusive_end_exclusive(self):
        db = _mk_db()
        self.addCleanup(db.close)
        for seq, ns in [(1, 100), (2, 200), (3, 300)]:
            _insert(db, seq, 'l2', ns, {'Price': '10.0', 'Volume': '100', 'Side': 'A'})
        result = query_replay(db, 'AMD.BL', 100, 300)
        self.assertEqual([e['received_ns'] for e in result['events']], ['100', '200'])

    def test_zero_volume_delete_preserved(self):
        db = _mk_db()
        self.addCleanup(db.close)
        _insert(db, 1, 'l2', 100, {'Price': '10.0', 'Volume': '0', 'Side': 'A'})
        result = query_replay(db, 'AMD.BL', 0, 200)
        self.assertEqual(len(result['events']), 1)
        self.assertEqual(result['events'][0]['volume'], 0.0)

    def test_duplicate_trades_kept(self):
        db = _mk_db()
        self.addCleanup(db.close)
        for seq, ns in [(1, 100), (2, 200)]:
            _insert(db, seq, 'tos', ns, {'Price': '10.0', 'Size': '5', 'Type': '0'})
        result = query_replay(db, 'AMD.BL', 0, 300)
        self.assertEqual(len(result['trades']), 2)

    def test_non_realtime_tos_excluded(self):
        db = _mk_db()
        self.addCleanup(db.close)
        _insert(db, 1, 'tos', 100, {'Price': '10.0', 'Size': '5', 'Type': '1'})
        result = query_replay(db, 'AMD.BL', 0, 200)
        self.assertEqual(result['trades'], [])
        self.assertEqual(result['counts'].get('tos_excluded_type_1'), 1)

    def test_bad_json_and_nan_counted(self):
        db = _mk_db()
        self.addCleanup(db.close)
        db.execute('INSERT INTO events (seq, feed, received_ns, fields_json, symbol) VALUES (?,?,?,?,?)',
                   (1, 'l2', 100, 'not-json', 'AMD.BL'))
        _insert(db, 2, 'l2', 200, {'Price': 'NaN', 'Volume': '100', 'Side': 'A'})
        result = query_replay(db, 'AMD.BL', 0, 300)
        self.assertEqual(result['events'], [])
        self.assertEqual(result['counts'].get('l2_invalid'), 2)
        self.assertEqual(len(result['error_examples']), 2)

    def test_error_examples_limited(self):
        db = _mk_db()
        self.addCleanup(db.close)
        for seq in range(1, MAX_ERROR_EXAMPLES + 5):
            db.execute('INSERT INTO events (seq, feed, received_ns, fields_json, symbol) VALUES (?,?,?,?,?)',
                       (seq, 'l2', seq, 'bad', 'AMD.BL'))
        result = query_replay(db, 'AMD.BL', 0, MAX_ERROR_EXAMPLES + 10)
        self.assertEqual(len(result['error_examples']), MAX_ERROR_EXAMPLES)
        self.assertEqual(result['counts']['l2_invalid'], MAX_ERROR_EXAMPLES + 4)

    def test_convert_event_string_identity(self):
        kind, payload = convert_event('AMD.BL', 42, 'l2', 1_793_000_000_000_000_000,
                                      json.dumps({'Price': '10.0', 'Volume': '100', 'Side': 'A', 'SequenceNumber': 7}))
        self.assertEqual(kind, 'l2')
        self.assertIsInstance(payload['event_seq'], str)
        self.assertIsInstance(payload['received_ns'], str)
        self.assertEqual(payload['event_seq'], '42')
        self.assertEqual(payload['source_sequence'], 7)

    def test_convert_event_excluded_tos(self):
        with self.assertRaises(ExcludedTos):
            convert_event('AMD.BL', 1, 'tos', 100, json.dumps({'Price': '10.0', 'Size': '5', 'Type': '1'}))

    def test_list_archives_discovers_and_isolates_errors(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _make_archive(root / 'a.sqlite3', 'a' * 32, [
                ('2026-10-22', 'AMD.BL', 'l2', 10, 100, 200),
                ('2026-10-22', 'AMD.BL', 'tos', 5, 120, 180),
                ('2026-10-23', 'AMD.BL', 'l2', 8, 300, 400),
                ('2026-10-23', 'INTC', 'l2', 3, 310, 390),
            ])
            _make_archive(root / 'b.sqlite3', 'b' * 32, [
                ('2026-10-23', 'NVDA', 'tos', 7, 500, 600),
            ])
            (root / 'broken.sqlite3').write_text('not a sqlite file', encoding='utf-8')

            result = list_archives(root)
            self.assertEqual(len(result['archives']), 2)
            self.assertEqual(len(result['errors']), 1)
            self.assertIn('broken.sqlite3', result['errors'][0]['archive'])

            a = next(x for x in result['archives'] if x['id'] == 'a' * 32)
            self.assertEqual(a['days'], ['2026-10-22', '2026-10-23'])
            amd22 = next(s for s in a['symbols'] if s['day'] == '2026-10-22' and s['symbol'] == 'AMD.BL')
            self.assertEqual(amd22['first_ns'], '100')
            self.assertEqual(amd22['last_ns'], '200')
            self.assertEqual(amd22['feeds'], ['l2', 'tos'])
            amd23 = next(s for s in a['symbols'] if s['day'] == '2026-10-23' and s['symbol'] == 'AMD.BL')
            self.assertEqual(amd23['first_ns'], '300')
            self.assertEqual(amd23['last_ns'], '400')
            intc23 = next(s for s in a['symbols'] if s['day'] == '2026-10-23' and s['symbol'] == 'INTC')
            self.assertEqual(intc23['feeds'], ['l2'])

            b = next(x for x in result['archives'] if x['id'] == 'b' * 32)
            self.assertEqual(b['days'], ['2026-10-23'])
            self.assertEqual(b['symbols'][0]['symbol'], 'NVDA')

    def test_list_archives_missing_table_state(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db = sqlite3.connect(root / 'no_coverage.sqlite3')
            db.execute('CREATE TABLE events (seq INTEGER PRIMARY KEY)')
            db.commit()
            db.close()
            result = list_archives(root)
            self.assertEqual(result['archives'], [])
            self.assertEqual(len(result['errors']), 1)
            self.assertIn('no_coverage.sqlite3', result['errors'][0]['archive'])
            self.assertIn('coverage', result['errors'][0]['error'])

    def test_parse_time_requires_timezone(self):
        with self.assertRaises(ValueError):
            parse_time('2026-10-23T08:00:00')

    def test_parse_time_returns_ns(self):
        self.assertEqual(parse_time('1970-01-01T00:00:00+00:00'), 0)
        self.assertEqual(parse_time('1970-01-01T00:00:01+00:00'), 1_000_000_000)

    def test_query_replay_max_events(self):
        db = _mk_db()
        self.addCleanup(db.close)
        for seq in range(1, 4):
            _insert(db, seq, 'l2', seq * 100, {'Price': '10.0', 'Volume': '100', 'Side': 'A'})
        with self.assertRaises(ReplayLimitError):
            query_replay(db, 'AMD.BL', 0, 1000, max_events=2)
        result = query_replay(db, 'AMD.BL', 0, 1000, max_events=3)
        self.assertEqual(len(result['events']), 3)

    def test_build_initial_book_seeds_pre_start(self):
        db = _mk_db()
        self.addCleanup(db.close)
        _insert(db, 1, 'l2', 500, {'Price': '10.0', 'Volume': '100', 'Side': 'A', 'Mmid': 'MM1'})
        book, count, used_cp = build_initial_book(db, 'AMD.BL', 1000)
        self.assertFalse(used_cp)
        self.assertEqual(count, 1)
        self.assertEqual(book, [{'side': 'A', 'price': 10.0, 'volume': 100.0, 'mmid': 'MM1'}])

    def test_build_initial_book_excludes_start_and_after(self):
        db = _mk_db()
        self.addCleanup(db.close)
        _insert(db, 1, 'l2', 500, {'Price': '10.0', 'Volume': '100', 'Side': 'A'})
        _insert(db, 2, 'l2', 1000, {'Price': '10.0', 'Volume': '200', 'Side': 'A'})
        _insert(db, 3, 'l2', 1500, {'Price': '10.0', 'Volume': '300', 'Side': 'A'})
        book, count, _ = build_initial_book(db, 'AMD.BL', 1000)
        self.assertEqual(count, 1)
        self.assertEqual(book[0]['volume'], 100.0)

    def test_build_initial_book_zero_volume_delete(self):
        db = _mk_db()
        self.addCleanup(db.close)
        _insert(db, 1, 'l2', 500, {'Price': '10.0', 'Volume': '100', 'Side': 'A', 'Mmid': 'MM1'})
        _insert(db, 2, 'l2', 600, {'Price': '10.0', 'Volume': '0', 'Side': 'A', 'Mmid': 'MM1'})
        book, count, _ = build_initial_book(db, 'AMD.BL', 1000)
        self.assertEqual(count, 2)
        self.assertEqual(book, [])

    def test_build_initial_book_empty_without_l2(self):
        db = _mk_db()
        self.addCleanup(db.close)
        _insert(db, 1, 'tos', 500, {'Price': '10.0', 'Size': '5', 'Type': '0'})
        book, count, _ = build_initial_book(db, 'AMD.BL', 1000)
        self.assertEqual(count, 0)
        self.assertEqual(book, [])


if __name__ == '__main__':
    unittest.main()

class CheckpointTest(unittest.TestCase):
    def setUp(self):
        self.db = _mk_db()
        self.addCleanup(self.db.close)
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'AMD.BL.json'
        self.db.execute('CREATE TABLE metadata (key TEXT PRIMARY KEY, value TEXT)')
        self.db.execute("INSERT INTO metadata VALUES ('copy_created_at', ?)", (json.dumps('copy-1'),))
        from replay_data import CHECKPOINT_VERSION
        self.doc = dict(checkpoint_version=CHECKPOINT_VERSION, archive_id='archive-1',
                        copy_created_at='copy-1', symbol='AMD.BL', checkpoints=[
                            dict(last_received_ns='100', last_seq='1', book=[
                                dict(side='A', price=10, volume=5, mmid='X')])])
        _insert(self.db, 1, 'l2', 100, dict(Side='A', Price='10', Volume='5', Mmid='X'))
        _insert(self.db, 2, 'l2', 100, dict(Side='A', Price='10', Volume='0', Mmid='X'))
        _insert(self.db, 3, 'l2', 200, dict(Side='B', Price='9', Volume='7', Mmid='Y'))
        _insert(self.db, 4, 'l2', 300, dict(Side='B', Price='9', Volume='99', Mmid='Y'))

    def run_checkpoint(self, start=300):
        self.path.write_text(json.dumps(self.doc), encoding='utf-8')
        return build_initial_book(self.db, 'AMD.BL', start,
                                  checkpoint_dir=self.tmp.name, archive_id='archive-1')

    def test_same_nanosecond_delete_and_start_exclusion(self):
        actual, count, used = self.run_checkpoint()
        expected = build_initial_book(self.db, 'AMD.BL', 300)[0]
        self.assertEqual(actual, expected)
        self.assertEqual(actual, [dict(side='B', price=9.0, volume=7.0, mmid='Y')])
        self.assertEqual(count, 2)
        self.assertTrue(used)

    def test_checkpoint_exactly_at_start_not_used(self):
        book, count, used = self.run_checkpoint(100)
        self.assertEqual((book, count, used), ([], 0, False))

    def test_latest_same_timestamp_sequence_selected(self):
        self.doc['checkpoints'].append(dict(last_received_ns='100', last_seq='2', book=[]))
        _, count, used = self.run_checkpoint()
        self.assertEqual(count, 1)
        self.assertTrue(used)

    def test_identity_and_version_mismatch_fall_back(self):
        for key, value in [('checkpoint_version', -1), ('archive_id', 'other'),
                           ('copy_created_at', 'other'), ('symbol', 'OTHER')]:
            with self.subTest(key=key):
                old = self.doc[key]
                self.doc[key] = value
                book, count, used = self.run_checkpoint()
                self.assertFalse(used)
                self.assertEqual(count, 3)
                self.assertEqual(book, build_initial_book(self.db, 'AMD.BL', 300)[0])
                self.doc[key] = old

    def test_missing_copy_identity_falls_back(self):
        self.db.execute('DELETE FROM metadata')
        self.assertFalse(self.run_checkpoint()[2])

    def test_corrupt_json_and_missing_file_fall_back(self):
        for text in ['not-json', '[]', '{"checkpoints":null}']:
            with self.subTest(text=text):
                self.path.write_text(text, encoding='utf-8')
                self.assertFalse(build_initial_book(self.db, 'AMD.BL', 300,
                    checkpoint_dir=self.tmp.name, archive_id='archive-1')[2])
        self.path.unlink()
        self.assertFalse(build_initial_book(self.db, 'AMD.BL', 300,
            checkpoint_dir=self.tmp.name, archive_id='archive-1')[2])

    def test_invalid_checkpoint_payload_falls_back(self):
        for cp in [{}, dict(last_received_ns='bad', last_seq='1', book=[]),
                   dict(last_received_ns='100', last_seq='1', book=[dict(side='A', price=10, volume=float('nan'))])]:
            with self.subTest(cp=cp):
                self.doc['checkpoints'] = [cp]
                self.assertFalse(self.run_checkpoint()[2])

    def test_history_limit_still_enforced_after_checkpoint(self):
        self.run_checkpoint()
        with self.assertRaisesRegex(ReplayLimitError, '历史补放'):
            build_initial_book(self.db, 'AMD.BL', 300, max_events=1,
                checkpoint_dir=self.tmp.name, archive_id='archive-1')
