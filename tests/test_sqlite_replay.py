import json
import sqlite3
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from replay_data import convert_event, query_replay, ExcludedTos, MAX_ERROR_EXAMPLES


def _mk_db():
    db = sqlite3.connect(':memory:')
    db.execute('CREATE TABLE events (seq INTEGER PRIMARY KEY, feed TEXT, received_ns INTEGER, fields_json TEXT, symbol TEXT)')
    return db


def _insert(db, seq, feed, received_ns, fields, symbol='AMD.BL'):
    db.execute('INSERT INTO events (seq, feed, received_ns, fields_json, symbol) VALUES (?,?,?,?,?)',
               (seq, feed, received_ns, json.dumps(fields), symbol))


class ReplayDataTest(unittest.TestCase):
    def test_same_ns_ordered_by_seq(self):
        db = _mk_db()
        _insert(db, 3, 'l2', 200, {'Price': '10.0', 'Volume': '100', 'Side': 'A'})
        _insert(db, 1, 'l2', 200, {'Price': '10.1', 'Volume': '200', 'Side': 'B'})
        result = query_replay(db, 'AMD.BL', 100, 300)
        self.assertEqual([e['event_seq'] for e in result['events']], ['1', '3'])

    def test_start_inclusive_end_exclusive(self):
        db = _mk_db()
        for seq, ns in [(1, 100), (2, 200), (3, 300)]:
            _insert(db, seq, 'l2', ns, {'Price': '10.0', 'Volume': '100', 'Side': 'A'})
        result = query_replay(db, 'AMD.BL', 100, 300)
        self.assertEqual([e['received_ns'] for e in result['events']], ['100', '200'])

    def test_zero_volume_delete_preserved(self):
        db = _mk_db()
        _insert(db, 1, 'l2', 100, {'Price': '10.0', 'Volume': '0', 'Side': 'A'})
        result = query_replay(db, 'AMD.BL', 0, 200)
        self.assertEqual(len(result['events']), 1)
        self.assertEqual(result['events'][0]['volume'], 0.0)

    def test_duplicate_trades_kept(self):
        db = _mk_db()
        for seq, ns in [(1, 100), (2, 200)]:
            _insert(db, seq, 'tos', ns, {'Price': '10.0', 'Size': '5', 'Type': '0'})
        result = query_replay(db, 'AMD.BL', 0, 300)
        self.assertEqual(len(result['trades']), 2)

    def test_non_realtime_tos_excluded(self):
        db = _mk_db()
        _insert(db, 1, 'tos', 100, {'Price': '10.0', 'Size': '5', 'Type': '1'})
        result = query_replay(db, 'AMD.BL', 0, 200)
        self.assertEqual(result['trades'], [])
        self.assertEqual(result['counts'].get('tos_excluded_type_1'), 1)

    def test_bad_json_and_nan_counted(self):
        db = _mk_db()
        db.execute('INSERT INTO events (seq, feed, received_ns, fields_json, symbol) VALUES (?,?,?,?,?)',
                   (1, 'l2', 100, 'not-json', 'AMD.BL'))
        _insert(db, 2, 'l2', 200, {'Price': 'NaN', 'Volume': '100', 'Side': 'A'})
        result = query_replay(db, 'AMD.BL', 0, 300)
        self.assertEqual(result['events'], [])
        self.assertEqual(result['counts'].get('l2_invalid'), 2)
        self.assertEqual(len(result['error_examples']), 2)

    def test_error_examples_limited(self):
        db = _mk_db()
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


if __name__ == '__main__':
    unittest.main()
