"""Bundle publication integration tests using real SQLite backup and indexing."""
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch
from prepare_replay_data import prepare_bundle, resolve_bundle


class BundleTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        self.source = root / ('a' * 32 + '.sqlite3')
        self.output = root / 'prepared'
        db = sqlite3.connect(self.source)
        db.executescript('''CREATE TABLE events(seq INTEGER PRIMARY KEY,symbol TEXT,feed TEXT,received_ns INTEGER,fields_json TEXT);
            CREATE TABLE coverage(symbol TEXT,feed TEXT);
            CREATE TABLE metadata(key TEXT PRIMARY KEY,value TEXT);''')
        db.execute('INSERT INTO metadata VALUES (?,?)', ('hello', json.dumps(dict(session_id='a'*32))))
        db.execute("INSERT INTO coverage VALUES ('AMD.BL','l2')")
        for seq, ns in [(1, 0), (2, 61*10**9)]:
            db.execute('INSERT INTO events VALUES (?,?,?,?,?)', (seq,'AMD.BL','l2',ns,
                json.dumps(dict(Side='A',Price='10',Volume='5'))))
        db.commit()
        db.close()

    def test_publish_and_refresh_preserve_previous_generation(self):
        first = prepare_bundle(self.source, self.output)
        recordings, checkpoints = resolve_bundle(self.output)
        self.assertTrue((recordings/self.source.name).is_file())
        self.assertTrue((checkpoints/'AMD.BL.json').is_file())
        second = prepare_bundle(self.source, self.output)
        self.assertNotEqual(first['generation'], second['generation'])
        self.assertTrue(recordings.is_dir())

    def test_build_failure_preserves_pointer_and_cleans_staging(self):
        prepare_bundle(self.source, self.output)
        before = (self.output/'current.json').read_bytes()
        with patch('prepare_replay_data.build_checkpoints', side_effect=RuntimeError('failure')):
            with self.assertRaises(RuntimeError):
                prepare_bundle(self.source, self.output)
        self.assertEqual(before, (self.output/'current.json').read_bytes())
        self.assertEqual(len(list(self.output.glob('generation-*'))), 1)

    def test_invalid_interval_does_not_publish(self):
        with self.assertRaises(ValueError):
            prepare_bundle(self.source, self.output, 0)
        self.assertFalse(self.output.exists())

    def test_bad_pointer_rejected(self):
        self.output.mkdir()
        (self.output/'current.json').write_text('{"generation":"../escape"}')
        with self.assertRaises(ValueError):
            resolve_bundle(self.output)
