import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from recording_ipc import atomic_json


class AtomicJsonTests(unittest.TestCase):
    def test_transient_lock_preserves_old_report_then_recovers(self):
        with tempfile.TemporaryDirectory() as folder:
            target = Path(folder) / 'coverage.json'
            target.write_text('{"old":true}', encoding='utf-8')
            replace = Path.replace
            attempts = []

            def locked_then_replace(source, destination):
                attempts.append(source)
                if len(attempts) < 3:
                    self.assertEqual(json.loads(target.read_text()), {'old': True})
                    error = PermissionError('busy')
                    error.winerror = 5
                    raise error
                return replace(source, destination)

            with patch.object(Path, 'replace', locked_then_replace), patch('recording_ipc.time.sleep'):
                atomic_json(target, {'new': True})
            self.assertEqual(len(attempts), 3)
            self.assertEqual(json.loads(target.read_text()), {'new': True})
            self.assertEqual(list(Path(folder).glob('*.tmp')), [])

    def test_persistent_lock_is_bounded_and_cleans_temp(self):
        with tempfile.TemporaryDirectory() as folder:
            target = Path(folder) / 'coverage.json'
            error = PermissionError('busy')
            error.winerror = 32
            with patch.object(Path, 'replace', side_effect=error) as replace, patch('recording_ipc.time.sleep'):
                with self.assertRaises(PermissionError):
                    atomic_json(target, {})
            self.assertEqual(replace.call_count, 7)
            self.assertEqual(list(Path(folder).iterdir()), [])

    def test_unrelated_error_is_not_retried(self):
        with tempfile.TemporaryDirectory() as folder:
            with patch.object(Path, 'replace', side_effect=OSError('disk failure')) as replace:
                with self.assertRaises(OSError):
                    atomic_json(Path(folder) / 'coverage.json', {})
            self.assertEqual(replace.call_count, 1)
            self.assertEqual(list(Path(folder).iterdir()), [])
