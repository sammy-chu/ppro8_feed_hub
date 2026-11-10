import json
from pathlib import Path
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from ppro8_request_control import RequestControl, RequestDeferred
from ppro8_client import PPro8Client


def xml(q):
    return f'<Response><Success>true</Success><RegistryQueueSize PProApi="{q}" APAC="2"/></Response>'


class Clock:
    def __init__(self):
        self.now = 100
    def __call__(self):
        return self.now


class ControlTests(unittest.TestCase):
    def make(self, **kwargs):
        self.clock = Clock()
        self.stop = threading.Event()
        return RequestControl(self.stop, clock=self.clock, wall=self.clock, **kwargs)

    def test_hysteresis_stale_and_invalid_feedback(self):
        c = self.make()
        self.assertEqual(c.snapshot()['state'], 'awaiting_feedback')
        self.assertEqual(c.snapshot()['subscription_rate'], 1)
        c.observe(xml(600))
        self.assertEqual(c.snapshot()['state'], 'slow')
        self.assertEqual(c.snapshot()['subscription_rate'], 5)
        c.observe(xml(1001))
        self.assertTrue(c.snapshot()['automatic_pause'])
        c.observe(xml(100))
        self.assertTrue(c.snapshot()['automatic_pause'])
        c.observe(xml(300))
        c.observe(xml(100))
        self.assertTrue(c.snapshot()['automatic_pause'])
        c.observe(xml(99))
        self.assertFalse(c.snapshot()['automatic_pause'])
        c.observe('<bad')
        c.observe('<RegistryQueueSize APAC="0"/>')
        c.observe(xml(-1))
        self.assertEqual(c.snapshot()['queue']['PProApi'], 99)
        self.clock.now += 61
        self.assertEqual(c.snapshot()['state'], 'stale')
        self.assertEqual(c.snapshot()['subscription_rate'], 1)

    def test_manual_pause_file_and_recovery_does_not_override_manual(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / 'control.json'
            path.write_text(json.dumps(dict(pause_subscriptions=True, pause_lv1_polling=True)))
            c = self.make(control_path=path)
            c.observe(xml(1001))
            c.observe(xml(1)); c.observe(xml(1))
            self.assertEqual(c.snapshot()['state'], 'manual_pause')
            with self.assertRaises(RequestDeferred):
                c.acquire('GetLv1')
            path.write_text('{bad')
            self.clock.now += 2
            self.assertTrue(c.snapshot()['pause_subscriptions'])
            self.assertIsNotNone(c.snapshot()['control_error'])
            path.write_text('{"pause_subscriptions":false,"pause_lv1_polling":false}')
            self.clock.now += 2
            self.assertFalse(c.snapshot()['pause_subscriptions'])

    def test_probe_cadence_and_fallback_path(self):
        c = self.make()
        response = lambda *args, **kwargs: SimpleNamespace(status_code=200, text=xml(2000))
        c.call(response, 'http://localhost/pproapi/Register?symbol=A.BL&feedtype=L1', 3)
        self.assertIsNone(c.probe_due())
        self.clock.now += 30
        self.assertEqual(c.probe_due(), 'Register?symbol=A.BL&feedtype=L1')
        self.assertIsNone(c.probe_due())
        self.clock.now += 1
        c.call(response, 'http://localhost/Register?symbol=A.BL&feedtype=L1', 3, probe=True)
        self.assertEqual(c.snapshot()['counts']['Register'], 2)
        self.assertTrue(c.snapshot()['last_request']['probe'])

    def test_paused_wait_exits_promptly_and_sends_nothing(self):
        stop = threading.Event()
        c = RequestControl(stop)
        c.manual_sub = True
        result = []
        def waiting():
            try:
                c.acquire('Register')
            except RequestDeferred:
                result.append('stopped')
        t = threading.Thread(target=waiting)
        t.start()
        stop.set()
        t.join(1)
        self.assertFalse(t.is_alive())
        self.assertEqual(result, ['stopped'])
        self.assertEqual(c.snapshot()['counts'], {})

    def test_total_rate_across_concurrent_callers(self):
        c = RequestControl(threading.Event(), subscription_rate=50, snapshot_rate=50, total_rate=20)
        c.observe(xml(0))
        sent = []
        def work():
            c.acquire('Register')
            sent.append(time.monotonic())
        ts = [threading.Thread(target=work) for _ in range(5)]
        for t in ts: t.start()
        for t in ts: t.join(2)
        self.assertEqual(len(sent), 5)
        self.assertGreaterEqual(max(sent)-min(sent), .18)

    def test_http_internal_retries_are_counted(self):
        c = RequestControl(threading.Event(), subscription_rate=100, total_rate=100)
        c.observe(xml(0))
        client = PPro8Client()
        client.request_control = c
        with patch('ppro8_client.requests.get', side_effect=[OSError('offline'), SimpleNamespace(status_code=200, text=xml(3))]):
            self.assertTrue(client._http_get('Register?symbol=A.BL&feedtype=L1').success)
        s = c.snapshot()
        self.assertEqual(s['counts']['Register'], 2)
        self.assertEqual(s['errors']['Register'], 1)
        self.assertEqual(s['retries']['Register'], 1)
        self.assertEqual(s['last_request']['symbol'], 'A.BL')
        self.assertEqual(len(s['recent_requests']), 2)
        self.assertFalse(s['recent_requests'][0]['success'])
        self.assertTrue(s['recent_requests'][1]['retry'])
        json.dumps(s, allow_nan=False)

    def test_snapshot_pause_is_not_retried(self):
        c = self.make()
        c.manual_lv1 = True
        client = PPro8Client()
        client.request_control = c
        with patch('ppro8_client.requests.get') as get:
            self.assertFalse(client._http_get('GetLv1?symbol=A.BL').success)
        get.assert_not_called()

    def test_resume_releases_waiting_subscription(self):
        c = RequestControl(threading.Event(), total_rate=100, subscription_rate=100)
        c.observe(xml(2000))
        completed = threading.Event()
        thread = threading.Thread(target=lambda: (c.acquire('SetOutput'), completed.set()))
        thread.start()
        try:
            self.assertFalse(completed.wait(.05))
            c.observe(xml(0)); c.observe(xml(0))
            self.assertTrue(completed.wait(1))
        finally:
            c.stop.set()
            thread.join(1)

    def test_paused_manual_does_not_allow_probe(self):
        c = self.make()
        c.manual_sub = True
        with self.assertRaises(RequestDeferred):
            c.acquire('Register', probe=True)

    def test_alternate_path_attempts_are_counted(self):
        c = RequestControl(threading.Event(), subscription_rate=100, total_rate=100)
        c.observe(xml(0))
        client = PPro8Client()
        client.request_control = c
        with patch('ppro8_client.requests.get', side_effect=[
                SimpleNamespace(status_code=404, text='Invalid path: Register'),
                SimpleNamespace(status_code=200, text=xml(2))]):
            self.assertTrue(client._http_get('Register?symbol=A.BL&feedtype=L1').success)
        self.assertEqual(c.snapshot()['counts']['Register'], 2)
        self.assertEqual(c.snapshot()['retries']['Register'], 1)


if __name__ == '__main__':
    unittest.main()
