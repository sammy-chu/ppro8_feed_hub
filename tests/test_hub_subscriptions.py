import json
from datetime import datetime, timezone, timedelta
import queue
from pathlib import Path
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
import unittest
from types import SimpleNamespace
from unittest.mock import patch, MagicMock

from hub_subscriptions import SubscriptionManager, response_ok, load_active_symbols, load_active_volumes, subscription_allowed
from ppro8_client import PPro8Client


def response(ok=True, content='OK'):
    return SimpleNamespace(success=ok, content=content, status_code=200 if ok else 500)


class Client:
    def __init__(self):
        self.listeners = {}
        self.reg = []
        self.outputs = []
        self.fail_register = set()
        self.fail_output = set()
        self.occupied = set()
        self.bind_failures = 0

    def start_udp_listener(self, port, callback):
        if self.bind_failures:
            self.bind_failures -= 1
            return False
        if port in self.occupied or port in self.listeners:
            return False
        self.listeners[port] = callback
        return True

    def register_feed(self, req):
        key = (req.symbol, req.feedtype.value)
        self.reg.append(key)
        if key in self.fail_register:
            self.fail_register.remove(key)
            return response(False)
        return response()

    def set_output(self, req):
        key = (req.symbol, req.feedtype.value)
        self.outputs.append((key, req.output))
        if key in self.fail_output:
            self.fail_output.remove(key)
            return response(True, '<Response success="false"/>')
        return response()


class SubscriptionTests(unittest.TestCase):
    def test_tr_l1_discovery_preempts_active_bl_only_after_opening(self):
        current = [datetime(2026,11,11,14,49,tzinfo=timezone(timedelta(hours=8)))]
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            manager = self.manager(folder, Client(), ['A.BL','B.BL','AKBNK.TR'],
                                   active_symbols={'A.BL':100}, wall_clock=lambda:current[0])
            self.assertEqual(manager._take_ready()[1]['symbol'], 'A.BL')
            current[0] = current[0].replace(minute=50)
            task = manager._take_ready()[1]
            self.assertEqual((task['symbol'],task['feedtype']), ('AKBNK.TR','L1'))
            self.assertTrue(task['register_only'])

    def test_volume_time_is_only_exposed_for_matching_sample(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            manager = self.manager(folder, Client(), ['A.BL'], active_symbols={'A.BL': 100})
            manager.note_volume_times([('A.BL', {'volume': 200, 'ts': 1234})])
            manager.save_report()
            path = Path(folder)/'status.json'
            self.assertNotIn('A.BL', json.loads(path.read_text())['volume_updated_at'])
            manager.promote_active({'A.BL': 200})
            manager.save_report()
            self.assertEqual(json.loads(path.read_text())['volume_updated_at']['A.BL'], 1234)

    def test_beijing_tr_boundary(self):
        utc = timezone.utc
        before = datetime(2026, 11, 10, 6, 49, 59, tzinfo=utc)
        opened = datetime(2026, 11, 10, 6, 50, tzinfo=utc)
        self.assertFalse(subscription_allowed('AKBNK.TR', now=before))
        self.assertTrue(subscription_allowed('AKBNK.TR', now=opened))
        self.assertTrue(subscription_allowed('A.BL', now=before))
        with self.assertRaises(ValueError):
            subscription_allowed('A.BL', '25:00')

    def test_tr_waits_without_blocking_bl_then_opens(self):
        current = [datetime(2026, 11, 10, 9, tzinfo=timezone(timedelta(hours=8)))]
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            client = Client()
            manager = self.manager(folder, client, ['AKBNK.TR', 'A.BL'], workers=1,
                                   subscribe_all=True, wall_clock=lambda: current[0])
            thread = threading.Thread(target=manager.run)
            thread.start()
            try:
                deadline = time.monotonic() + 5
                while len(client.outputs) < 3 and time.monotonic() < deadline:
                    time.sleep(0.01)
                self.assertEqual({s for s, ft in client.reg}, {'A.BL'})
                self.assertTrue(thread.is_alive(), 'scheduler exited before TR opening')
                current[0] = current[0].replace(hour=14, minute=50)
                manager._wake.set()
                thread.join(timeout=5)
                self.assertFalse(thread.is_alive())
                self.assertEqual(len(client.outputs), 6)
                self.assertEqual(len(client.reg), 6)
            finally:
                manager.stop.set()
                thread.join(timeout=5)

    def test_volume_order_and_refresh_reorders_pending(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            manager = self.manager(folder, Client(), ['A.BL', 'B.BL', 'C.BL'],
                                   active_symbols={'A.BL': 10, 'B.BL': 100, 'C.BL': 100})
            self.assertEqual(manager._take_ready()[1]['symbol'], 'B.BL')
            manager.promote_active({'A.BL': 1000, 'B.BL': 100, 'C.BL': 100})
            self.assertEqual(manager._take_ready()[1]['symbol'], 'A.BL')

    def test_load_volumes_ignores_invalid_and_nonfinite_values(self):
        client = MagicMock()
        client.pipeline.return_value.execute.return_value = [{'volume':v,'ts':time.time()} for v in ['10', 'nan', 'inf', '-1', None, 'bad']]
        self.assertEqual(load_active_volumes(client, list('ABCDEF')), {'A': 10})

    def manager(self, folder, client, symbols=None, **kw):
        syms = symbols or ['A.BL', 'B.BL']
        # 默认让全部白名单股票活跃，保持既有测试"全量订阅"的旧语义；
        # 需要验证"只订活跃股"的测试显式传 active_symbols 子集覆盖此默认。
        kw.setdefault('active_symbols', syms)
        return SubscriptionManager(client, syms, 100, 7000,
            {'tos': 'tos_callback', 'l2': 'l2_callback'}, threading.Event(),
            Path(folder)/'status.json', {'tos': [], 'l2': []}, retry_delay=kw.pop('retry_delay', 0),
            request_interval=0, **kw)

    def test_report_permission_failure_recovers_without_stopping_hub(self):
        with tempfile.TemporaryDirectory() as folder:
            manager=self.manager(folder,Client())
            manager.report_interval=0
            calls=[]
            def save():
                calls.append(1)
                if len(calls)==1:
                    raise PermissionError('busy')
                manager._report_stop.set()
            with patch.object(manager,'save_report',side_effect=save),self.assertLogs('hub_subscriptions',level='ERROR'):
                manager._report_loop()
            self.assertFalse(manager.stop.is_set())
            self.assertIsNone(manager._report_error)
            self.assertGreaterEqual(len(calls),2)

    def test_persistent_report_io_failure_does_not_stop_hub(self):
        with tempfile.TemporaryDirectory() as folder:
            manager=self.manager(folder,Client())
            def save():
                manager._report_stop.set()
                raise OSError('disk unavailable')
            with patch.object(manager,'save_report',side_effect=save),self.assertLogs('hub_subscriptions',level='ERROR'):
                manager._report_loop()
            self.assertFalse(manager.stop.is_set())
            self.assertIsInstance(manager._report_error,OSError)

    def test_historical_rank_prioritizes_registration_without_replanning_ports(self):
        with tempfile.TemporaryDirectory() as folder:
            symbols=['A.BL','Z.BL','T.TR']
            clock=lambda:datetime(2026,11,17,9,tzinfo=timezone(timedelta(hours=8)))
            original=self.manager(folder,Client(),symbols,active_symbols=[],wall_clock=clock)
            ranked=self.manager(folder,Client(),symbols,active_symbols=[],wall_clock=clock,
                                historical_volumes={'Z.BL':1000,'T.TR':99999,'A.BL':10})
            self.assertEqual([(b['port'],[t['symbol'] for t in b['tasks']]) for b in original.batches],
                             [(b['port'],[t['symbol'] for t in b['tasks']]) for b in ranked.batches])
            self.assertEqual(ranked._take_ready()[1]['symbol'],'Z.BL')
            self.assertEqual(ranked._take_ready()[1]['symbol'],'A.BL')
            self.assertIsNone(ranked._take_ready())

    def test_full_universe_nonoverlapping_ports(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            client = Client()
            client.occupied = {7000, 7273}
            manager = self.manager(folder, client, [f'S{i}.BL' for i in range(17286)])
            self.assertEqual(manager.ranges['l2'][0], 7273)
            manager.run()
            report = json.loads((Path(folder)/'status.json').read_text())
            self.assertEqual(report['summary']['configured'], 17286*3)
            self.assertEqual(report['summary']['pending'], 0)
            self.assertEqual(len(client.listeners), 346)
            self.assertLess((Path(folder)/'status.json').stat().st_size, 1_000_000)
            for (symbol, ft), port in client.outputs:
                self.assertEqual(client.listeners[port], 'tos_callback' if ft == 'TOS' else 'l2_callback')

    def test_udp_pressure_logs_are_throttled_but_drops_counted(self):
        client = PPro8Client(queue_max_size=2)
        stop = threading.Event()
        client.data_queues[7000] = queue.Queue(maxsize=2)
        client.queue_stats[7000] = dict(received=0, dropped=0, queue_full_count=0)
        sock = MagicMock()
        calls = [0]
        def recv(size):
            calls[0] += 1
            if calls[0] == 100:
                stop.set()
            return b'Symbol=A.BL,Message=L2', ('127.0.0.1', 1)
        sock.recvfrom.side_effect = recv
        with patch.object(client.logger, 'warning') as warning, patch('ppro8_client.time.monotonic', return_value=100):
            client._udp_listener_thread(sock, 7000, stop)
            self.assertEqual(warning.call_count, 2)
        self.assertEqual(client.get_all_queue_stats()[7000]['dropped'], 98)
        self.assertEqual(client.get_all_queue_stats()[7000]['queue_size'], 2)
        self.assertFalse(client.logger.propagate)

    def test_record_all_subscribes_inactive_symbols(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            client = Client()
            manager = self.manager(folder, client, active_symbols=[], subscribe_all=True)
            manager.run()
            snapshot = manager.coverage_snapshot()
            self.assertEqual(len(snapshot), 6)
            self.assertTrue(all(t['output'] for t in snapshot))
            self.assertEqual({key for key, _ in client.outputs},
                             {(symbol, feed) for symbol in ('A.BL', 'B.BL') for feed in ('L1', 'L2', 'TOS')})

    def test_retry_only_failed_stage(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            client = Client()
            client.fail_register.add(('A.BL', 'TOS'))
            client.fail_output.add(('B.BL', 'L2'))
            manager = self.manager(folder, client)
            manager.run()
            self.assertEqual(client.reg.count(('A.BL', 'TOS')), 2)
            self.assertEqual(client.reg.count(('B.BL', 'L2')), 1)
            self.assertEqual(sum(key==('B.BL','L2') for key, _ in client.outputs), 2)
            self.assertEqual(client.reg.count(('B.BL', 'L1')), 1)
            self.assertTrue(all(t['output'] for b in manager.batches for t in b['tasks']))
            from subscription_monitor import build_snapshot
            decoded = build_snapshot(json.loads((Path(folder)/'status.json').read_text()))
            self.assertEqual(decoded['counts']['configured'], 2)

    def test_failed_bind_is_retried(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            client = Client()
            client.bind_failures = 100
            manager = self.manager(folder, client)
            manager.run()
            self.assertTrue(all(t['output'] for b in manager.batches for t in b['tasks']))

    def test_exhausted_failure_report(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            client = Client()
            client.fail_output.add(('A.BL', 'TOS'))
            manager = self.manager(folder, client, retry_rounds=0)
            manager.run()
            report = json.loads((Path(folder)/'status.json').read_text())
            self.assertEqual(report['summary']['pending'], 1)
            failed = report['failures'][0]
            self.assertTrue(failed['registered'])
            self.assertFalse(failed['output'])
            self.assertIn('SetOutput', failed['error'])

    def test_stop_prevents_requests(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            client = Client()
            manager = self.manager(folder, client)
            manager.stop.set()
            manager.run()
            self.assertFalse(client.reg)
            self.assertEqual(json.loads((Path(folder)/'status.json').read_text())['state'], 'stopped')

    def test_network_exception_is_retried(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            client = Client()
            original = client.register_feed
            attempts = []
            def flaky(req):
                if not attempts:
                    attempts.append(1)
                    raise OSError('temporary network failure')
                return original(req)
            client.register_feed = flaky
            manager = self.manager(folder, client)
            manager.run()
            self.assertTrue(all(t['output'] for b in manager.batches for t in b['tasks']))

    def test_failed_bind_closes_socket(self):
        sock = MagicMock()
        sock.bind.side_effect = OSError('port busy')
        with patch('ppro8_client.socket.socket', return_value=sock):
            client = PPro8Client()
            self.assertFalse(client.start_udp_listener(7000, lambda _: None))
            sock.close.assert_called_once()

    def test_concurrency_order_and_worker_session_cleanup(self):
        class ConcurrentClient(Client):
            def __init__(self):
                super().__init__()
                self.local = threading.local()
                self.lock = threading.Lock()
                self.sessions = []
                self.active = self.peak = 0
                self.seen = {}
                self.barrier = threading.Barrier(3)

            def open_thread_http_session(self):
                session = MagicMock()
                self.local.session = session
                with self.lock:
                    self.sessions.append(session)
                return session

            def register_feed(self, req):
                key = (req.symbol, req.feedtype.value)
                with self.lock:
                    self.active += 1
                    self.peak = max(self.peak, self.active)
                    self.seen[key] = self.local.session
                self.barrier.wait(timeout=5)
                with self.lock:
                    self.active -= 1
                return super().register_feed(req)

            def set_output(self, req):
                key = (req.symbol, req.feedtype.value)
                assert key in self.seen
                assert self.seen[key] is self.local.session
                return super().set_output(req)

        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            client = ConcurrentClient()
            manager = self.manager(folder, client, workers=3)
            manager.run()
            self.assertIsNone(manager.errors)
            self.assertEqual(client.peak, 3)
            self.assertEqual(len(client.sessions), 3)
            for session in client.sessions:
                session.close.assert_called_once()

    def test_http_sessions_reused_and_isolated_between_threads(self):
        sessions = []
        lock = threading.Lock()
        barrier = threading.Barrier(3)
        class Session:
            def __init__(self):
                self.owner = threading.get_ident()
                self.calls = 0
                with lock:
                    sessions.append(self)
            def get(self, url, **kw):
                assert self.owner == threading.get_ident()
                self.calls += 1
                return SimpleNamespace(status_code=200, text='OK')
            def close(self):
                pass
        client = PPro8Client()
        def work():
            barrier.wait(timeout=5)
            assert client._http_get('Register?symbol=A').success
            assert client._http_get('SetOutput?symbol=A').success
        with patch('ppro8_client.requests.Session', Session), patch('ppro8_client.requests.get') as unpooled:
            with ThreadPoolExecutor(max_workers=3, initializer=client.open_thread_http_session) as pool:
                futures = [pool.submit(work) for _ in range(3)]
                for f in futures:
                    f.result()
            self.assertEqual(len(sessions), 3)
            self.assertEqual([s.calls for s in sessions], [2, 2, 2])
            unpooled.assert_not_called()

    def test_slow_report_does_not_block_subscription(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            client = Client()
            manager = self.manager(folder, client)
            entered, release, configured = threading.Event(), threading.Event(), threading.Event()
            write = manager.save_report
            def slow_report():
                entered.set()
                release.wait(timeout=5)
                return write()
            manager.save_report = slow_report
            original = client.set_output
            def output(req):
                result = original(req)
                if len(client.outputs) == 6:
                    configured.set()
                return result
            client.set_output = output
            thread = threading.Thread(target=manager.run)
            thread.start()
            try:
                self.assertTrue(entered.wait(5))
                self.assertTrue(configured.wait(5), 'disk reporter blocked subscription requests')
            finally:
                release.set()
                thread.join(timeout=10)
            self.assertFalse(thread.is_alive())
            self.assertIsNone(manager.errors)

    def test_explicit_api_errors_and_port_validation(self):
        for content in ('Error: bad symbol', '{"success": false}', '<Response><Error>bad</Error></Response>',
                        '<Response status="failed"/>', '<Response><Status>failed</Status></Response>'):
            self.assertFalse(response_ok(response(True, content)), content)
        self.assertTrue(response_ok(response()))
        with self.assertRaises(ValueError):
            SubscriptionManager(Client(), ['A'], 0, 7000, {}, threading.Event(), 'unused', {})
        with self.assertRaises(ValueError):
            SubscriptionManager(Client(), ['A'], 100, 65530, {}, threading.Event(), 'unused', {})

    def test_priority_order_and_stable_mapping(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            client = Client()
            manager = self.manager(folder, client, ['A.BL','B.BL','C.BL'], workers=1,
                                   priority_symbols=['C.BL'], active_symbols=['B.BL'])
            expected = [(b['lane'],t['symbol'],b['planned_port']) for b in manager.batches for t in b['tasks']]
            other = self.manager(folder, Client(), ['A.BL','B.BL','C.BL'], workers=1)
            self.assertEqual(expected, [(b['lane'],t['symbol'],b['planned_port']) for b in other.batches for t in b['tasks']])
            manager.run()
            self.assertEqual([ft for s,ft in client.reg[:3]], ['TOS','L2','L1'])
            self.assertIn(('A.BL','L1'), client.reg)
            self.assertNotIn(('A.BL','TOS'), client.reg)
            self.assertNotIn(('A.BL','L2'), client.reg)
            self.assertEqual({s for (s, ft), port in client.outputs}, {'C.BL','B.BL'})
            report=json.loads((Path(folder)/'status.json').read_text())
            self.assertEqual(report['priority_summary']['P0']['configured'],3)

    def test_inactive_symbols_only_register_l1(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            client=Client()
            manager=self.manager(folder,client,['A.BL','B.BL','C.BL'],workers=1,
                                 active_symbols=['A.BL','B.BL'])
            manager.run()
            # 非活跃 C 只注册 L1（供 GetLv1 判断活跃），不注册 TOS/L2，不 SetOutput
            self.assertIn(('C.BL','L1'), client.reg)
            self.assertNotIn(('C.BL','TOS'), client.reg)
            self.assertNotIn(('C.BL','L2'), client.reg)
            self.assertEqual({s for (s, ft), port in client.outputs}, {'A.BL','B.BL'})
            self.assertEqual(manager.registered_l1_symbols(), {'A.BL', 'B.BL', 'C.BL'})
            self.assertFalse(next(t for t in manager.coverage_snapshot()
                                  if t['symbol'] == 'C.BL' and t['feedtype'] == 'L1')['output'])

    def test_completed_observation_promotes_without_reregistering_l1(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            client = Client()
            manager = self.manager(folder, client, ['A.BL'], active_symbols=[], workers=1)
            self.assertEqual(manager.registered_l1_symbols(), set())
            manager.run()
            self.assertEqual(client.reg, [('A.BL', 'L1')])
            self.assertEqual(client.outputs, [])
            manager.promote_active({'A.BL': 100})
            while True:
                item = manager._take_ready()
                if item is None:
                    break
                manager._subscribe(*item)
            self.assertEqual(client.reg.count(('A.BL', 'L1')), 1)
            self.assertEqual(len(client.reg), 3)
            self.assertEqual(len(client.outputs), 3)
            self.assertTrue(all(t['output'] for t in manager.coverage_snapshot()))

    def test_promotion_during_l1_registration_does_not_duplicate_requests(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            client = Client()
            manager = self.manager(folder, client, ['A.BL'], active_symbols=[], workers=1)
            register = client.register_feed
            def promote(req):
                if req.feedtype.value == 'L1':
                    manager.promote_active({'A.BL': 100})
                return register(req)
            client.register_feed = promote
            manager.run()
            self.assertEqual(len(client.reg), 3)
            self.assertEqual(len(client.outputs), 3)
            self.assertEqual(len(set(client.reg)), 3)

    def test_dynamic_promotion_no_duplicates(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            client=Client()
            manager=self.manager(folder,client,['A.BL','C.BL','B.BL'],workers=1,
                                 active_symbols=['A.BL','C.BL'])
            register=client.register_feed
            def promote(req):
                if not client.reg:
                    manager.promote_active(['B.BL'])
                return register(req)
            client.register_feed=promote
            manager.run()
            self.assertEqual(client.reg[0],('A.BL','TOS'))
            self.assertEqual(len(client.reg),len(set(client.reg)))
            self.assertEqual({s for s,ft in client.reg}, {'A.BL','B.BL','C.BL'})

    def test_delayed_priority_retry_before_background_finishes(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            client=Client()
            client.fail_register.add(('A.BL','TOS'))
            manager=self.manager(folder,client,['A.BL','B.BL','C.BL'],workers=1,
                                 priority_symbols=['A.BL'],retry_delay=0.015)
            register=client.register_feed
            def slow(req):
                time.sleep(0.01)
                return register(req)
            client.register_feed=slow
            manager.run()
            occurrences=[i for i,k in enumerate(client.reg) if k==('A.BL','TOS')]
            self.assertEqual(len(occurrences),2)

    def test_active_loader_counts_positive_volume_only(self):
        client=MagicMock()
        client.pipeline.return_value.execute.return_value=[{'volume':v,'ts':time.time()} for v in ['1','100','2',None,'bad','0']]
        self.assertEqual(load_active_symbols(client,list('ABCDEF')),{'A','B','C'})

    def test_background_activity_refresh_promotes_new_symbol(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            client=Client()
            manager=self.manager(folder,client,['A.BL','B.BL','C.BL'],workers=1,
                                 active_symbols=['A.BL'],
                                 activity_loader=lambda:{'C.BL'},activity_refresh=0.005)
            thread=threading.Thread(target=manager.run)
            thread.start()
            try:
                deadline=time.time()+5
                while time.time()<deadline and ('C.BL','TOS') not in client.reg:
                    time.sleep(0.01)
                self.assertIn(('C.BL','TOS'), client.reg)
                self.assertIsNotNone(manager.activity_updated_at)
                # B 始终非活跃：只注册 L1，不注册 TOS/L2
                self.assertIn(('B.BL','L1'), client.reg)
                self.assertNotIn(('B.BL','TOS'), client.reg)
                self.assertNotIn(('B.BL','L2'), client.reg)
            finally:
                manager.stop.set()
                thread.join(timeout=5)
            self.assertFalse(thread.is_alive())

    def test_exhausted_listener_does_not_loop_forever(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            client=Client()
            client.bind_failures=100000
            manager=self.manager(folder,client,retry_rounds=1)
            manager.run()
            self.assertEqual(len(client.reg),0)
            self.assertTrue(all(t['exhausted'] for _,t in manager._items))
            self.assertEqual(sum(b['bind_attempts'] for b in manager.batches),4)


if __name__ == '__main__':
    unittest.main()


class FileOrderTests(unittest.TestCase):
    def test_file_order_overrides_activity_and_historical_rank(self):
        manager = SubscriptionManager.__new__(SubscriptionManager)
        manager.file_order = True
        manager.priority_symbols = set()
        manager.active_symbols = {'B.NQ'}
        manager.active_volumes = {'B.NQ': 1000000}
        manager.historical_volumes = {'B.NQ': 2000000}
        self.assertEqual(manager._priority('A.AM'), manager._priority('B.NQ'))
        self.assertLess(manager._task_rank(dict(order_rank=0)), manager._task_rank(dict(order_rank=3)))


class ExplicitPriorityTests(unittest.TestCase):
    def test_priority_beats_file_order(self):
        manager = SubscriptionManager.__new__(SubscriptionManager)
        manager.file_order = True
        manager.priority_symbols = {'NET.NY'}
        self.assertLess(manager._task_rank(dict(symbol='NET.NY', order_rank=300)),
                        manager._task_rank(dict(symbol='SOXL.AM', order_rank=0)))
