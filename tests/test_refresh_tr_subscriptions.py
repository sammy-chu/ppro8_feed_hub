import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch,MagicMock
import refresh_tr_subscriptions as tool

class RefreshTests(unittest.TestCase):
    def test_restore_preserves_other_controls(self):
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)/'control.json'
            tool.atomic_json(path,dict(tr_refresh_owner='mine',pause_lv1_polling=True,pause_subscriptions=True))
            self.assertTrue(tool.restore_control(path,'mine',False))
            self.assertEqual(tool.read_json(path),dict(pause_lv1_polling=False,pause_subscriptions=True))

    def test_other_owner_not_overwritten(self):
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)/'control.json'
            value=dict(tr_refresh_owner='other',pause_lv1_polling=True)
            tool.atomic_json(path,value)
            self.assertFalse(tool.restore_control(path,'mine',False))
            self.assertEqual(tool.read_json(path),value)

    def test_refresh_stores_snapshot_and_restores_after_failure(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);control=root/'control.json';symbols=root/'TR.txt'
            symbols.write_text('A.TR\nB.TR\n')
            report=dict(recording_session_id='session',tr_subscription_start='14:50',request_control=dict(control_file=str(control),queue={'PProApi':0}))
            def fresh(_):
                state=dict(report,request_control=dict(report['request_control']))
                if control.exists():state['request_control'].update(tool.read_json(control))
                return state
            client=MagicMock();session=MagicMock()
            session.__enter__.return_value=session
            response=MagicMock(text='<Level1Data Volume="123"/>')
            session.get.side_effect=[response,RuntimeError('connection failed')]
            args=SimpleNamespace(report=root/'report.json',file=symbols,redis_host='localhost',redis_port=6379,redis_db=0,redis_password=None,key_prefix='ppro8',api_url='http://localhost:8080',rate=5,result=root/'result.json')
            with patch.object(tool,'fresh_report',side_effect=fresh),patch('hub_subscriptions.subscription_allowed',return_value=True),patch('redis.Redis',return_value=client),patch('requests.Session',return_value=session),patch.object(tool.time,'sleep'):
                result=tool.refresh(args)
            self.assertEqual(result['updated'],1)
            self.assertEqual(result['failed'],1)
            self.assertTrue(result['control_restored'])
            self.assertFalse(tool.read_json(control)['pause_lv1_polling'])
            self.assertEqual(client.hset.call_args.args[0],'ppro8:lv1:A.TR')
