import unittest,time
from datetime import datetime,timezone,timedelta
from unittest.mock import MagicMock
from hub_subscriptions import snapshot_today,load_active_volumes
from volume_query_stats import parse_volume_snapshot

class FreshnessTests(unittest.TestCase):
    def test_missing_old_future_rejected(self):
        for values in ({}, {'ts':time.time()-86400}, {'ts':time.time()+3600}):
            self.assertFalse(snapshot_today(values))
        self.assertTrue(snapshot_today({'ts':time.time()}))
    def test_lower_current_volume_replaces_old_value(self):
        r=MagicMock(); r.pipeline.return_value.execute.return_value=[{'volume':'167774','ts':time.time()}]
        self.assertEqual(load_active_volumes(r,['NVDA.NQ']),{'NVDA.NQ':167774})
    def test_snapshot_has_query_date_and_first_price(self):
        d=parse_volume_snapshot('<Level1Data Volume="167774" FirstPrice="130.52" MarketTime="20:30:00"/>')
        self.assertEqual(d['first'],130.52)
        self.assertEqual(d['snapshot_date'],datetime.now(timezone(timedelta(hours=8))).date().isoformat())
