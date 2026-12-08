from datetime import datetime, timezone, timedelta
import unittest
from volume_polling import VolumePolling


class PollingTests(unittest.TestCase):
    def make(self, symbols, hour=9, minute=0):
        self.now = 100
        self.date = datetime(2026,11,11,hour,minute,tzinfo=timezone(timedelta(hours=8)))
        return VolumePolling(symbols,clock=lambda:self.now,wall=lambda:self.date)

    def test_active_refresh_with_reserved_discovery_and_no_duplicates(self):
        active = [f'A{i}.BL' for i in range(10)]
        ordinary = [f'B{i}.BL' for i in range(20)]
        poll = self.make(active+ordinary)
        volumes = {s:100-i for i,s in enumerate(active)}
        result = poll.next_batch(set(active+ordinary),volumes)
        self.assertEqual(len(set(result)),10)
        self.assertEqual(sum(s in volumes for s in result),8)
        self.assertEqual(sum(s not in volumes for s in result),2)
        self.now += 31
        second = poll.next_batch(set(active+ordinary),volumes)
        self.assertIn('A8.BL',second)
        self.assertIn('B2.BL',second)

    def test_tr_opening_gets_priority_and_includes_late_registration(self):
        bl = [f'A{i}.BL' for i in range(15)]
        tr = [f'T{i}.TR' for i in range(8)]
        poll = self.make(bl+tr,hour=14,minute=49)
        self.assertFalse(any(s.endswith('.TR') for s in poll.next_batch(set(bl+tr),{})))
        self.date = self.date.replace(minute=56)
        self.now += 1
        result = poll.next_batch(set(bl+tr[:-1]),{s:1 for s in bl[:10]})
        self.assertGreaterEqual(sum(s.endswith('.TR') for s in result),5)
        self.now += 1
        self.assertIn(tr[-1],poll.next_batch(set(bl+tr),{}))

    def test_interval_and_registered_gate(self):
        poll=self.make(['A.BL','B.BL'])
        self.assertEqual(poll.next_batch({'A.BL'},{}),['A.BL'])
        self.assertEqual(poll.next_batch({'A.BL'},{}),[])
        self.now+=30
        self.assertEqual(poll.next_batch({'A.BL'},{}),['A.BL'])

    def test_opening_scan_repeats_for_zero_volume_and_rearms_next_day(self):
        poll=self.make(['A.TR'],hour=15)
        self.assertEqual(poll.next_batch({'A.TR'},{}),['A.TR'])
        self.now+=31
        self.assertEqual(poll.next_batch({'A.TR'},{}),['A.TR'])
        self.date+=timedelta(days=1)
        self.date=self.date.replace(hour=9)
        self.now+=86400
        self.assertEqual(poll.next_batch({'A.TR'},{}),[])
        self.date=self.date.replace(hour=14,minute=56)
        self.assertEqual(poll.next_batch({'A.TR'},{}),['A.TR'])

    def test_concentrated_refresh_starts_at_1456(self):
        poll=self.make(['A.TR'],hour=14,minute=55)
        self.date=self.date.replace(second=59)
        poll.next_batch({'A.TR'},{})
        self.assertEqual(poll.phase,'steady')
        self.date=self.date.replace(minute=56,second=0)
        self.now+=31
        self.assertEqual(poll.next_batch({'A.TR'},{}),['A.TR'])
        self.assertEqual(poll.phase,'tr_opening')

    def test_fixed_beijing_deadline_and_zero_volume_recheck(self):
        poll=self.make(['A.TR'],hour=15,minute=20)
        self.assertEqual(poll.next_batch({'A.TR'},{}),['A.TR'])
        poll.outcome('A.TR',True)  # A valid zero is still rechecked in the TR lane.
        self.assertEqual(poll.phase,'tr_opening')
        self.date=self.date.replace(minute=29,second=59)
        self.now+=600
        self.assertEqual(poll.next_batch({'A.TR'},{}),['A.TR'])
        self.assertEqual(poll.phase,'tr_opening')
        self.date=self.date.replace(minute=30,second=0)
        self.now+=31
        poll.next_batch({'A.TR'},{})
        self.assertEqual(poll.phase,'steady')

    def test_restart_after_deadline_does_not_reopen_window(self):
        poll=self.make(['A.TR'],hour=15,minute=31)
        poll.next_batch({'A.TR'},{})
        self.assertEqual(poll.phase,'steady')
        self.date+=timedelta(days=1)
        self.date=self.date.replace(hour=14,minute=56)
        self.now+=86400
        poll.next_batch({'A.TR'},{})
        self.assertEqual(poll.phase,'tr_opening')


if __name__=='__main__':
    unittest.main()
