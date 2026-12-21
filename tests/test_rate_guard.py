import unittest

from simple_hyper.rate_guard import RateGuard


class RateGuardTests(unittest.TestCase):
    def test_success_resets_streak_and_pause_expires(self):
        now = [100.0]
        guard = RateGuard(clock=lambda: now[0])
        self.assertFalse(guard.record(True))
        guard.record(False)
        self.assertFalse(guard.record(True))
        self.assertFalse(guard.record(True))
        self.assertTrue(guard.record(True))
        self.assertEqual(guard.remaining(), 60)
        now[0] += 60
        self.assertEqual(guard.remaining(), 0)
        self.assertFalse(guard.record(True))
        self.assertTrue(guard.tripped)
