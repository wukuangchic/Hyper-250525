import threading
import unittest
from unittest.mock import Mock, patch

from hyperliquid.info import Info
from requests import Session

from hl_order import CachedInfo
from simple_hyper import p2_context
from trail_worker import WorkerApiProxy


class ParallelContextTests(unittest.TestCase):
    def setUp(self):
        self.raw = Info.__new__(Info)
        self.raw.session = Session()
        self.addCleanup(self.raw.session.close)
        self.info = CachedInfo(WorkerApiProxy(self.raw, {}, "info"))

    def test_reads_overlap_and_keep_individual_errors(self):
        started = threading.Event()
        fork = Mock()

        def rate(*args):
            self.assertTrue(started.wait(2))
            return {"limit": 10}

        def mids(dex):
            started.set()
            return {"BTC": "100"}

        fork.post.side_effect = rate
        fork.all_mids.side_effect = mids
        fork.user_state.side_effect = ValueError("unavailable")
        fork.spot_user_state.return_value = {"balances": []}
        fork.frontend_open_orders.return_value = []
        with patch.object(p2_context, "_thread_info", return_value=fork):
            info, timings = p2_context.prefetch_context(self.info, "account", "")
        self.assertEqual(info.post("/info", {"type": "userRateLimit", "user": "account"}), {"limit": 10})
        self.assertEqual(info.all_mids(""), {"BTC": "100"})
        self.assertEqual(info.spot_user_state("account"), {"balances": []})
        self.assertEqual(info.frontend_open_orders("account", dex=""), [])
        with self.assertRaisesRegex(ValueError, "unavailable"):
            info.user_state("account", dex="")
        self.assertEqual(set(timings), {"post", "all_mids", "user_state", "spot_user_state", "frontend_open_orders"})

    def test_thread_session_is_separate_and_reused(self):
        first = p2_context._thread_info(self.raw)
        second = p2_context._thread_info(self.raw)
        self.assertIs(first._info, second._info)
        self.assertIsNot(first._info.session, self.raw.session)
        p2_context._thread.session.close()
        del p2_context._thread.source

    def test_unknown_client_uses_original(self):
        original = object()
        info, timings = p2_context.prefetch_context(original, "account", "")
        self.assertIs(info, original)
        self.assertEqual(timings, {})
