import unittest
from decimal import Decimal
from unittest.mock import Mock, patch

import p2_stream_worker as stream
import trail_worker as worker


def status(name="filled", original="0.3", remaining="0"):
    return {"status": "order", "order": {"status": name, "statusTimestamp": 1700000000000,
            "order": {"oid": 9, "origSz": original, "sz": remaining}}}


def fill(tid=1, size="0.3", oid=9):
    return {"oid": oid, "tid": tid, "coin": "BTC", "sz": size, "px": "100",
            "fee": "0.01", "time": 1700000000000}


class TargetedFillTests(unittest.TestCase):
    def setUp(self):
        self.info = Mock()
        self.ctx = {"network": "mainnet", "account": "acct", "coin": "BTC", "info": self.info}

    def test_local_evidence_deduplicates_without_network(self):
        with patch.object(stream, "local_ledger_fills", return_value=[fill()]), \
             patch.object(stream, "local_event_fills", return_value=[fill()]), \
             patch.object(stream, "shared_repair_fills") as remote:
            raw = stream.targeted_order_fills(worker, self.ctx, 9, status(), {})
            self.assertEqual(Decimal(stream.inbox.aggregate_fills(raw)["sz"]), Decimal("0.3"))
            remote.assert_not_called()

    def test_missing_evidence_widens_and_filters_other_orders(self):
        with patch.object(stream, "local_ledger_fills", return_value=[fill(size="0.1")]), \
             patch.object(stream, "local_event_fills", return_value=[]), \
             patch.object(stream, "shared_repair_fills", side_effect=[
                 [fill(size="0.1"), fill(oid=10)], [fill(tid=2, size="0.2")]
             ]) as remote:
            cache = {}
            raw = stream.targeted_order_fills(worker, self.ctx, 9, status(), cache)
            self.assertEqual(Decimal(stream.inbox.aggregate_fills(raw)["sz"]), Decimal("0.3"))
            self.assertEqual(remote.call_count, 2)
            stream.targeted_order_fills(worker, self.ctx, 9, status(), cache)
            self.assertEqual(remote.call_count, 2)

    def test_incomplete_or_open_never_authorizes_fill(self):
        with patch.object(stream, "local_ledger_fills", return_value=[fill(size="0.1")]), \
             patch.object(stream, "local_event_fills", return_value=[]), \
             patch.object(stream, "shared_repair_fills", return_value=[]):
            self.assertEqual(stream.targeted_order_fills(worker, self.ctx, 9, status(), {}), [])
        with patch.object(stream, "shared_repair_fills") as remote:
            self.assertEqual(stream.targeted_order_fills(worker, self.ctx, 9, status("open", remaining="0.2"), {}), [])
            remote.assert_not_called()

    def test_cancelled_partial_requires_exact_executed_size(self):
        with patch.object(stream, "local_ledger_fills", return_value=[fill(size="0.1")]), \
             patch.object(stream, "local_event_fills", return_value=[]), \
             patch.object(stream, "shared_repair_fills") as remote:
            raw = stream.targeted_order_fills(worker, self.ctx, 9, status("canceled", remaining="0.2"), {})
            self.assertEqual(len(raw), 1)
            remote.assert_not_called()

    def test_missing_fee_requires_enriched_trade(self):
        incomplete = dict(fill(), fee=None)
        with patch.object(stream, "local_ledger_fills", return_value=[incomplete]), \
             patch.object(stream, "local_event_fills", return_value=[]), \
             patch.object(stream, "shared_repair_fills", return_value=[fill()]) as remote:
            raw = stream.targeted_order_fills(worker, self.ctx, 9, status(), {})
            self.assertEqual(raw[0]["fee"], "0.01")
            remote.assert_called_once()
