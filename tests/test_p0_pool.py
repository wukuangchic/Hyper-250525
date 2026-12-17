import tempfile
import unittest
from pathlib import Path
from simple_hyper.p0_pool import (
    record_execution, claim_execution, pool_view, plan_claims, pending_claims, acknowledge_claim,
)


class PoolTests(unittest.TestCase):
    def test_plan_uses_sequence_and_preserves_unclaimed(self):
        execution = {"size": "1.25", "price": "40", "fee": "0.05", "side": "buy"}
        candidates = [
            {"chain_id": "c", "seq": 3, "size": "0.4", "side": "buy"},
            {"chain_id": "a", "seq": 1, "size": "0.5", "side": "buy"},
            {"chain_id": "b", "seq": 2, "size": "0.6", "side": "buy"},
        ]
        claims, remaining = plan_claims(execution, candidates, "1.25")
        self.assertEqual([(c["chain_id"], c["size"]) for c in claims],
                         [("a", "0.5"), ("b", "0.6"), ("c", "0.15")])
        self.assertEqual(remaining, 0)
        claims, remaining = plan_claims(execution, candidates[:0], "1.25")
        self.assertEqual(remaining, 1.25)

    def test_persistence_claims_and_replay(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "pool.sqlite3"
            self.assertEqual(pool_view(p), [])
            self.assertFalse(p.exists())
            args = (p, "trade-1", "xyz:SOXL", "123", "buy", 1000, "0.32", "41.373", "0.01")
            self.assertTrue(record_execution(*args))
            self.assertFalse(record_execution(*args))
            self.assertTrue(claim_execution(p, "claim-1", "trade-1", "chain-a", "0.2"))
            self.assertEqual(pending_claims(p)[0]["claim_id"], "claim-1")
            acknowledge_claim(p, "claim-1", 123)
            acknowledge_claim(p, "claim-1", 456)
            self.assertEqual(pending_claims(p), [])
            self.assertFalse(claim_execution(p, "claim-1", "trade-1", "chain-a", "0.20"))
            with self.assertRaises(ValueError):
                claim_execution(p, "claim-2", "trade-1", "chain-b", "0.13")
            self.assertTrue(claim_execution(p, "claim-2", "trade-1", "chain-b", "0.12"))
            self.assertEqual(pool_view(p)[0]["remaining"], "0.00")

    def test_conflicting_execution_and_claim(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "pool.sqlite3"
            record_execution(p, "t", "BTC", "1", "sell", 1, "1", "10", "0")
            with self.assertRaises(ValueError):
                record_execution(p, "t", "BTC", "1", "sell", 1, "2", "10", "0")
            claim_execution(p, "c", "t", "chain", "0.5")
            with self.assertRaises(ValueError):
                claim_execution(p, "c", "t", "other", "0.5")
