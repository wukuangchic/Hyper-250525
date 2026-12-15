import tempfile
import unittest
from decimal import Decimal
from pathlib import Path
from unittest.mock import Mock, patch

import trail_worker as worker
from simple_hyper.p2_leverage_cache import read_snapshot, snapshot_path, write_snapshot


class LeverageCacheTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name)

    def test_fresh_stale_and_account_isolation(self):
        write_snapshot(self.path, "mainnet", "0xABC", Decimal("6.76"), now=100)
        self.assertEqual(read_snapshot(self.path, "mainnet", "0xabc", now=220), Decimal("6.76"))
        self.assertIsNone(read_snapshot(self.path, "mainnet", "0xabc", now=221))
        self.assertIsNone(read_snapshot(self.path, "mainnet", "0xabc", now=99))
        self.assertIsNone(read_snapshot(self.path, "testnet", "0xabc", now=110))
        self.assertIsNone(read_snapshot(self.path, "mainnet", "other", now=110))

    def test_invalid_and_corrupt_snapshots(self):
        for value in ("NaN", "Infinity", "-1"):
            with self.assertRaises(ValueError):
                write_snapshot(self.path, "mainnet", "a", Decimal(value))
        snapshot_path(self.path, "mainnet", "a").write_text("{")
        self.assertIsNone(read_snapshot(self.path, "mainnet", "a"))

    def test_p2_reads_shared_snapshot_without_network(self):
        import time
        write_snapshot(self.path, "mainnet", "a", Decimal("6.76"), now=time.time())
        info = Mock()
        with patch.object(worker, "SERVER_BATCH_PATH", self.path / "server_batch.json"):
            value = worker.lifecycle_unified_account_leverage(
                {"network": "mainnet", "account": "a", "info": info}, {"p2_shared_leverage": True})
        self.assertEqual(value, Decimal("6.76"))
        info.assert_not_called()
        self.assertEqual(info.mock_calls, [])

    def test_missing_snapshot_uses_existing_fallback_without_network(self):
        info = Mock()
        with patch.object(worker, "SERVER_BATCH_PATH", self.path / "server_batch.json"), \
             patch.object(worker, "audit_grid_action") as audit:
            value = worker.lifecycle_unified_account_leverage(
                {"network": "mainnet", "account": "a", "info": info}, {"p2_shared_leverage": True})
        self.assertIsNone(value)
        self.assertEqual(info.mock_calls, [])
        audit.assert_called_once()
