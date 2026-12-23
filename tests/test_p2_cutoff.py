import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import trail_worker as worker
from simple_hyper import p2_events as inbox


class CutoffTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / "events.sqlite3"

    def add(self, oid, ts):
        with patch.object(inbox.time, "time", return_value=ts):
            inbox.ingest(self.path, "mainnet", "A", "fill", [{"oid": oid, "tid": ts}])

    def test_new_revision_and_boundary_stay_for_stream(self):
        self.add(1, 90)
        self.add(2, 95)
        self.add(1, 100)
        self.add(3, 101)
        job = inbox.claim(self.path, cutoff=100)
        self.assertEqual(job["oid"], 2)
        self.add(2, 102)
        inbox.settle(self.path, job, done=True)
        self.assertIsNone(inbox.claim(self.path, cutoff=100))
        jobs = [inbox.claim(self.path) for _ in range(3)]
        self.assertEqual({j["oid"] for j in jobs}, {1, 2, 3})
        self.assertIsNone(inbox.claim(self.path))

    def test_rest_and_anomaly_skip_new_terminal(self):
        ctx = dict(network="mainnet", account="a", open_oids=set(), fills_by_oid={},
                   order_status_by_oid={1: {"order": {"status": "filled", "statusTimestamp": 100001}}})
        row = {"levels": [dict(oid=1, side="buy", status="active")]}
        cache = dict(p2_cutoff=100, p2_durable_submissions=True)
        with patch("p2_stream_worker.inbox_path", return_value=self.path), patch.object(
                worker, "lifecycle_targeted_fill") as fetch:
            worker.lifecycle_process_fills(row, ctx, cache)
            worker.lifecycle_process_anomalies(row, ctx, cache)
            fetch.assert_not_called()
            self.assertEqual(row["levels"][0]["status"], "active")
            self.assertFalse(worker.periodic_p2_deferred(ctx, cache, 1, fill={"time": 99000}))
            self.add(1, 101)
            self.assertTrue(worker.periodic_p2_deferred(ctx, cache, 1, fill={"time": 99000}))
