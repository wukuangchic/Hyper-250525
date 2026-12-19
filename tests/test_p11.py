import json
import sqlite3
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

import trail_worker as w
from grid_economic_ledger import connect_db, meta_set
from simple_hyper import p2_events


class P11Tests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.ledger = Path(self.tmp.name) / "ledger.sqlite3"
        self.inbox = Path(self.tmp.name) / "events.sqlite3"
        self.now = 10000
        self.row = {"coin": "BTC", "gap_rate": "0.01", "sz_decimals": 2,
                    "base_buy_size": "1", "base_sell_size": "1", "levels": []}
        self.ctx = {"coin": "BTC", "network": "mainnet", "account": "abc",
                    "now": self.now, "position_size": Decimal("1"),
                    "current_mid": Decimal("100"), "asset": {"szDecimals": 2},
                    "open_orders": [
                        {"coin": "BTC", "side": "B", "limitPx": "98", "sz": "1"},
                        {"coin": "BTC", "side": "A", "limitPx": "102", "sz": "2"},
                    ]}
        self.cache = {"grid_rows": [self.row]}

    def test_pair_and_cooldown(self):
        with patch.object(w, "lifecycle_p11_no_recent_fills", return_value=True), \
             patch.object(w, "audit_grid_action"):
            self.assertTrue(w.lifecycle_p11_refresh(self.row, self.ctx, self.cache))
            self.assertGreater(self.row["levels"][1]["p3_queue_seq"], self.row["levels"][0]["p3_queue_seq"])
            # A birth does not start the promotion cooldown.
            self.assertTrue(w.lifecycle_p11_refresh(self.row, self.ctx, self.cache))
            self.assertFalse(w.lifecycle_p11_refresh(self.row, self.ctx, self.cache))
        entries = self.row["levels"]
        self.assertEqual([(e["side"], Decimal(e["price"]), Decimal(e["size"])) for e in entries],
                         [("buy", Decimal("99"), Decimal("1")), ("sell", Decimal("101"), Decimal("2"))])
        self.assertEqual(len({e["economic_chain_id"] for e in entries}), 2)

    def test_birth_cooldown_is_independent(self):
        with patch.object(w, "lifecycle_p11_no_recent_fills", return_value=True), \
             patch.object(w, "audit_grid_action"):
            self.assertTrue(w.lifecycle_p11_refresh(self.row, self.ctx, self.cache))
            self.row["levels"] = []
            self.ctx["now"] += 3600
            self.assertFalse(w.lifecycle_p11_refresh(self.row, self.ctx, self.cache))
            self.ctx["now"] += 23 * 3600
            self.assertTrue(w.lifecycle_p11_refresh(self.row, self.ctx, self.cache))

    def test_promotes_nearest_and_keeps_identity(self):
        self.row["levels"] = [
            {"status": "chain_debt", "side": "buy", "price": "99", "p3_queue_seq": 5, "economic_chain_id": "a"},
            {"status": "chain_debt", "side": "sell", "price": "100.2", "p3_queue_seq": 7, "economic_chain_id": "b"},
        ]
        with patch.object(w, "lifecycle_p11_no_recent_fills", return_value=True), \
             patch.object(w, "audit_grid_action"):
            self.assertTrue(w.lifecycle_p11_refresh(self.row, self.ctx, self.cache))
        self.assertEqual(self.row["levels"][0]["p3_queue_seq"], 5)
        self.assertEqual(self.row["levels"][1]["p3_queue_seq"], 8)
        self.assertEqual(self.row["levels"][1]["economic_chain_id"], "b")

    def test_missing_side_position_or_history_skips(self):
        with patch.object(w, "lifecycle_p11_no_recent_fills", return_value=False):
            self.assertFalse(w.lifecycle_p11_refresh(self.row, self.ctx, self.cache))
        with patch.object(w, "lifecycle_p11_no_recent_fills", return_value=True):
            self.ctx["position_size"] = Decimal(0)
            self.assertFalse(w.lifecycle_p11_refresh(self.row, self.ctx, self.cache))
            self.ctx["position_size"] = Decimal(1)
            self.ctx["open_orders"].pop()
            self.assertFalse(w.lifecycle_p11_refresh(self.row, self.ctx, self.cache))

    def test_local_history_requires_coverage_and_stream(self):
        db = connect_db(self.ledger)
        for key, value in (("fills_scan_start_ms", 1), ("fills_scan_end_ms", self.now * 1000),
                           ("fills_scan_account", "abc")):
            meta_set(db, key, value)
        db.commit()
        db.close()
        with p2_events.connect(self.inbox) as db:
            db.execute("INSERT INTO stream_health VALUES(?,?,?,?)",
                       ("mainnet", "abc", self.now + 0.5, 0))
        with patch.object(w, "ECONOMIC_LEDGER_DB_PATH", self.ledger), \
             patch("p2_stream_worker.inbox_path", return_value=self.inbox):
            self.assertTrue(w.lifecycle_p11_no_recent_fills("BTC", "mainnet", "abc", self.now))
            with p2_events.connect(self.inbox) as db:
                db.execute("INSERT INTO events VALUES(?,?,?,?,?,?,?)",
                           ("x", "mainnet", "abc", 1, "fill",
                            json.dumps({"coin": "BTC", "time": self.now * 1000}), self.now))
            self.assertFalse(w.lifecycle_p11_no_recent_fills("BTC", "mainnet", "abc", self.now))
            self.assertFalse(w.lifecycle_p11_no_recent_fills("BTC", "mainnet", "other", self.now))
