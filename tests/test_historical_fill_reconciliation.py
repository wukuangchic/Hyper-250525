from __future__ import annotations

import contextlib
import copy
import io
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import reconcile_historical_fills as reconcile
import trail_worker as worker


class HistoricalFillReconciliationTests(unittest.TestCase):
    def setUp(self):
        self.rows = [{"id": "grid", "coin": "xyz:SKHY", "account": "0xabc", "type": "grid",
                      "status": "active", "grid_lifecycle_version": 2, "gap_rate": "0.001",
                      "min_position_value": "-200", "max_position_value": "-50", "levels": []},
                     {"type": "grid", "coin": "BTC", "status": "active", "levels": []}]
        self.manifest = {"execution_scope": {"grid_id": "grid", "coin": "xyz:SKHY", "account": "0xabc"}, "orders": []}
        self.live = []; self.ledger = []; self.summaries = []
        for oid in [10, 20]:
            level = {"oid": oid, "status": "active", "side": "buy", "is_buy": True,
                     "size": "0.08", "price": "140", "grid_leg": 0, "p10_never_cancel": True,
                     "economic_chain_id": str(oid), "plan": {"size": "0.08"}}
            fill = {"oid": oid, "tid": oid+1, "hash": "hash"+str(oid), "coin": "xyz:SKHY",
                    "side": "B", "sz": "0.08", "px": "140", "time": 123000}
            summary = {"economic_chain_id": str(oid), "net_size": "0" if oid == 10 else "0.03",
                       "flat": oid == 10, "fees": "0.01", "cash_flow": "1"}
            self.rows[0]["levels"].append(level)
            self.live.append(fill); self.summaries.append(summary)
            self.ledger.append({"oid": str(oid), "economic_chain_id": str(oid), "raw_json": json.dumps(fill)})
            self.manifest["orders"].append({"oid": oid, "classification": "confirmed_fully_filled",
                "fill": fill, "economic_chain_id": str(oid), "chain_summary": summary,
                "local_status": "active", "grid_leg": 0, "p10_protected": True})

    def run_replay(self, rows=None, opens=None):
        return reconcile.reconcile_rows(self.rows if rows is None else rows, self.manifest,
                                        self.live, opens or [], self.ledger, self.summaries, 456)

    def test_replay_retains_originals_and_residual_without_mutating_input(self):
        before = copy.deepcopy(self.rows)
        result, report = self.run_replay()
        self.assertEqual(self.rows, before)
        self.assertEqual(report["changed_oids"], [10, 20])
        self.assertEqual(report["residual_count"], 1)
        self.assertEqual(result[1], before[1])
        for old, new in zip(before[0]["levels"], result[0]["levels"]):
            self.assertEqual(new[reconcile.MARKER]["original_record"], old)
            self.assertEqual(new["status"], "filled")
            self.assertFalse(new["replacement_pending"])
            self.assertTrue(new["p10_never_cancel"])
        residual = result[0]["historical_chain_residuals"]["20"]
        self.assertFalse(residual["automatic_submission"])
        self.assertEqual(residual["chain_summary"], self.summaries[1])
        self.assertEqual({k:v for k,v in result[0].items() if k not in {"levels","historical_chain_residuals"}},
                         {k:v for k,v in before[0].items() if k != "levels"})

    def test_replay_is_byte_identical_on_repeat_and_does_not_duplicate_residual(self):
        first, _ = self.run_replay()
        second, report = self.run_replay(first)
        self.assertEqual(json.dumps(first), json.dumps(second))
        self.assertEqual(report["changed_oids"], [])
        self.assertEqual(len(second[0]["historical_chain_residuals"]), 1)

    def test_any_target_still_open_aborts_batch(self):
        with self.assertRaisesRegex(ValueError, "still open"):
            self.run_replay(opens=[{"oid": 20}])

    def test_missing_duplicate_or_changed_fill_aborts_without_partial_mutation(self):
        before = copy.deepcopy(self.rows)
        for kind in ["missing", "duplicate", "changed"]:
            with self.subTest(kind=kind):
                saved = copy.deepcopy(self.live)
                if kind == "missing": self.live.pop()
                elif kind == "duplicate": self.live.append(copy.deepcopy(self.live[-1]))
                else: self.live[-1] = dict(self.live[-1], hash="wrong")
                with self.assertRaises(ValueError): self.run_replay()
                self.assertEqual(self.rows, before)
                self.live = saved

    def test_partial_fill_and_wrong_chain_are_not_treated_as_full_fill(self):
        for key, value in [("size", "0.09"), ("economic_chain_id", "other"), ("price", "141")]:
            with self.subTest(key=key):
                old = self.rows[0]["levels"][-1][key]
                self.rows[0]["levels"][-1][key] = value
                with self.assertRaises(ValueError): self.run_replay()
                self.rows[0]["levels"][-1][key] = old

    def test_changed_account_or_chain_economics_aborts(self):
        self.rows[0]["account"] = "0xother"
        with self.assertRaises(ValueError): self.run_replay()
        self.rows[0]["account"] = "0xabc"
        self.summaries = copy.deepcopy(self.summaries)
        self.summaries[1]["net_size"] = "0.04"
        with self.assertRaisesRegex(ValueError, "economics changed"): self.run_replay()

    def test_existing_successor_or_pending_intent_aborts(self):
        child = {"source_oid": 10}
        self.rows[0]["levels"].append(child)
        with self.assertRaisesRegex(ValueError, "successor"): self.run_replay()
        self.rows[0]["levels"].pop()
        for key in ["birth_market_intents", "p10_promotion_intent"]:
            self.rows[0][key] = [{"status": "submitting"}]
            with self.assertRaisesRegex(ValueError, "intent"): self.run_replay()
            self.rows[0].pop(key)

    def test_corrupted_residual_or_marker_is_not_silently_overwritten(self):
        updated, _ = self.run_replay()
        updated[0]["historical_chain_residuals"]["20"]["automatic_submission"] = True
        with self.assertRaises(ValueError): self.run_replay(updated)

    def test_retained_history_survives_repeated_worker_pruning(self):
        updated, _ = self.run_replay()
        updated[0]["levels"].extend({"status": "filled", "side": "buy", "oid": n} for n in range(100, 300))
        for _ in range(3): worker.prune_grid_level_history(updated)
        self.assertEqual([r["oid"] for r in updated[0]["levels"]], [10, 20])

    def test_completed_history_cannot_trigger_p2_p5_or_p3_submission(self):
        updated, _ = self.run_replay()
        # Even a stale replacement_pending flag cannot re-arm a reconciled fill.
        updated[0]["levels"][0]["replacement_pending"] = True
        with patch.object(worker, "lifecycle_submit_order", side_effect=AssertionError("must never submit")):
            self.assertEqual(worker.lifecycle_process_fills(updated[0], {}, {}), (0, False))
            self.assertEqual(worker.lifecycle_process_anomalies(updated[0], {}, {}), (0, False))
        self.assertEqual(worker.lifecycle_p3_pending_pool(updated, [0]), [])

    def test_cli_apply_twice_only_writes_state_and_audit_once(self):
        import grid_economic_ledger as ledger
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); (root/"logs").mkdir()
            (root/"server_batch.json").write_text(json.dumps(self.rows))
            manifest_path = root/"manifest.json"; manifest_path.write_text(json.dumps(self.manifest))
            args = ["reconcile", "--manifest", str(manifest_path), "--state-dir", str(root)]
            with patch("sys.argv", args), patch.object(ledger, "paged_history", return_value=self.live), \
                 patch.object(ledger, "request_info", return_value=[]), \
                 patch.object(reconcile, "ledger_evidence", return_value=(self.ledger, self.summaries)), \
                 contextlib.redirect_stdout(io.StringIO()):
                reconcile.main()
                self.assertFalse((root/"reconciliations").exists())
                with patch("sys.argv", args+["--apply"]): reconcile.main()
                first_state = (root/"server_batch.json").read_bytes()
                first_audit = (root/"logs/trail-action-audit.jsonl").read_bytes()
                files = sorted(str(v) for v in (root/"reconciliations").rglob("*"))
                with patch("sys.argv", args+["--apply"]): reconcile.main()
                self.assertEqual((root/"server_batch.json").read_bytes(), first_state)
                self.assertEqual((root/"logs/trail-action-audit.jsonl").read_bytes(), first_audit)
                self.assertEqual(sorted(str(v) for v in (root/"reconciliations").rglob("*")), files)
                event = json.loads(first_audit)
                self.assertNotIn("oid", event); self.assertNotIn("result", event)

    def test_readonly_ledger_does_not_insert_fills(self):
        import grid_economic_ledger as ledger
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)/"ledger.sqlite3"
            db = ledger.connect_db(path)
            db.commit(); db.close()
            before = path.read_bytes()
            fills, _ = reconcile.ledger_evidence(path, [10, 20])
            self.assertEqual(fills, [])
            self.assertEqual(path.read_bytes(), before)
            with sqlite3.connect(path) as db:
                self.assertEqual(db.execute("select count(*) from fills").fetchone()[0], 0)

    def test_retained_state_and_summary_audit_do_not_duplicate_ledger_fills(self):
        import grid_economic_ledger as ledger
        updated, _ = self.run_replay()
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)/"ledger.sqlite3"
            db = ledger.connect_db(path)
            ledger.ingest_fills(db, self.live)
            before = [tuple(v) for v in db.execute("select fill_key,fee,closed_pnl,px,sz from fills order by fill_key")]
            state = Path(folder)/"server_batch.json"; state.write_text(json.dumps(updated))
            for index in range(2):
                ledger.ingest_state(db, state)
                ledger.ingest_action_record(db, index, {"ts": 456, "action": "historical_fill_state_reconciled",
                                                        "manifest_sha256": "manifest", "target_count": 2})
                ledger.ingest_fills(db, self.live)
            after = [tuple(v) for v in db.execute("select fill_key,fee,closed_pnl,px,sz from fills order by fill_key")]
            self.assertEqual(after, before)
            self.assertEqual(db.execute("select count(*) from fills").fetchone()[0], 2)
            self.assertTrue(all(v[0] == "grid_state" for v in db.execute("select origin_action from order_map")))
            db.close()


if __name__ == "__main__":
    unittest.main()
