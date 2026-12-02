import copy
import json
import unittest
from decimal import Decimal
from unittest.mock import Mock, patch

import trail_worker as worker


class P9RestoreCooldownTests(unittest.TestCase):
    def cancel(self, result=None, error=None, confirmed_at=100):
        entry = {"status": "active", "oid": 99, "size": "0.13", "side": "buy",
                 "grid_leg": 1, "economic_chain_id": "original-chain", "p3_queue_seq": 8}
        row = {"id": "test-grid", "levels": [entry]}
        exchange = Mock()
        exchange.bulk_cancel.return_value = result or {"status": "ok", "response": {"data": {"statuses": ["success"]}}}
        exchange.bulk_cancel.side_effect = error
        cache = {"grid_rows": [row], "action_limit_headroom": 10}
        with patch("trail_worker.audit_grid_action"), patch("trail_worker.time.time", return_value=confirmed_at):
            accepted = worker.lifecycle_cancel_p7_candidate(
                exchange, "BTC", row, entry, Decimal("1"), Decimal("0.3"),
                Decimal("0.1"), 100, cache,
            )
        return accepted, row, entry, exchange, cache

    def test_confirmed_cancel_cools_for_exactly_one_hour_and_survives_reload(self):
        accepted, row, entry, exchange, cache = self.cancel()
        self.assertTrue(accepted)
        self.assertEqual(entry["p9_restore_not_before"], 3700)
        self.assertEqual(entry["economic_chain_id"], "original-chain")
        self.assertEqual(entry["size"], "0.13")
        restored = json.loads(json.dumps(row))
        saved = copy.deepcopy(restored)
        self.assertEqual(worker.lifecycle_p3_pending_pool([restored], [0], now=3699), [])
        self.assertEqual(worker.lifecycle_p3_pending_pool([restored], [0], now=3700), [(0, restored["levels"][0])])
        self.assertEqual(worker.lifecycle_p3_pending_pool([restored], [0], now=3701), [(0, restored["levels"][0])])
        self.assertEqual(restored, saved)
        # A repeated classification of the already-cleared OID cannot reset time.
        self.assertFalse(worker.lifecycle_cancel_p7_candidate(
            exchange, "BTC", row, entry, Decimal("1"), Decimal("0.3"),
            Decimal("0.1"), 200, cache,
        ))
        self.assertEqual(entry["p9_restore_not_before"], 3700)

    def test_hour_starts_at_exchange_confirmation_not_worker_round_start(self):
        accepted, _, entry, _, _ = self.cancel(confirmed_at=145)
        self.assertTrue(accepted)
        self.assertEqual(entry["p9_cancel_confirmed_at"], 145)
        self.assertEqual(entry["p9_restore_not_before"], 3745)

    def test_cancel_rejection_and_exception_do_not_create_cooldown(self):
        for kwargs in [
            {"result": {"status": "err", "response": "rejected"}},
            {"result": {"status": "ok", "response": {"data": {"statuses": [{"error": "unknownOid"}]}}}},
            {"error": TimeoutError("timeout")},
        ]:
            with self.subTest(kwargs=kwargs):
                accepted, row, entry, _, _ = self.cancel(**kwargs)
                self.assertFalse(accepted)
                self.assertNotIn("p9_restore_not_before", entry)
                self.assertEqual(entry["oid"], 99)
                self.assertEqual(entry["p3_queue_seq"], 8)

    def test_other_debt_and_legacy_p9_metadata_are_not_retroactively_cooled(self):
        old = {"status": "chain_debt", "p3_queue_seq": 8, "p9_restore": True,
               "p9_cancelled_at": 99, "p3_p9_deferred_at": 99}
        p5 = {"status": "chain_debt", "p3_queue_seq": 9, "p5_restore_queued_at": 99}
        regular = {"status": "margin", "p3_queue_seq": 10}
        rows = [{"levels": [old, p5, regular]}]
        self.assertEqual([e["p3_queue_seq"] for _, e in worker.lifecycle_p3_pending_pool(rows, [0], now=100)], [10, 9, 8])

    def test_cooling_entries_do_not_consume_candidate_scan_slots(self):
        cooling = [{"status": "chain_debt", "p3_queue_seq": i + 100,
                    "p9_restore_not_before": 3700, "id": f"cool-{i}"} for i in range(11)]
        ready = {"status": "chain_debt", "p3_queue_seq": 1, "id": "ready"}
        rows = [{"type": "grid", "status": "active", "coin": "BTC", "levels": cooling + [ready]}]
        targets = []
        def maintain(row, cache):
            if cache.get("grid_action_phase") == "p3":
                targets.append(cache["lifecycle_p3_target"]["id"])
            return row, False
        with (
            patch("trail_worker.time.time", return_value=100),
            patch("trail_worker.load_server_batch", return_value=rows),
            patch("trail_worker.maintain_grid", side_effect=maintain),
            patch("trail_worker.prune_done_rows", return_value=(rows, False)),
            patch("trail_worker.prune_grid_level_history", return_value=False),
            patch("trail_worker.save_server_batch"),
        ):
            worker.run_once()
        self.assertEqual(targets, ["ready"])
        self.assertEqual([e["p3_queue_seq"] for e in cooling], list(range(100, 111)))

    def test_direct_p3_target_cannot_bypass_cooldown_or_spend_budget(self):
        entry = {"side": "buy", "is_buy": True, "status": "chain_debt", "grid_leg": 1,
                 "price": "60", "size": "1", "p3_queue_seq": 3, "p9_restore_not_before": 3700}
        row = {"type": "grid", "status": "active", "grid_lifecycle_version": 2,
               "network": "mainnet", "account": "0xabc", "coin": "BTC",
               "gap_rate": "0.01", "levels": [entry]}
        ctx = {"network": "mainnet", "account": "0xabc", "coin": "BTC",
               "asset": {"szDecimals": 2}, "exchange": object(), "info": object(),
               "now": 100, "now_ms": 100000, "position_size": Decimal("0"),
               "position_value": Decimal("0"), "current_mid": Decimal("100"),
               "best_bid": Decimal("99"), "best_ask": Decimal("101"),
               "withdrawable": Decimal("2.1"), "liquidation_px": None,
               "open_orders": [], "open_oids": set(), "fills_by_oid": {}}
        cache = {"grid_rows": [row], "grid_action_phase": "p3", "action_limit_raw_deficit": -1,
                 "lifecycle_p3_target": entry}
        with patch("trail_worker.lifecycle_context", return_value=ctx), patch("trail_worker.lifecycle_submit_order") as submit:
            worker.maintain_grid(row, cache)
        submit.assert_not_called()
        self.assertEqual(cache.get("lifecycle_p3_restore_attempts", 0), 0)
        self.assertEqual(entry["p3_queue_seq"], 3)
        self.assertEqual(entry["p9_restore_not_before"], 3700)


if __name__ == "__main__":
    unittest.main()
