import unittest
from decimal import Decimal
from unittest.mock import patch

import trail_worker as worker


class RestoreBudgetTests(unittest.TestCase):
    def test_p1_success_blocks_entire_p3_phase_for_one_round_only(self):
        rows = [{"type": "grid", "status": "active", "coin": coin,
                 "levels": [{"status": worker.GRID_CHAIN_DEBT_STATUS, "p3_queue_seq": n}]}
                for n, coin in enumerate(("BTC", "xyz:JPY"), 1)]
        phases = []

        def maintain(row, cache):
            phase = cache["grid_action_phase"]
            phases.append(phase)
            cache["action_limit_headroom"] = 20000
            if phase == "p1" and row is rows[0] and first_round:
                cache["lifecycle_p1_cancelled"] = True
            return row, False

        with patch("trail_worker.load_server_batch", return_value=rows), \
             patch("trail_worker.maintain_grid", side_effect=maintain), \
             patch("trail_worker.prune_done_rows", return_value=(rows, False)), \
             patch("trail_worker.prune_grid_level_history", return_value=False), \
             patch("trail_worker.save_server_batch"):
            first_round = True
            worker.run_once()
            self.assertNotIn("p3", phases)
            self.assertIn("p4", phases)
            self.assertIn("p7", phases)
            first_round = False
            phases.clear()
            worker.run_once()
            self.assertEqual(phases.count("p3"), 2)

    def test_worker_skips_only_p3_when_headroom_is_low(self):
        rows = [{"type": "grid", "status": "active", "coin": "BTC",
                 "levels": [{"status": worker.GRID_CHAIN_DEBT_STATUS, "p3_queue_seq": 1}]}]
        phases = []

        def maintain(row, cache):
            phase = cache.get("grid_action_phase")
            phases.append(phase)
            cache["action_limit_headroom"] = 9999
            return row, False

        with patch("trail_worker.load_server_batch", return_value=rows), \
             patch("trail_worker.maintain_grid", side_effect=maintain), \
             patch("trail_worker.prune_done_rows", return_value=(rows, False)), \
             patch("trail_worker.prune_grid_level_history", return_value=False), \
             patch("trail_worker.save_server_batch"):
            worker.run_once()
        self.assertNotIn("p3", phases)
        self.assertIn("p4", phases)

    def test_deficit_boundary(self):
        for deficit, allowed in [(-10001, True), (-10000, True), (-9999, False), (0, False), (5, False)]:
            self.assertEqual(worker.lifecycle_p3_restore_allowed({"action_limit_raw_deficit": deficit}), allowed)
        self.assertFalse(worker.lifecycle_p3_restore_allowed({}))
        self.assertFalse(worker.lifecycle_p3_restore_allowed({"action_limit_headroom": 9999}))

    @patch("trail_worker.audit_grid_action")
    def test_p8_cancelled_order_requires_ninety_percent_headroom(self, audit):
        row = {"levels": []}
        ctx = {"coin": "BTC", "withdrawable": Decimal("1"), "open_orders": [
            {"coin": "BTC", "side": "B", "limitPx": "80", "sz": "1", "oid": 1}
        ]}
        order = {"p8_cancelled_at": 1, "plan": {"is_buy": True, "limit_px": Decimal("10"), "size": Decimal("1")}}
        self.assertFalse(worker.lifecycle_p8_submission_would_exceed_cap(row, order, ctx))
        order["plan"]["limit_px"] = Decimal("11")
        self.assertTrue(worker.lifecycle_p8_submission_would_exceed_cap(row, order, ctx))
        order["p8_restore_budget_pending"] = False
        self.assertFalse(worker.lifecycle_p8_submission_would_exceed_cap(row, order, ctx))
        order["p8_restore_budget_pending"] = True
        ctx["withdrawable"] = None
        self.assertTrue(worker.lifecycle_p8_submission_would_exceed_cap(row, order, ctx))

    @patch("trail_worker.audit_grid_action")
    def test_isolated_uses_projected_withdrawable(self, audit):
        row = {"levels": []}
        ctx = {"coin": "BTC", "withdrawable": Decimal("3"), "position_leverage_mode": "isolated",
               "position_leverage": Decimal("10"), "asset": {"maxLeverage": 10},
               "open_orders": [{"coin": "BTC", "side": "B", "limitPx": "15", "sz": "1", "oid": 1}]}
        order = {"p8_restore_budget_pending": True,
                 "plan": {"is_buy": True, "limit_px": Decimal("10"), "size": Decimal("1")}}
        self.assertTrue(worker.lifecycle_p8_submission_would_exceed_cap(row, order, ctx))


if __name__ == "__main__":
    unittest.main()
