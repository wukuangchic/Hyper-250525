from __future__ import annotations

import copy
import unittest
from decimal import Decimal
from http.client import IncompleteRead
from unittest.mock import patch

import trail_worker as worker


class GridRecoveryGuardTests(unittest.TestCase):
    def fixture(self):
        order = {
            "side": "buy", "is_buy": True, "price": "76.051", "limit_px": "76.051",
            "size": "0.11", "grid_leg": 0, "preserve_fill_size": True,
            "status": "chain_debt", "economic_chain_id": "C2609211801mDys",
            "p3_queue_seq": 42, "chain_debt_at": 100, "iteration": 26220,
            "plan": {"is_buy": True, "size": "0.11", "limit_px": "76.051", "order_type": {"limit": {"tif": "Alo"}}},
        }
        row = {
            "id": "hype-grid", "type": "grid", "status": "active", "coin": "HYPE",
            "network": "mainnet", "account": "0xabc", "grid_lifecycle_version": 2,
            "min_order_value": "10", "sz_decimals": 2, "gap_rate": "0.0005",
            "levels": [order],
        }
        return row, order

    def submit(self, row, order, cache=None, position="0.9", opens=None):
        return worker.lifecycle_submit_order(
            object(), "HYPE", order, 123, row, {"szDecimals": 2, "maxLeverage": 10},
            Decimal(position), Decimal("78"), Decimal("77.99"), Decimal("78.01"),
            set(), opens or [], cache if cache is not None else {}, search_outward=False,
        )

    def test_incomplete_read_recovers_persisted_grid_and_new_exception(self):
        error = str(("Connection broken: IncompleteRead(33208 bytes read, 50626 more expected)",
                     IncompleteRead(b"partial", 50626)))
        row = {"type": "grid", "status": "error", "coin": "xyz:SKHY", "error": error}
        self.assertTrue(worker.grid_row_recoverable_from_error(row))
        self.assertEqual(worker.transient_error_status(IncompleteRead(b"partial", 3)), 0)

    def test_chunked_response_errors_recover_without_recovering_validation_or_cancelled(self):
        for error in ["ChunkedEncodingError: connection broken", "Response ended prematurely"]:
            with self.subTest(error=error):
                self.assertEqual(worker.transient_error_status(RuntimeError(error)), 0)
        for status, error in [("cancelled", "IncompleteRead"), ("error", "invalid private key")]:
            self.assertFalse(worker.grid_row_recoverable_from_error(
                {"type": "grid", "status": status, "coin": "HYPE", "error": error}))

    def test_subminimum_leg_zero_stays_same_chain_without_exchange_retries(self):
        row, order = self.fixture()
        with patch.object(worker, "submit_grid_child_order") as submit, \
             patch.object(worker, "audit_grid_action") as audit:
            for _ in range(3):
                self.assertEqual(self.submit(row, order), worker.GRID_MIN_NOTIONAL_DEFERRED_RESULT)
            submit.assert_not_called()
            self.assertEqual(audit.call_count, 1)
        for key, value in {"size": "0.11", "economic_chain_id": "C2609211801mDys",
                           "p3_queue_seq": 42, "chain_debt_at": 100, "iteration": 26220,
                           "status": "chain_debt"}.items():
            self.assertEqual(order[key], value)
        self.assertEqual(row["levels"], [order])

    def test_qualifying_size_or_price_resumes_and_boundary_ten_is_valid(self):
        for size, price in [("0.14", "76.051"), ("0.11", "100"), ("0.1", "100")]:
            with self.subTest(size=size, price=price):
                row, order = self.fixture()
                with patch.object(worker, "audit_grid_action"):
                    self.submit(row, order)
                order.update(size=size, price=price, limit_px=price)
                with patch.object(worker, "submit_grid_child_order", return_value=(99, "active", {"resting": {"oid": 99}})) as submit:
                    self.assertEqual(self.submit(row, order), "submitted")
                    submit.assert_called_once()
                self.assertEqual(order["size"], size)
                self.assertNotIn("minimum_notional_deferred_signature", order)

    def test_small_reduce_only_close_is_not_blocked(self):
        row, order = self.fixture()
        with patch.object(worker, "submit_grid_child_order", return_value=(99, "active", {})) as submit:
            self.assertEqual(self.submit(row, order, position="-0.9"), "submitted")
            submit.assert_called_once()
            self.assertTrue(order["reduce_only"])

    def test_protected_reverse_debt_is_kept_without_expansion_or_discard(self):
        row, order = self.fixture()
        order.update(p10_never_cancel=True, p10_restore=True)
        with patch.object(worker, "submit_grid_child_order") as submit, \
             patch.object(worker, "audit_grid_action"):
            self.assertEqual(self.submit(row, order), worker.GRID_MIN_NOTIONAL_DEFERRED_RESULT)
            submit.assert_not_called()
        self.assertTrue(order["p10_never_cancel"])
        self.assertEqual(order["size"], "0.11")
        self.assertEqual(order["status"], "chain_debt")

    def test_guard_checks_effective_price_after_outward_search(self):
        row, order = self.fixture()
        order.update(side="sell", is_buy=False, price="90", limit_px="90")
        order["plan"].update(is_buy=False, limit_px="90")
        with patch.object(worker, "next_outward_grid_price", return_value=Decimal("100")), \
             patch.object(worker, "submit_grid_child_order", return_value=(99, "active", {})) as submit:
            result = worker.lifecycle_submit_order(
                object(), "HYPE", order, 123, row, {"szDecimals": 2, "maxLeverage": 10},
                Decimal("-0.9"), Decimal("95"), Decimal("94.99"), Decimal("95.01"),
                set(), [], {}, search_outward=True,
            )
        self.assertEqual(result, "submitted")
        submit.assert_called_once()
        self.assertEqual(order["price"], "100")

    def test_capacity_fallback_to_opening_is_checked_before_submit(self):
        row, order = self.fixture()
        cache = {"grid_action_phase": "p3", "grid_rows": [row]}
        with patch.object(worker, "grid_reduce_only_available_size", return_value=(Decimal("0"), Decimal("0.9"))), \
             patch.object(worker, "audit_grid_action"), \
             patch.object(worker, "submit_grid_child_order") as submit:
            self.assertEqual(self.submit(row, order, cache, position="-0.9"),
                             worker.GRID_MIN_NOTIONAL_DEFERRED_RESULT)
            submit.assert_not_called()
            self.assertFalse(order["reduce_only"])

    def test_p2_retains_locally_deferred_child_after_consuming_confirmed_fill(self):
        row, child = self.fixture()
        source = {"side": "sell", "is_buy": False, "status": "filled",
                  "replacement_pending": True, "grid_leg": 1, "oid": 9,
                  "economic_chain_id": child["economic_chain_id"],
                  "fill": {"px": "76.1", "sz": "0.11"}}
        row["levels"] = [source]
        ctx = {"coin": "HYPE", "asset": {"szDecimals": 2, "maxLeverage": 10},
               "exchange": object(), "now": 123, "position_size": Decimal("0.9"),
               "position_value": Decimal("70.2"), "current_mid": Decimal("78"),
               "best_bid": Decimal("77.99"), "best_ask": Decimal("78.01"),
               "open_orders": [], "open_oids": set(), "fills_by_oid": {}}
        with patch.object(worker, "lifecycle_replacement_from_fill", return_value=child), \
             patch.object(worker, "audit_grid_action"), \
             patch.object(worker, "submit_grid_child_order") as submit:
            count, changed = worker.lifecycle_process_fills(row, ctx, {})
            submit.assert_not_called()
        self.assertTrue(changed)
        self.assertEqual(count, 0)
        self.assertEqual(row["levels"], [child])
        self.assertEqual(child["status"], "chain_debt")
        self.assertEqual(child["size"], "0.11")
        self.assertFalse(source["replacement_pending"])

    def test_matching_existing_subminimum_order_is_adopted_before_guard(self):
        row, order = self.fixture()
        opens = [{"coin": "HYPE", "side": "B", "limitPx": "76.051", "sz": "0.11",
                  "oid": 99, "reduceOnly": False}]
        with patch.object(worker, "submit_grid_child_order") as submit, patch.object(worker, "log_event"):
            self.assertEqual(self.submit(row, order, opens=opens), "submitted")
            submit.assert_not_called()
        self.assertEqual(order["oid"], 99)

    def test_local_deferral_does_not_spend_p3_budget_or_block_next_eligible_debt(self):
        row, order = self.fixture()
        next_order = copy.deepcopy(order)
        next_order.update(size="0.14", p3_queue_seq=43, economic_chain_id="next-chain")
        row["levels"].append(next_order)
        ctx = {
            "network": "mainnet", "account": "0xabc", "coin": "HYPE",
            "asset": {"szDecimals": 2, "maxLeverage": 10}, "exchange": object(),
            "info": object(), "now": 123, "now_ms": 123000,
            "position_size": Decimal("0.9"), "position_value": Decimal("70.2"),
            "position_leverage": Decimal("10"), "current_mid": Decimal("78"),
            "best_bid": Decimal("77.99"), "best_ask": Decimal("78.01"),
            "withdrawable": Decimal("2"), "liquidation_px": None,
            "open_orders": [], "open_oids": set(), "fills_by_oid": {},
        }
        cache = {"grid_rows": [row], "grid_action_phase": "p3", "action_limit_headroom": 200}
        with patch.object(worker, "lifecycle_context", return_value=ctx), \
             patch.object(worker, "audit_grid_action"), \
             patch.object(worker, "submit_grid_child_order", return_value=(99, "active", {})) as submit:
            for candidate in [order, next_order]:
                cache["lifecycle_p3_target"] = candidate
                worker.maintain_grid(row, cache)
            submit.assert_called_once()
        self.assertEqual(cache["lifecycle_p3_restore_attempts"], 1)
        self.assertEqual(order["p3_queue_seq"], 42)
        self.assertEqual(order["status"], "chain_debt")
        self.assertEqual(next_order["status"], "active")


if __name__ == "__main__":
    unittest.main()
