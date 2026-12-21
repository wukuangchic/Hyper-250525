import unittest
from decimal import Decimal
from unittest.mock import Mock, patch

import trail_worker as worker


class P8OrderCapTests(unittest.TestCase):
    def setUp(self):
        self.buy_near = {
            "side": "buy", "status": "active", "oid": 101, "is_buy": True,
            "price": "90", "size": "1", "reduce_only": False,
            "grid_leg": 1, "economic_chain_id": "buy-near",
        }
        self.buy_far = {
            "side": "buy", "status": "active", "oid": 102, "is_buy": True,
            "price": "80", "size": "1", "reduce_only": False,
            "grid_leg": 1, "economic_chain_id": "buy-far",
        }
        self.sell_near = {
            "side": "sell", "status": "active", "oid": 201, "is_buy": False,
            "price": "110", "size": "1", "reduce_only": False,
            "grid_leg": 1, "economic_chain_id": "sell-near",
        }
        self.sell_far = {
            "side": "sell", "status": "active", "oid": 202, "is_buy": False,
            "price": "120", "size": "1", "reduce_only": False,
            "grid_leg": 1, "economic_chain_id": "sell-far",
        }
        self.old_debt = {
            "side": "buy", "status": worker.GRID_CHAIN_DEBT_STATUS,
            "p3_queue_seq": 5, "size": "0.1",
        }
        self.row = {
            "id": "grid-btc", "type": "grid", "status": "active",
            "network": "mainnet", "account": "0xabc", "coin": "BTC",
            "gap_rate": "0.01", "sz_decimals": 3,
            "levels": [self.buy_near, self.buy_far, self.sell_near, self.sell_far, self.old_debt],
        }
        self.exchange = Mock()
        self.exchange.bulk_cancel.return_value = {
            "status": "ok", "response": {"data": {"statuses": ["success"]}}
        }
        self.ctx = {
            "network": "mainnet", "account": "0xabc", "coin": "BTC",
            "asset": {"szDecimals": 3}, "exchange": self.exchange,
            "now": 1000, "current_mid": Decimal("100"),
            "withdrawable": Decimal("1"),
            "open_orders": [
                {"coin": "BTC", "side": "B", "limitPx": "90", "sz": "1", "oid": 101, "reduceOnly": False},
                {"coin": "BTC", "side": "B", "limitPx": "80", "sz": "1", "oid": 102, "reduceOnly": False},
                {"coin": "BTC", "side": "A", "limitPx": "110", "sz": "1", "oid": 201, "reduceOnly": False},
                {"coin": "BTC", "side": "A", "limitPx": "120", "sz": "1", "oid": 202, "reduceOnly": False},
            ],
        }
        self.cache = {"grid_rows": [self.row], "action_limit_headroom": 10}

    def test_cancels_only_one_order_per_round_and_queues_at_smallest_seq(self):
        with patch("trail_worker.audit_grid_action"):
            count, changed = worker.lifecycle_enforce_p8_order_cap(self.row, self.ctx, self.cache)

        self.assertEqual(count, 1)
        self.assertTrue(changed)
        self.assertEqual(
            [call.args[0] for call in self.exchange.bulk_cancel.call_args_list],
            [[{"coin": "BTC", "oid": 102}]],
        )
        self.assertEqual(self.buy_far["status"], worker.GRID_CHAIN_DEBT_STATUS)
        self.assertEqual(self.sell_far["status"], "active")
        self.assertIsNone(self.buy_far["oid"])
        self.assertEqual(self.sell_far["oid"], 202)
        self.assertEqual(self.buy_far["p3_queue_seq"], 4)
        self.assertNotIn("p3_queue_seq", self.sell_far)
        self.assertEqual(self.buy_far["economic_chain_id"], "buy-far")
        self.assertEqual(self.sell_far["economic_chain_id"], "sell-far")

    def test_cancelled_partial_bundle_requeues_only_exchange_remainder(self):
        self.buy_far.update({
            "size": "1", "p8_bundle_id": "bundle-1",
            "p8_chain_allocations": [
                {"economic_chain_id": "chain-a", "size": "0.4"},
                {"economic_chain_id": "chain-b", "size": "0.6"},
            ],
        })
        self.ctx["open_orders"][1]["sz"] = "0.5"

        with patch("trail_worker.audit_grid_action"):
            count, changed = worker.lifecycle_enforce_p8_order_cap(self.row, self.ctx, self.cache)

        self.assertEqual((count, changed), (1, True))
        self.assertEqual(self.buy_far["size"], "0.5")
        self.assertEqual(self.buy_far["p8_chain_allocations"][0]["size"], "0.2")
        self.assertEqual(self.buy_far["p8_chain_allocations"][1]["size"], "0.3")
        self.assertEqual(self.buy_far["status"], worker.GRID_CHAIN_DEBT_STATUS)

    def test_cancel_quota_is_shared_across_coins_and_survives_errors(self):
        other_row = dict(self.row, id="grid-eth", coin="ETH", levels=[])
        other_ctx = dict(self.ctx, coin="ETH", open_orders=[
            {"coin": "ETH", "side": "B", "limitPx": "90", "sz": "1", "oid": 301},
            {"coin": "ETH", "side": "B", "limitPx": "80", "sz": "1", "oid": 302},
        ])
        self.exchange.bulk_cancel.side_effect = TimeoutError()
        with patch("trail_worker.audit_grid_action"):
            self.assertEqual(worker.lifecycle_enforce_p8_order_cap(self.row, self.ctx, self.cache), (0, False))
            self.assertEqual(worker.lifecycle_enforce_p8_order_cap(other_row, other_ctx, self.cache), (0, False))
        self.exchange.bulk_cancel.assert_called_once_with([{"coin": "BTC", "oid": 102}])

    def test_dynamic_cap_uses_maximum_of_100_and_one_hundred_times_withdrawable(self):
        self.ctx["withdrawable"] = Decimal("3")
        self.ctx["open_orders"] = [
            {"coin": "BTC", "side": "B", "limitPx": "100", "sz": "2.5", "oid": 101, "reduceOnly": False},
            {"coin": "BTC", "side": "A", "limitPx": "100", "sz": "2.5", "oid": 201, "reduceOnly": False},
        ]

        with patch("trail_worker.audit_grid_action"):
            count, changed = worker.lifecycle_enforce_p8_order_cap(self.row, self.ctx, self.cache)

        self.assertEqual(Decimal("300"), max(Decimal("100"), self.ctx["withdrawable"] * Decimal("100")))
        self.assertEqual((0, False), (count, changed))
        self.exchange.bulk_cancel.assert_not_called()

    def test_reduce_only_orders_do_not_count_toward_cap(self):
        self.ctx["open_orders"] = [
            {"coin": "BTC", "side": "B", "limitPx": "500", "sz": "1", "oid": 301, "reduceOnly": True},
        ]

        with patch("trail_worker.audit_grid_action"):
            count, changed = worker.lifecycle_enforce_p8_order_cap(self.row, self.ctx, self.cache)

        self.assertEqual((0, False), (count, changed))
        self.exchange.bulk_cancel.assert_not_called()

    def test_isolated_cap_uses_leverage_times_withdrawable(self):
        self.ctx.update({
            "asset": {"szDecimals": 3, "maxLeverage": 5},
            "position_leverage_mode": "isolated",
            "position_leverage": Decimal("5"),
            "withdrawable": Decimal("3"),
            "open_orders": [
                {"coin": "BTC", "side": "B", "limitPx": "10", "sz": "1", "oid": 301, "reduceOnly": False},
                {"coin": "BTC", "side": "B", "limitPx": "8", "sz": "1", "oid": 302, "reduceOnly": False},
            ],
        })

        with patch("trail_worker.audit_grid_action"):
            count, changed = worker.lifecycle_enforce_p8_order_cap(self.row, self.ctx, self.cache)

        self.assertEqual((1, True), (count, changed))
        self.exchange.bulk_cancel.assert_called_once_with([{"coin": "BTC", "oid": 302}])

    def test_p8_preserves_last_order_even_when_it_exceeds_cap(self):
        self.ctx.update({
            "asset": {"szDecimals": 3, "onlyIsolated": True, "maxLeverage": 2},
            "withdrawable": Decimal("20"),
            "open_orders": [
                {"coin": "BTC", "side": "B", "limitPx": "20", "sz": "1", "oid": 301, "reduceOnly": False},
            ],
        })

        with patch("trail_worker.audit_grid_action"):
            count, changed = worker.lifecycle_enforce_p8_order_cap(self.row, self.ctx, self.cache)

        self.assertEqual((0, False), (count, changed))
        self.exchange.bulk_cancel.assert_not_called()

    def test_p3_budget_check_defers_second_order_that_would_exceed_cap(self):
        self.ctx.update({
            "asset": {"szDecimals": 3, "maxLeverage": 10},
            "position_leverage_mode": "isolated",
            "position_leverage": Decimal("10"),
            "withdrawable": Decimal("2"),
            "open_orders": [
                {"coin": "BTC", "side": "B", "limitPx": "15", "sz": "1", "oid": 401, "reduceOnly": False},
            ],
        })
        candidate = {
            "side": "buy",
            "plan": {"is_buy": True, "limit_px": Decimal("10"), "size": Decimal("1")},
        }

        deferred = worker.lifecycle_p8_submission_would_exceed_cap(
            self.row, candidate, self.ctx
        )

        self.assertTrue(deferred)

    def test_p3_budget_check_allows_the_last_order_exception(self):
        self.row["levels"] = [self.old_debt]
        self.ctx.update({
            "asset": {"szDecimals": 3, "onlyIsolated": True, "maxLeverage": 2},
            "withdrawable": Decimal("20"),
            "open_orders": [],
        })
        candidate = {
            "side": "buy",
            "plan": {"is_buy": True, "limit_px": Decimal("20"), "size": Decimal("1")},
        }

        deferred = worker.lifecycle_p8_submission_would_exceed_cap(
            self.row, candidate, self.ctx
        )

        self.assertFalse(deferred)

    def test_p3_budget_check_includes_local_active_orders_missing_from_snapshot(self):
        self.ctx.update({
            "asset": {"szDecimals": 3, "maxLeverage": 10},
            "position_leverage_mode": "isolated",
            "position_leverage": Decimal("10"),
            "withdrawable": Decimal("2"),
            "open_orders": [],
        })
        self.row["levels"] = [self.buy_near]
        candidate = {
            "side": "buy",
            "plan": {"is_buy": True, "limit_px": Decimal("10"), "size": Decimal("1")},
        }

        deferred = worker.lifecycle_p8_submission_would_exceed_cap(
            self.row, candidate, self.ctx
        )

        self.assertTrue(deferred)

    def test_p3_budget_check_projects_isolated_margin_reserved_by_candidate(self):
        self.ctx.update({
            "asset": {"szDecimals": 3, "maxLeverage": 10},
            "position_leverage_mode": "isolated",
            "position_leverage": Decimal("10"),
            "withdrawable": Decimal("3"),
            "open_orders": [
                {"coin": "BTC", "side": "B", "limitPx": "18", "sz": "1", "oid": 401, "reduceOnly": False},
            ],
        })
        candidate = {
            "side": "buy",
            "plan": {"is_buy": True, "limit_px": Decimal("10"), "size": Decimal("1")},
        }

        # Current cap is $30, but this $10 order reserves $1 of isolated
        # margin, reducing the cap P8 will see to $20.
        deferred = worker.lifecycle_p8_submission_would_exceed_cap(
            self.row, candidate, self.ctx
        )

        self.assertTrue(deferred)


if __name__ == "__main__":
    unittest.main()
