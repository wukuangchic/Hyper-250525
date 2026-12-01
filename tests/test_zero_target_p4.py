import unittest
from decimal import Decimal
from unittest.mock import patch

from trail_worker import (
    GRID_CHAIN_DEBT_STATUS,
    lifecycle_p3_pending_pool,
    lifecycle_p3_reduce_only_capacity_fallback,
    lifecycle_p4_use_fixed_fee_gap,
    lifecycle_p4_zero_target_reduce,
)


class ZeroTargetP4Tests(unittest.TestCase):
    def setUp(self):
        self.row = {
            "id": "spcx",
            "gap_rate": "0.01",
            "base_sell_size": "0.12",
            "levels": [],
        }
        self.ctx = {
            "coin": "xyz:SPCX", "asset": {"szDecimals": 2, "maxLeverage": 10},
            "position_size": Decimal("0.23"), "position_value": Decimal("23"),
            "current_mid": Decimal("100"), "now": 123, "open_orders": [],
        }
        self.cache = {"grid_rows": [self.row]}

    def test_legacy_custom_gap_is_resolved_once(self):
        self.row["gap"] = "1%"
        self.ctx.update(info=object(), account="account", dex="xyz")

        def resolve(args, *unused):
            args.resolved_grid_gap_spec = ["0.02% (minTick + maker + taker)"]
            return Decimal("0.0002")

        with patch("trail_worker.resolve_grid_spacing", side_effect=resolve) as calculate:
            with patch("trail_worker.audit_grid_action"):
                self.assertTrue(lifecycle_p4_use_fixed_fee_gap(self.row, self.ctx))
                self.assertFalse(lifecycle_p4_use_fixed_fee_gap(self.row, self.ctx))
        calculate.assert_called_once()
        self.assertEqual(self.row["gap_rate"], "0.0002")

    def test_promotes_a_single_existing_reduction_each_round(self):
        debt = {
            "status": GRID_CHAIN_DEBT_STATUS, "side": "sell", "is_buy": False,
            "price": "101", "size": "0.12", "p3_queue_seq": 2,
            "economic_chain_id": "test-existing-chain",
        }
        older = dict(debt, p3_queue_seq=1)
        other = {"levels": [dict(debt, p3_queue_seq=12)]}
        self.row["levels"] = [older, debt]
        self.cache["grid_rows"].append(other)
        for expected in (13, 14, 15):
            with patch("trail_worker.audit_grid_action"):
                self.assertEqual(lifecycle_p4_zero_target_reduce(self.row, self.ctx, self.cache),
                                 ("prioritized", True))
            self.assertEqual(debt["p3_queue_seq"], expected)
            self.assertIs(lifecycle_p3_pending_pool([self.row, other], [0, 1])[0][1], debt)
        self.assertEqual(len(self.row["levels"]), 2)
        self.assertEqual((debt["price"], debt["size"], debt["economic_chain_id"]),
                         ("101", "0.12", "test-existing-chain"))
        self.assertTrue(debt["reduce_only"])
        self.assertFalse(lifecycle_p3_reduce_only_capacity_fallback(
            self.row, debt, Decimal("0.01"), 124, self.ctx["coin"],
            {"grid_action_phase": "p3"},
        ))

    def test_new_passive_order_respects_available_inventory_and_threshold(self):
        with patch("trail_worker.audit_grid_action"):
            self.assertEqual(lifecycle_p4_zero_target_reduce(self.row, self.ctx, self.cache),
                             ("enqueued", True))
        order, = self.row["levels"]
        self.assertEqual((order["side"], order["price"], order["size"]), ("sell", "101", "0.12"))
        self.assertTrue(order["zero_target_reduce_only"])
        self.ctx["open_orders"] = [
            {"coin": "xyz:SPCX", "side": "A", "limitPx": "100", "sz": "0.13", "reduceOnly": True},
            {"coin": "xyz:SPCX", "side": "B", "limitPx": "100", "sz": "0.5", "isTrigger": True},
            {"coin": "BTC", "side": "B", "limitPx": "100", "sz": "0.5"},
        ]
        self.assertEqual(lifecycle_p4_zero_target_reduce(self.row, self.ctx, self.cache),
                         ("within_threshold", True))
        self.assertEqual(self.row["p4_zero_target_projected_value"], "10")
        self.assertEqual(len(self.row["levels"]), 1)
