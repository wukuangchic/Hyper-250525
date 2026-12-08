import unittest
from argparse import Namespace
from decimal import Decimal
from unittest.mock import patch

from hl_order import place_order
from trail_worker import (
    GRID_CHAIN_DEBT_STATUS,
    discover_position_grids,
    lifecycle_p3_pending_pool,
    lifecycle_p3_reduce_only_capacity_fallback,
    lifecycle_use_fixed_fee_gap,
    next_outward_grid_price,
    lifecycle_p4_zero_target_reduce,
    run_once,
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

    def test_existing_gap_is_resolved_once_even_if_old_formula_is_labeled(self):
        self.row["gap"] = "1% (minTick + maker + taker)"
        self.row["grid_gap_formula_version"] = 1
        resting = {"price": "100", "status": "active", "is_buy": False, "plan": {"grid_gap": "0.01"}}
        self.row["levels"] = [resting]
        self.ctx.update(info=object(), account="account", dex="xyz")

        def resolve(args, *unused):
            args.resolved_grid_gap_spec = ["0.02% (2 x effective maker 0.01%)"]
            return Decimal("0.0002")

        with patch("trail_worker.resolve_grid_spacing", side_effect=resolve) as calculate:
            with patch("trail_worker.audit_grid_action"):
                self.assertTrue(lifecycle_use_fixed_fee_gap(self.row, self.ctx))
                self.assertFalse(lifecycle_use_fixed_fee_gap(self.row, self.ctx))
        calculate.assert_called_once()
        self.assertEqual(self.row["gap_rate"], "0.0002")
        self.assertEqual(self.row["grid_gap_formula_version"], 4)
        self.assertEqual(self.row["grid_gap_anchor_mid"], "100")
        self.assertEqual(resting["price"], "100")
        self.assertEqual(resting["plan"]["grid_gap"], "0.01")
        self.assertEqual(next_outward_grid_price(self.row, self.ctx["asset"], resting), Decimal("100.02"))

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
            with (
                patch("trail_worker.audit_grid_action"),
                patch("trail_worker.grid_panic_ratio", side_effect=AssertionError("near debt should promote first")),
            ):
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

    def test_out_of_window_reduction_debt_is_not_promoted_and_new_order_is_born(self):
        distant_debt = {
            "status": GRID_CHAIN_DEBT_STATUS, "side": "sell", "is_buy": False,
            "price": "80", "size": "0.12", "p3_queue_seq": 2,
            "economic_chain_id": "distant-chain",
        }
        self.row["levels"] = [distant_debt]

        with (
            patch("trail_worker.audit_grid_action"),
            patch("trail_worker.grid_panic_ratio", return_value=Decimal("9.99")),
        ):
            self.assertEqual(lifecycle_p4_zero_target_reduce(self.row, self.ctx, self.cache),
                             ("enqueued", True))

        self.assertEqual(distant_debt["p3_queue_seq"], 2)
        self.assertNotIn("zero_target_reduce_only", distant_debt)
        self.assertEqual(len(self.row["levels"]), 2)
        newborn = self.row["levels"][1]
        self.assertEqual((newborn["side"], newborn["price"], newborn["size"]),
                         ("sell", "110", "0.12"))

    def test_panic_ratio_gate_promotes_nearest_far_p3_debt_instead_of_birth(self):
        nearest = {
            "status": GRID_CHAIN_DEBT_STATUS, "side": "sell", "is_buy": False,
            "price": "85", "size": "0.12", "p3_queue_seq": 4,
            "economic_chain_id": "nearest-chain",
        }
        farther = {
            "status": GRID_CHAIN_DEBT_STATUS, "side": "sell", "is_buy": False,
            "price": "116", "size": "0.09", "p3_queue_seq": 8,
            "economic_chain_id": "farther-chain",
        }
        protected_nearby = {
            "status": GRID_CHAIN_DEBT_STATUS, "side": "sell", "is_buy": False,
            "price": "105", "size": "0.01", "p3_queue_seq": 20,
            "economic_chain_id": "protected-chain", "p10_never_cancel": True,
        }
        wrong_side = {
            "status": GRID_CHAIN_DEBT_STATUS, "side": "buy", "is_buy": True,
            "price": "100.5", "size": "0.01", "p3_queue_seq": 21,
            "economic_chain_id": "wrong-side-chain",
        }
        self.row["levels"] = [nearest, farther, protected_nearby, wrong_side]
        self.cache["grid_rows"].append({"levels": [{"status": GRID_CHAIN_DEBT_STATUS, "p3_queue_seq": 30}]})

        with (
            patch("trail_worker.grid_panic_ratio", return_value=Decimal("100")),
            patch("trail_worker.audit_grid_action") as audit,
        ):
            self.assertEqual(
                lifecycle_p4_zero_target_reduce(self.row, self.ctx, self.cache),
                ("prioritized", True),
            )

        self.assertEqual(nearest["p3_queue_seq"], 31)
        self.assertTrue(nearest["reduce_only"])
        self.assertTrue(nearest["zero_target_reduce_only"])
        self.assertIn("距中间价最近", nearest["p3_queue_reason"])
        self.assertEqual(farther["p3_queue_seq"], 8)
        self.assertEqual(protected_nearby["p3_queue_seq"], 20)
        self.assertEqual(wrong_side["p3_queue_seq"], 21)
        self.assertEqual(len(self.row["levels"]), 4)
        promotion = next(call for call in audit.call_args_list if call.args[0] == "grid_p4_p3_reduction_prioritized")
        self.assertEqual(promotion.kwargs["selection_scope"], "nearest_p3_fallback")
        self.assertEqual(promotion.kwargs["distance_to_mid"], "15")
        self.assertEqual(promotion.kwargs["panic_ratio"], "100")

    def test_missing_panic_ratio_blocks_birth_when_no_reduction_debt_exists(self):
        with (
            patch("trail_worker.grid_panic_ratio", return_value=None),
            patch("trail_worker.audit_grid_action") as audit,
        ):
            self.assertEqual(
                lifecycle_p4_zero_target_reduce(self.row, self.ctx, self.cache),
                ("birth_blocked_panic_ratio", True),
            )

        self.assertEqual(self.row["levels"], [])
        self.assertEqual(self.row["p4_zero_target_status"], "birth_blocked_panic_ratio")
        self.assertTrue(any(call.args[0] == "grid_p4_birth_suppressed_panic_ratio" for call in audit.call_args_list))

    def test_new_passive_order_respects_available_inventory_and_threshold(self):
        with (
            patch("trail_worker.audit_grid_action"),
            patch("trail_worker.grid_panic_ratio", return_value=Decimal("1")),
        ):
            self.assertEqual(lifecycle_p4_zero_target_reduce(self.row, self.ctx, self.cache),
                             ("enqueued", True))
        order, = self.row["levels"]
        self.assertEqual((order["side"], order["price"], order["size"]), ("sell", "110", "0.12"))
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



class AutomaticGridTests(unittest.TestCase):
    def test_worker_discovers_native_and_hip3_positions_once(self):
        class Info:
            def perp_dexs(self):
                return [None, {"name": "xyz"}, {"name": "other"}]

            def user_state(self, account, dex):
                if dex == "other":
                    raise TimeoutError
                sizes = {"": {"BTC": "1", "FLAT": "0"}, "xyz": {"SPCX": "-1", "OLD": "1"}}
                return {"assetPositions": [
                    {"position": {"coin": coin, "szi": size}}
                    for coin, size in sizes[dex].items()
                ]}

            def meta(self, dex):
                names = ["BTC"] if not dex else ["xyz:SPCX", "xyz:OLD"]
                return {"universe": [
                    {"name": name, "szDecimals": 2, "isDelisted": name.endswith("OLD")}
                    for name in names
                ]}

            def all_mids(self, dex):
                return {"BTC": "100"} if not dex else {"xyz:SPCX": "100"}

        def resolve(args, *unused):
            args.resolved_grid_gap_spec = ["1% (2 x effective maker 0.5%)"]
            return Decimal("0.01")

        with (
            patch("trail_worker.build_clients", return_value=(Info(), None, "account", "", {})) as clients,
            patch("trail_worker.resolve_grid_spacing", side_effect=resolve) as spacing,
            patch("trail_worker.audit_grid_action"),
        ):
            rows = discover_position_grids([])
            self.assertEqual([row["coin"] for row in rows], ["BTC", "xyz:SPCX"])
            self.assertEqual(discover_position_grids(rows), [])
            self.assertEqual(spacing.call_count, 2)
            self.assertTrue(all(c.kwargs["need_exchange"] is False for c in clients.call_args_list))
            for row, inventory in zip(rows, (Decimal("1"), Decimal("-1"))):
                self.assertEqual(row["target_position_value"], "0")
                self.assertEqual(row["grid_gap_formula_version"], 4)
                self.assertEqual(row["levels"], [])
                ctx = {
                    "coin": row["coin"], "asset": {"szDecimals": 2},
                    "position_size": inventory, "position_value": Decimal("100"),
                    "current_mid": Decimal("100"), "now": 123, "open_orders": [],
                }
                with patch("trail_worker.grid_panic_ratio", return_value=Decimal("1")):
                    self.assertEqual(lifecycle_p4_zero_target_reduce(row, ctx, {}), ("enqueued", True))
                order, = row["levels"]
                self.assertEqual(order["price"], "110" if inventory > 0 else "90")
                self.assertTrue(order["reduce_only"])

    def test_new_grid_is_persisted_before_first_p4_scan(self):
        new = {
            "id": "auto-1", "coin": "BTC", "type": "grid", "status": "active",
            "target_position_value": "0", "levels": [],
        }
        seen = []

        def maintain(row, cache):
            seen.append(cache["grid_action_phase"])
            self.assertIs(row, new)
            return row, False

        with (
            patch("trail_worker.load_server_batch", return_value=[]),
            patch("trail_worker.discover_position_grids", return_value=[new]),
            patch("trail_worker.discover_untracked_open_order_grids", return_value=([], 0)),
            patch("trail_worker.save_server_batch") as save,
            patch("trail_worker.audit_grid_action") as audit,
            patch("trail_worker.maintain_grid", side_effect=maintain),
        ):
            # Creation audit uses the persisted network and gap.
            new.update(network="mainnet", gap_rate="0.01")
            run_once(discover_positions=True)
            save.assert_called_once_with([new])
            audit.assert_called_once()
            self.assertIn("p4", seen)
            self.assertNotIn("p3", seen)

    def test_manual_grid_write_is_rejected_before_connecting(self):
        with patch("hl_order.build_clients") as connect:
            with self.assertRaisesRegex(ValueError, "created from open positions"):
                place_order(Namespace(grid=True, query=False, console_view_json=False))
        connect.assert_not_called()
