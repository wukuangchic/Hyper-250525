from decimal import Decimal
import unittest
from unittest.mock import patch

import trail_worker


class FakeInfo:
    def all_mids(self, dex: str = "") -> dict[str, str]:
        return {"xyz:NEW": "10"}


class P9OrphanOrderAdoptionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.info = FakeInfo()
        self.asset = {"szDecimals": 2, "isDelisted": False}

    def contexts(self, dex: str) -> dict[str, tuple[FakeInfo, str, list[str]]]:
        return {"mainnet": (self.info, "0xabc", [dex])}

    @staticmethod
    def open_order(oid: int, coin: str, side: str = "B") -> dict[str, object]:
        return {
            "oid": oid,
            "coin": coin,
            "side": side,
            "limitPx": "10",
            "sz": "1.25",
            "reduceOnly": False,
            "isTrigger": False,
            "isPositionTpsl": False,
            "timestamp": 1_800_000_000_000,
        }

    def existing_grid(self, coin: str, dex: str) -> dict[str, object]:
        return {
            "id": "grid-existing",
            "type": "grid",
            "status": "active",
            "network": "mainnet",
            "account": "0xabc",
            "coin": coin,
            "raw_coin": coin,
            "dex": dex,
            "gap_rate": "0.01",
            "sz_decimals": 2,
            "min_order_value": "10",
            "base_buy_size": "1",
            "base_sell_size": "1",
            "levels": [],
        }

    def test_adopts_each_orphan_oid_as_a_distinct_chain_and_is_idempotent(self) -> None:
        row = self.existing_grid("xyz:NEW", "xyz")
        orders = [self.open_order(101, "xyz:NEW"), self.open_order(102, "xyz:NEW")]
        with (
            patch("trail_worker.collect_frontend_open_orders", return_value=orders),
            patch("trail_worker.resolve_perp_asset", return_value=("xyz:NEW", self.asset)),
            patch("trail_worker.audit_grid_action"),
        ):
            created, adopted = trail_worker.discover_untracked_open_order_grids(
                [row], self.contexts("xyz")
            )
            self.assertEqual(created, [])
            self.assertEqual(adopted, 2)
            entries = row["levels"]
            self.assertEqual([entry["oid"] for entry in entries], [101, 102])
            self.assertTrue(all(entry["status"] == "active" for entry in entries))
            self.assertTrue(all(entry["grid_leg"] == 0 for entry in entries))
            self.assertTrue(all(entry["economic_chain_id"] for entry in entries))
            self.assertNotEqual(entries[0]["economic_chain_id"], entries[1]["economic_chain_id"])

            created_again, adopted_again = trail_worker.discover_untracked_open_order_grids(
                [row], self.contexts("xyz")
            )

        self.assertEqual(created_again, [])
        self.assertEqual(adopted_again, 0)
        self.assertEqual(len(row["levels"]), 2)

    def test_bootstraps_new_coin_at_zero_target_with_existing_gap_formula(self) -> None:
        order = self.open_order(201, "xyz:NEW", "A")
        with (
            patch("trail_worker.collect_frontend_open_orders", return_value=[order]),
            patch("trail_worker.resolve_perp_asset", return_value=("xyz:NEW", self.asset)),
            patch(
                "trail_worker.fixed_grid_gap_fields",
                return_value={"gap_rate": "0.01", "grid_gap_formula_version": 3},
            ),
            patch("trail_worker.grid_size_for_min_notional", return_value=Decimal("1.1")),
            patch("trail_worker.audit_grid_action"),
        ):
            created, adopted = trail_worker.discover_untracked_open_order_grids(
                [], self.contexts("xyz")
            )

            self.assertEqual(adopted, 1)
            self.assertEqual(len(created), 1)
            row = created[0]
            self.assertEqual(row["target_position_value"], "0")
            self.assertEqual(row["grid_creation_source"], "p9_open_order_discovery")
            self.assertEqual(row["levels"][0]["oid"], 201)
            self.assertEqual(row["levels"][0]["side"], "sell")
            self.assertEqual(row["levels"][0]["price"], "10")
            self.assertEqual(row["levels"][0]["size"], "1.25")
            self.assertTrue(row["levels"][0]["economic_chain_id"])

    def test_worker_runs_p9_after_the_p8_phase(self) -> None:
        row = self.existing_grid("xyz:NEW", "xyz")
        phases = []

        def maintain(_row: dict, cache: dict) -> tuple[dict, bool]:
            phases.append(cache["grid_action_phase"])
            if phases[-1] == "p8":
                cache["mids"] = {("mainnet", "xyz"): {"xyz:NEW": "10"}}
                cache["lifecycle_economic_chain_accounting"] = {"stale": {}}
            return _row, False

        def adopt(_rows: list[dict], _contexts: dict) -> tuple[list[dict], int]:
            phases.append("adopt")
            return [], 0

        def exit_closed(_rows: list[dict], _indexes: list[int], cache: dict) -> int:
            phases.append(cache["grid_action_phase"])
            self.assertEqual(cache["mids"][("mainnet", "xyz")]["xyz:NEW"], "10")
            self.assertNotIn("lifecycle_economic_chain_accounting", cache)
            return 0

        with (
            patch("trail_worker.load_server_batch", return_value=[row]),
            patch("trail_worker.discover_position_grids", return_value=[]),
            patch("trail_worker.maintain_grid", side_effect=maintain),
            patch("trail_worker.lifecycle_p9_exit_closed_p3_orders", side_effect=exit_closed),
            patch("trail_worker.discover_untracked_open_order_grids", side_effect=adopt),
            patch("trail_worker.lifecycle_p3_market_delisted", return_value=False),
            patch("trail_worker.lifecycle_p3_pending_pool", return_value=[]),
            patch("trail_worker.emit_worker_api_stats"),
            patch("trail_worker.clear_info_cache"),
        ):
            trail_worker.run_once(discover_positions=True)

        self.assertEqual(phases[-4:], ["p8", "p9", "adopt", "p11"])

    def test_p9_retires_only_crossed_flat_nonnegative_queue_entries(self) -> None:
        row = self.existing_grid("xyz:NEW", "xyz")
        entries = []
        accounting = {}

        def add(side, price, *, net="0", pnl="1", **fields):
            seq = len(entries)
            entry = {
                "status": "chain_debt", "grid_leg": 0, "side": side, "price": price,
                "economic_chain_id": f"chain-{seq}", "p3_queue_seq": seq, **fields,
            }
            entries.append(entry)
            if pnl is not None:
                accounting[entry["economic_chain_id"]] = {
                    "net_size": net, "cash_flow": pnl, "fees": "0.25",
                    "debt_transfer_net": "0.25",
                }
            return entry

        buy = add("buy", "11", pnl="0")
        sell = add("sell", "9", status="margin")
        add("buy", "10")
        add("sell", "10")
        add("buy", "9")
        add("sell", "11")
        add("sell", "9", grid_leg=1)
        add("sell", "9", net="0.0001")
        add("sell", "9", pnl="-1")
        add("sell", "9", pnl=None)
        add("sell", "9", source_oid=123)
        add("sell", "9", status="active", oid=456)
        add("sell", "9", oid=789)
        add("sell", "NaN")
        other_market = {**row, "network": "testnet", "levels": [dict(buy)]}
        row["levels"] = entries
        kept = [dict(entry) for entry in entries[2:]]
        cache = {
            "run_started_at": 100,
            "mids": {("mainnet", "xyz"): {"xyz:NEW": "10"}},
            "lifecycle_economic_chain_accounting": accounting,
        }
        with patch("trail_worker.audit_grid_action") as audit:
            self.assertEqual(
                trail_worker.lifecycle_p9_exit_closed_p3_orders([row, other_market], [0, 1], cache),
                2,
            )
            self.assertEqual(
                trail_worker.lifecycle_p9_exit_closed_p3_orders([row, other_market], [0, 1], cache),
                0,
            )

        self.assertEqual(entries[2:], kept)
        self.assertEqual(other_market["levels"][0]["status"], "chain_debt")
        self.assertEqual([buy["status"], sell["status"]], ["discarded", "discarded"])
        self.assertEqual([buy["p3_queue_seq"], sell["p3_queue_seq"]], [0, 1])
        self.assertEqual(
            [call.kwargs["chain_profit"] for call in audit.call_args_list], ["0", "1"]
        )
        queued = trail_worker.lifecycle_p3_pending_pool([row], [0])
        self.assertTrue(all(entry is not buy and entry is not sell for _, entry in queued))


if __name__ == "__main__":
    unittest.main()
