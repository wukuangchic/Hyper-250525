import copy
import json
import unittest
from decimal import Decimal
from unittest.mock import Mock, patch

import trail_worker as worker


class P3DelistedTests(unittest.TestCase):
    def row(self, coin, dex, seqs):
        return {"id": "grid-" + coin, "type": "grid", "status": "active", "network": "mainnet",
                "account": "0xabc", "coin": coin, "raw_coin": coin, "dex": dex,
                "grid_lifecycle_version": 2, "gap_rate": "0.01",
                "levels": [{"status": "chain_debt", "p3_queue_seq": seq, "size": "0.017",
                            "price": "677.35", "grid_leg": 1, "side": "buy", "is_buy": True,
                            "economic_chain_id": f"{coin}-chain-{seq}"} for seq in seqs]}

    def metadata(self, *rows):
        return {"perp_assets": {
            (r["network"], r["dex"], worker.batch_row_raw_coin(r)): (r["coin"], {"name": r["coin"], "isDelisted": r["dex"] == "mkts"})
            for r in rows
        }}

    def test_delisted_pool_keeps_original_records_and_does_not_hide_other_dex(self):
        delisted = self.row("mkts:USTECH", "mkts", [100, 101])
        tradable = self.row("xyz:USTECH", "xyz", [1, 2])
        rows = [delisted, tradable];before = copy.deepcopy(rows)
        pool = worker.lifecycle_p3_pending_pool(rows, [0, 1], now=100, cache=self.metadata(*rows))
        self.assertEqual([(i, e["p3_queue_seq"]) for i, e in pool], [(1, 2), (1, 1)])
        self.assertEqual(rows, before)
        self.assertEqual(delisted["status"], "active")

    def test_fresh_metadata_can_make_preserved_debt_eligible_again(self):
        row = self.row("mkts:USTECH", "mkts", [42]);saved = copy.deepcopy(row)
        cache = self.metadata(row)
        self.assertEqual(worker.lifecycle_p3_pending_pool([row], [0], now=100, cache=cache), [])
        fresh = {"perp_assets": {("mainnet", "mkts", "mkts:USTECH"): ("mkts:USTECH", {"name": "mkts:USTECH", "isDelisted": False})}}
        restored = json.loads(json.dumps(row))
        self.assertEqual(worker.lifecycle_p3_pending_pool([restored], [0], now=101, cache=fresh), [(0, restored["levels"][0])])
        self.assertEqual(restored, saved)

    def test_delisted_cache_is_scoped_by_network(self):
        row = self.row("mkts:USTECH", "mkts", [42]);row["network"] = "testnet"
        mainnet = self.row("mkts:USTECH", "mkts", [43])
        self.assertFalse(worker.lifecycle_p3_market_delisted(row, self.metadata(mainnet)))
        self.assertFalse(worker.lifecycle_p3_market_delisted(row, {}))

    def test_real_run_resolves_metadata_fresh_each_run(self):
        row = self.row("mkts:USTECH", "mkts", [42]);asset = {"name": "mkts:USTECH", "isDelisted": True}
        with patch("trail_worker.resolve_perp_asset", side_effect=[("mkts:USTECH", asset), ("mkts:USTECH", {"name": "mkts:USTECH"})]) as resolve:
            first = {};second = {}
            worker.lifecycle_resolve_perp_asset(row, first, object(), "mainnet", "mkts")
            worker.lifecycle_resolve_perp_asset(row, first, object(), "mainnet", "mkts")
            self.assertTrue(worker.lifecycle_p3_market_delisted(row, first))
            worker.lifecycle_resolve_perp_asset(row, second, object(), "mainnet", "mkts")
            self.assertFalse(worker.lifecycle_p3_market_delisted(row, second))
        self.assertEqual(resolve.call_count, 2)

    @patch("trail_worker.lifecycle_p3_restore_allowed", new=lambda _cache: True)
    def test_run_skips_delisted_before_limit_and_ignores_legacy_cooldown(self):
        blocked = self.row("mkts:USTECH", "mkts", range(100, 111))
        normal = self.row("BTC", "", range(1, 13))
        normal["levels"].append({"status": "chain_debt", "p3_queue_seq": 500,
                                  "p9_restore_not_before": 3700, "economic_chain_id": "cool-chain", "size": "0.1"})
        rows = [blocked, normal];cache = self.metadata(*rows);targets = []
        identities = [(e["size"],e["economic_chain_id"],e["p3_queue_seq"]) for e in blocked["levels"]]
        def maintain(row, shared):
            if shared.get("grid_action_phase") == "p0":shared.setdefault("perp_assets", {}).update(cache["perp_assets"])
            if shared.get("grid_action_phase") == "p3":targets.append((row["coin"],shared["lifecycle_p3_target"]["p3_queue_seq"]))
            return row, False
        with (
            patch("trail_worker.time.time", return_value=100),
            patch("trail_worker.load_server_batch", return_value=rows),
            patch("trail_worker.maintain_grid", side_effect=maintain),
            patch("trail_worker.prune_done_rows", return_value=(rows, False)),
            patch("trail_worker.prune_grid_level_history", return_value=False),
            patch("trail_worker.save_server_batch"),
            patch("trail_worker.audit_grid_action") as audit,
        ):
            worker.run_once()
        self.assertEqual(targets, [("BTC", 500), *[("BTC", seq) for seq in range(12, 3, -1)]])
        self.assertEqual([(e["size"],e["economic_chain_id"],e["p3_queue_seq"]) for e in blocked["levels"]], identities)
        skips = [c for c in audit.call_args_list if c.args[0] == "grid_p3_delisted_skipped"]
        self.assertEqual(len(skips), 1)
        self.assertEqual(skips[0].kwargs["pending_count"], 11)

    def test_direct_submit_cannot_send_orders_or_mutate_delisted_obligation(self):
        row = self.row("mkts:USTECH", "mkts", [42]);entry = row["levels"][0];saved = copy.deepcopy(row)
        exchange = Mock()
        with patch("trail_worker.submit_grid_child_order") as submit, patch("trail_worker.reserve_grid_exchange_actions") as reserve:
            result = worker.lifecycle_submit_order(exchange, "mkts:USTECH", entry, 100, row,
                {"isDelisted": True}, Decimal("0"), Decimal("700"), None, None,
                set(), [], {"grid_action_phase": "p3"}, search_outward=True)
        self.assertEqual(result, "chain_debt")
        self.assertEqual(row, saved)
        submit.assert_not_called();reserve.assert_not_called()
        self.assertEqual(exchange.mock_calls, [])

    def test_direct_maintain_cannot_spend_restore_budget_for_delisted_asset(self):
        row = self.row("mkts:USTECH", "mkts", [42]);entry = row["levels"][0]
        ctx = {"network": "mainnet", "account": "0xabc", "coin": "mkts:USTECH",
               "asset": {"szDecimals": 3, "isDelisted": True}, "exchange": object(), "info": object(),
               "now": 100, "now_ms": 100000, "position_size": Decimal("0"),
               "position_value": Decimal("0"), "current_mid": Decimal("700"),
               "best_bid": Decimal("699"), "best_ask": Decimal("701"),
               "withdrawable": Decimal("6"), "liquidation_px": None,
               "open_orders": [], "open_oids": set(), "fills_by_oid": {}}
        cache = {"grid_rows": [row], "grid_action_phase": "p3", "action_limit_raw_deficit": -1,
                 "lifecycle_p3_target": entry}
        with patch("trail_worker.lifecycle_context", return_value=ctx), patch("trail_worker.lifecycle_submit_order") as submit:
            worker.maintain_grid(row, cache)
        submit.assert_not_called()
        self.assertEqual(cache.get("lifecycle_p3_restore_attempts", 0), 0)
        self.assertEqual(entry["size"], "0.017")
        self.assertEqual(entry["economic_chain_id"], "mkts:USTECH-chain-42")
        self.assertEqual(entry["p3_queue_seq"], 42)


if __name__ == "__main__":
    unittest.main()
