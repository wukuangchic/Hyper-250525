import copy
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

import trail_worker as w
from simple_hyper.p0_pool import record_execution, pool_view, pending_claims, claim_execution


class PoolWorkerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "ledger.sqlite3"
        self.pool = self.path.parent / "p0-pool.sqlite3"
        self.patch = patch.object(w, "ECONOMIC_LEDGER_DB_PATH", self.path)
        self.patch.start()
        self.addCleanup(self.patch.stop)

    def test_position_sized_ioc_and_real_fill_ingestion(self):
        class Exchange:
            def _slippage_price(self, coin, buy, slip, mid):
                return mid
            def order(self, coin, buy, size, px, order_type, **kwargs):
                self.args = (coin, buy, size, px, order_type, kwargs)
                return {"status": "ok", "response": {"data": {"statuses": [
                    {"filled": {"oid": 123, "totalSz": "0.32", "avgPx": "40"}}
                ]}}}
        class Info:
            def user_fills_by_time(self, *args):
                return [{"tid": 7, "oid": 123, "coin": "xyz:SOXL", "side": "B",
                         "sz": "0.32", "px": "40", "fee": "0.01", "time": 100000}]
        row = {"sz_decimals": 2}
        exchange = Exchange()
        ctx = {"exchange": exchange, "info": Info(), "coin": "xyz:SOXL",
               "account": "abc", "asset": {"szDecimals": 2}, "now": 100,
               "position_size": Decimal("-0.64"), "current_mid": Decimal("40")}
        cache = {"grid_rows": [row]}
        with patch.object(w, "persist_lifecycle_intent"), patch.object(w, "audit_grid_action"), \
             patch.object(w, "reserve_grid_exchange_actions"):
            self.assertTrue(w.lifecycle_p0_pool_reduce(row, ctx, cache, Decimal("0.5"), Decimal("1")))
            self.assertEqual(exchange.args[1:5], (True, 0.5, 40.0, {"limit": {"tif": "Ioc"}}))
            self.assertTrue(exchange.args[-1]["reduce_only"])
            self.assertTrue(w.lifecycle_p0_pool_reconcile(row, ctx, cache))
        self.assertEqual(pool_view(self.pool)[0]["remaining"], "0.32")
        self.assertNotIn("p0_pool_intent", row)

    def test_claim_splits_and_replay(self):
        record_execution(self.pool, "t1", "BTC", "123", "buy", 100, "1.25", "40", "0.05")
        row = {"levels": [
            {"economic_chain_id": "a", "p3_queue_seq": 1, "side": "buy",
             "status": "chain_debt", "size": "0.5"},
            {"economic_chain_id": "b", "p3_queue_seq": 2, "side": "buy",
             "status": "chain_debt", "size": "0.6"},
        ]}
        ctx = {"coin": "BTC", "now": 200, "position_size": Decimal("0"),
               "position_value": Decimal("0"), "asset": {"szDecimals": 2}}
        def child(row, coin, asset, source, *args):
            return {"side": "sell", "size": source["size"], "economic_chain_id": source["economic_chain_id"]}
        def assign(child, *args, **kwargs):
            child["p3_queue_seq"] = 100
        saved = []
        with patch.object(w, "lifecycle_chain_net_size", return_value=Decimal("-1")), \
             patch.object(w, "lifecycle_replacement_from_fill", side_effect=child), \
             patch.object(w, "lifecycle_assign_p3_queue_seq_by_position", side_effect=assign), \
             patch.object(w, "persist_lifecycle_intent", side_effect=lambda _: saved.append(copy.deepcopy(row))):
            w.lifecycle_p0_pool_claim(row, ctx, {"grid_rows": [row]})
            w.lifecycle_p0_pool_claim(row, ctx, {"grid_rows": [row]})
        self.assertEqual(pool_view(self.pool)[0]["remaining"], "0.15")
        self.assertEqual(pending_claims(self.pool), [])
        self.assertEqual(len(row["p0_applied_claims"]), 2)
        self.assertEqual(len(row["levels"]), 2)
        self.assertTrue(all(e["side"] == "sell" for e in row["levels"]))

    def test_claim_accounting_uses_absolute_size_and_fee(self):
        from grid_economic_ledger import connect_db
        db = connect_db(self.path)
        db.close()
        record_execution(self.pool, "t1", "BTC", "123", "buy", 100, "1.25", "40", "0.05")
        claim_execution(self.pool, "c1", "t1", "a", "0.5", source_seq=1)
        claim_execution(self.pool, "c2", "t1", "b", "0.6", source_seq=2)
        cache = {"grid_rows": []}
        a = w.lifecycle_chain_accounting_for_order({"economic_chain_id": "a", "source_oid": 123}, cache)
        b = w.lifecycle_chain_accounting_for_order({"economic_chain_id": "b", "source_oid": 123}, cache)
        self.assertEqual((a["net_size"], a["cash_flow"], a["fees"]),
                         (Decimal("0.5"), Decimal("-20"), Decimal("0.02")))
        self.assertEqual((b["net_size"], b["cash_flow"], b["fees"]),
                         (Decimal("0.6"), Decimal("-24"), Decimal("0.024")))
