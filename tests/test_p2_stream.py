import concurrent.futures
import copy
import sqlite3
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import p2_stream_worker as stream
import trail_worker as worker
from simple_hyper import p2_events as inbox
from simple_hyper.p2_coordination import periodic_gate, periodic_waiting
from grid_economic_ledger import connect_db


def fill(oid=9, tid=1, sz="0.1", px="100"):
    return {"coin": "BTC", "oid": oid, "tid": tid, "sz": sz, "px": px,
            "time": 1000 + tid, "side": "B", "fee": "0.01"}


def status(name="filled", original="0.3", remaining="0"):
    return {"status": "order", "order": {"status": name, "order": {
        "oid": 9, "origSz": original, "sz": remaining, "coin": "BTC"}}}


class InboxTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "events.sqlite3"

    def test_inbox_operations_close_connections(self):
        connections = []
        connect = inbox.connect

        def tracked_connect(path):
            db = connect(path)
            connections.append(db)
            return db

        with patch.object(inbox, "connect", side_effect=tracked_connect):
            inbox.mark_health(self.path, "mainnet", "a", connected=True)
            inbox.mark_full_scan(self.path, {("mainnet", "a")})
            self.assertTrue(inbox.scan_can_wait(self.path, {("mainnet", "a")}))
            inbox.ingest(self.path, "mainnet", "a", "fill", [fill()])
            job = inbox.claim(self.path)
            inbox.fills_for(self.path, job)
            inbox.settle(self.path, job, done=True)
            with self.assertRaises(ValueError):
                with inbox.session(self.path) as db:
                    db.execute("DELETE FROM events")
                    raise ValueError("rollback")

        self.assertGreater(len(connections), 5)
        for db in connections:
            with self.assertRaises(sqlite3.ProgrammingError):
                db.execute("SELECT 1")
        self.assertEqual(len(inbox.fills_for(self.path, job)), 1)

    def test_duplicate_and_revision_during_lease(self):
        self.assertEqual(inbox.ingest(self.path, "mainnet", "0xABC", "fill", [fill(), fill()]), 1)
        job = inbox.claim(self.path)
        self.assertIsNone(inbox.claim(self.path))
        inbox.ingest(self.path, "mainnet", "0xabc", "fill", [fill(tid=2)])
        inbox.settle(self.path, job, done=True)
        next_job = inbox.claim(self.path)
        self.assertEqual(next_job["revision"], 2)
        self.assertEqual(len(inbox.fills_for(self.path, next_job)), 2)
        inbox.settle(self.path, next_job, done=True)
        self.assertIsNone(inbox.claim(self.path))

    def test_many_events_three_consumers(self):
        inbox.ingest(self.path, "mainnet", "account", "fill", [fill(oid=i, tid=i) for i in range(1, 25)])
        def consume(_):
            ids = []
            while (job := inbox.claim(self.path)) is not None:
                ids.append(job["oid"])
                inbox.settle(self.path, job, done=True)
            return ids
        with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
            ids = sum(pool.map(consume, range(3)), [])
        self.assertEqual(sorted(ids), list(range(1, 25)))

    def test_weighted_fills_deduplicate(self):
        merged = inbox.aggregate_fills([fill(), fill(), fill(tid=2, sz="0.2", px="103")])
        self.assertEqual(Decimal(merged["sz"]), Decimal("0.3"))
        self.assertEqual(Decimal(merged["px"]), Decimal("102"))
        self.assertEqual(Decimal(merged["fee"]), Decimal("0.02"))
        self.assertIsNone(inbox.aggregate_fills([fill(sz="NaN")]))

    def test_order_update_and_restart(self):
        update = {"order": {"oid": 9}, "status": "canceled", "statusTimestamp": 42}
        inbox.ingest(self.path, "mainnet", "a", "order", [update])
        self.assertTrue(inbox.has_ready(self.path))
        job = inbox.claim(self.path)
        inbox.settle(self.path, job, done=False, delay=0)
        self.assertIsNotNone(inbox.claim(self.path))

    def test_complete_feed_evidence_is_persisted_and_partial_is_not(self):
        update = {"order": {"oid": 9, "coin": "BTC", "side": "B",
                            "origSz": "0.3", "sz": "0"}, "status": "filled",
                  "statusTimestamp": 1234}
        inbox.ingest(self.path, "mainnet", "a", "order", [update])
        inbox.ingest(self.path, "mainnet", "a", "fill", [fill()])
        with stream.closing(inbox.connect(self.path)) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM fill_evidence").fetchone()[0], 0)
        inbox.ingest(self.path, "mainnet", "a", "fill", [fill(tid=2, sz="0.2")])
        with stream.closing(inbox.connect(self.path)) as db:
            proof = db.execute("SELECT revision,confirmed_at FROM fill_evidence WHERE oid=9").fetchone()
            self.assertIsNotNone(proof)
            self.assertGreater(proof["confirmed_at"], 0)
        job = inbox.claim(self.path)
        self.assertTrue(stream.stream_has_complete_evidence(worker, self.path, job))
        inbox.ingest(self.path, "mainnet", "a", "fill", [fill(tid=3, sz="0.1")])
        with stream.closing(inbox.connect(self.path)) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM fill_evidence").fetchone()[0], 0)

    def test_clipped_short_close_survives_unknown_oid_and_duplicate_delivery(self):
        event = {"order": {"oid": 9, "coin": "BTC", "side": "B", "reduceOnly": True,
                           "origSz": "0.3", "sz": "0"}, "status": "filled", "statusTimestamp": 1002}
        trades = [dict(fill(), startPosition="-0.2", dir="Close Short"),
                  dict(fill(tid=2, px="102"), startPosition="-0.1", dir="Close Short")]
        inbox.ingest(self.path, "mainnet", "a", "order", [event])
        inbox.ingest(self.path, "mainnet", "a", "fill", trades[:1])
        with stream.closing(inbox.connect(self.path)) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM fill_evidence").fetchone()[0], 0)
        self.assertEqual(inbox.ingest(self.path, "mainnet", "a", "fill", trades), 1)
        with stream.closing(inbox.connect(self.path)) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM fill_evidence").fetchone()[0], 1)
        job = inbox.claim(self.path)
        job["prepared_status"] = {"status": "unknownOid"}
        source = {"oid": 9, "status": "active", "size": "0.3", "side": "buy",
                  "reduce_only": True, "economic_chain_id": "chain"}
        row = {"type": "grid", "status": "active", "coin": "BTC", "account": "a",
               "levels": [source]}
        ctx = {"account": "a", "coin": "BTC", "open_oids": set(), "fills_by_oid": {}}
        def process(r, context, cache, targets):
            self.assertTrue(worker.lifecycle_record_p2_fill(r, source, context, cache))
            r["levels"].remove(source)
        with patch.object(stream, "local_ledger_fills", return_value=trades[::-1]), \
             patch.object(stream, "shared_repair_fills") as repair, \
             patch.object(stream, "record_fills_in_ledger") as ledger, \
             patch.object(worker, "lifecycle_context", return_value=ctx), \
             patch.object(worker, "save_server_batch"), patch.object(worker, "audit_grid_action"), \
             patch.object(worker, "lifecycle_process_fills", side_effect=process) as dispatch:
            for _ in range(2):
                self.assertTrue(stream.process_job_locked([row], worker, self.path, job))
        repair.assert_not_called()
        ledger.assert_called_once()
        self.assertEqual(len(ledger.call_args.args[2]), 2)
        dispatch.assert_called_once()
        self.assertEqual(source["filled_size"], "0.2")
        self.assertEqual(source["fill"]["px"], "101")
        self.assertEqual(source["fill"]["fee"], "0.02")

    def test_clipped_close_requires_terminal_matching_position_evidence(self):
        response = status()
        event = response["order"]
        event["statusTimestamp"] = 1001
        event["order"].update(side="A", reduceOnly=True)
        trade = dict(fill(), side="A", startPosition="0.1", dir="Close Long")
        self.assertTrue(inbox.reduce_only_full_close(event, [trade, trade]))
        for change in ({"startPosition": "0.11"}, {"startPosition": "-0.1"}, {"startPosition": None},
                       {"startPosition": "NaN"}, {"time": 999}, {"fee": None}, {"tid": None},
                       {"oid": 8}, {"coin": "ETH"}, {"side": "B"}, {"dir": "Open Short"}):
            with self.subTest(change=change):
                self.assertIsNone(stream.confirmed_order_fill(worker, response, [dict(trade, **change)]))
        for change in ({"reduceOnly": False}, {"reduceOnly": "false"}, {"sz": "0.01"}):
            modified = dict(event, order=dict(event["order"], **change))
            self.assertFalse(inbox.reduce_only_full_close(modified, [trade]))
        for name in ("open", "canceled", "reduceOnlyCanceled"):
            self.assertFalse(inbox.reduce_only_full_close(dict(event, status=name), [trade]))
        self.assertFalse(inbox.reduce_only_full_close(event, [trade, dict(trade, px="101")]))
        earlier = dict(trade, startPosition="0.25", tid=2, time=1000)
        self.assertFalse(inbox.reduce_only_full_close(event, [trade, earlier]))
        self.assertTrue(inbox.reduce_only_full_close(event, [trade, dict(earlier, startPosition="0.2", time=1001)]))

    def test_health_requires_matching_account_and_recent_full_scan(self):
        accounts = {("mainnet", "0xabc")}
        inbox.mark_health(self.path, "mainnet", "0xABC", connected=True)
        self.assertFalse(inbox.scan_can_wait(self.path, accounts))
        inbox.mark_full_scan(self.path, accounts)
        self.assertTrue(inbox.scan_can_wait(self.path, accounts))
        self.assertFalse(inbox.scan_can_wait(self.path, {("mainnet", "other")}))
        inbox.mark_health(self.path, "mainnet", "0xabc", connected=False)
        self.assertFalse(inbox.scan_can_wait(self.path, accounts))
        inbox.mark_health(self.path, "mainnet", "0xabc", connected=True)
        self.assertFalse(inbox.scan_can_wait(self.path, accounts))

    def test_periodic_priority_gate(self):
        gate = self.path.with_suffix(".lock")
        self.assertFalse(periodic_waiting(gate))
        with periodic_gate(gate) as acquired:
            self.assertTrue(acquired)
            self.assertTrue(periodic_waiting(gate))
            with periodic_gate(gate) as second:
                self.assertFalse(second)
        self.assertFalse(periodic_waiting(gate))

    def test_consumer_leaves_jobs_available_during_periodic_run(self):
        stop = Mock()
        stop.is_set.side_effect = [False, True]
        with patch("simple_hyper.p2_coordination.periodic_waiting", return_value=True), \
             patch.object(inbox, "claim") as claim:
            stream.consumer(stop, self.path, {}, Mock())
        claim.assert_not_called()


class DurableSubmissionTests(unittest.TestCase):
    def setUp(self):
        self.source = {"oid": 9, "status": "filled", "replacement_pending": True}
        self.child = {"side": "sell", "size": "0.3", "price": "100",
                      "economic_chain_id": "chain", "source_oid": 9,
                      "plan": {"is_buy": False, "size": "0.3", "limit_px": "100",
                               "order_type": {"limit": {"tif": "Alo"}}, "reduce_only": True}}
        self.row = {"id": "grid", "levels": [self.source]}
        self.cache = {"grid_rows": [self.row], "p2_submission_source": self.source}
        self.saved = []
        self.patches = [
            patch.object(worker, "reserve_grid_exchange_actions"),
            patch.object(worker, "persist_lifecycle_intent", side_effect=lambda c: self.saved.append(copy.deepcopy(c["grid_rows"]))),
            patch.object(worker, "audit_grid_action"),
            patch.object(worker, "log_event"),
        ]
        for p in self.patches:
            p.start()
            self.addCleanup(p.stop)

    def test_timeout_keeps_intent_and_reconciles_without_resubmit(self):
        exchange = Mock()
        exchange.order.side_effect = TimeoutError()
        with self.assertRaises(worker.P2SubmissionUncertain):
            worker.submit_grid_child_order(exchange, "BTC", self.child, self.cache)
        self.assertIn("p2_replacement_intent", self.saved[0][0]["levels"][0])
        cloid = self.source["p2_replacement_intent"]["cloid"]
        self.assertEqual(str(exchange.order.call_args.kwargs["cloid"]), cloid)
        info = Mock()
        info.query_order_by_cloid.return_value = {"status": "order", "order": {
            "status": "open", "order": {"oid": 88}}}
        self.assertTrue(worker.lifecycle_reconcile_p2_intents(
            self.row, {"info": info, "account": "a", "coin": "BTC", "now": 5}, self.cache))
        self.assertEqual(self.row["levels"][0]["oid"], 88)
        self.assertEqual(self.row["levels"][0]["economic_chain_id"], "chain")
        exchange.order.assert_called_once()

    def test_unknown_status_never_resubmits(self):
        self.source["p2_replacement_intent"] = {"cloid": "0x" + "1" * 32, "child": self.child}
        info = Mock()
        info.query_order_by_cloid.return_value = {"status": "unknownOid"}
        self.assertFalse(worker.lifecycle_reconcile_p2_intents(
            self.row, {"info": info, "account": "a", "coin": "BTC", "now": 5}, self.cache))
        self.assertIn("p2_replacement_intent", self.source)

    def test_explicit_rejection_clears_intent(self):
        exchange = Mock()
        exchange.order.return_value = {"status": "ok", "response": {"data": {
            "statuses": [{"error": "Post only order would have immediately matched"}]}}}
        with self.assertRaises(worker.GridPostOnlyRejected):
            worker.submit_grid_child_order(exchange, "BTC", self.child, self.cache)
        self.assertNotIn("p2_replacement_intent", self.source)

    def test_success_keeps_intent_until_state_commit(self):
        exchange = Mock()
        exchange.order.return_value = {"status": "ok", "response": {"data": {"statuses": [{"resting": {"oid": 88}}]}}}
        result = worker.submit_grid_child_order(exchange, "BTC", self.child, self.cache)
        self.assertEqual(result[:2], (88, "active"))
        self.assertIn("p2_replacement_intent", self.source)


class LedgerAndDispatchTests(unittest.TestCase):
    def test_client_expiry_and_failure(self):
        runtime = {"_created_at": 10, "clients": {}, "books": {"old": 1}}
        with patch.object(stream.time, "monotonic", return_value=1809):
            stream.prepare_runtime_cache(worker, runtime, [])
        self.assertIn("clients", runtime)
        self.assertNotIn("books", runtime)
        with patch.object(stream.time, "monotonic", return_value=1810):
            stream.prepare_runtime_cache(worker, runtime, [])
        self.assertNotIn("clients", runtime)
        with patch.object(stream, "process_job_locked", side_effect=ConnectionError), patch.object(inbox, "settle") as settle:
            stream.process_one_locked([], worker, Path(__file__), {"oid": 1}, runtime=runtime)
        self.assertFalse(runtime)
        self.assertFalse(settle.call_args.kwargs["done"])

    def test_stage_timing_includes_repeated_calls(self):
        cache = {"p2_stage_ms": {}}
        with patch.object(worker.time, "monotonic", side_effect=[1, 2, 3, 5]):
            for _ in range(2):
                with worker.p2_stage(cache, "chain"):
                    pass
        self.assertEqual(cache["p2_stage_ms"]["chain"], 3000)

    def test_already_committed_fill_does_not_write_ledger_twice(self):
        source = {"oid": 9, "economic_chain_id": "chain"}
        ctx = {"order_status_by_oid": {9: status()}}
        cache = {"p2_event_raw_fills": [fill(sz="0.3")], "p2_committed_fill_oids": {9}}
        with patch.object(stream, "record_fills_in_ledger") as record, \
             patch.object(worker, "economic_chain_id", return_value="chain"):
            self.assertTrue(worker.lifecycle_record_p2_fill({}, source, ctx, cache))
        record.assert_not_called()

    def test_reuses_clients_but_discards_account_snapshots(self):
        runtime = {"_created_at": __import__("time").monotonic(), "clients": {
            ("mainnet", 20, ""): ("info", None, "a", "s", {})},
            "user_states": {"old": 1}, "open_orders": {"old": 2}, "fills": {"old": 3}}
        rows = []
        with patch.object(worker, "clear_info_cache") as clear:
            result = stream.prepare_runtime_cache(worker, runtime, rows)
        self.assertIs(result, runtime)
        self.assertIn("clients", result)
        for key in ("user_states", "open_orders", "fills"):
            self.assertNotIn(key, result)
        clear.assert_called_once_with("info")

    def test_complete_event_skips_rest_and_records_before_context(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "inbox.sqlite3"
            update = {"order": {"oid": 9, "coin": "BTC", "side": "B",
                                "origSz": "0.3", "sz": "0"}, "status": "filled",
                      "statusTimestamp": 1234}
            inbox.ingest(path, "mainnet", "a", "order", [update])
            inbox.ingest(path, "mainnet", "a", "fill", [fill(sz="0.3")])
            job = inbox.claim(path)
            rows = [{"type": "grid", "status": "active", "coin": "BTC", "account": "a",
                     "levels": [{"oid": 9, "status": "active", "side": "buy",
                                 "size": "0.3", "economic_chain_id": "chain"}]}]
            ctx = {"account": "a", "coin": "BTC", "open_oids": set(), "fills_by_oid": {}}
            order = []
            def context(*args):
                order.append("context")
                return ctx
            with patch.object(stream, "local_ledger_fills", return_value=[]), \
                 patch.object(stream, "prepare_order_status") as probe, \
                 patch.object(stream, "record_fills_in_ledger", side_effect=lambda *a: order.append("ledger")), \
                 patch.object(worker, "lifecycle_context", side_effect=context), \
                 patch.object(worker, "save_server_batch"), patch.object(worker, "audit_grid_action"), \
                 patch.object(worker, "lifecycle_process_fills", side_effect=lambda r, *a: r["levels"].clear()):
                self.assertTrue(stream.stream_has_complete_evidence(worker, path, job))
                self.assertTrue(stream.process_job_locked(rows, worker, path, job))
            self.assertEqual(order, ["ledger", "context"])
            probe.assert_not_called()

    def test_unknown_intent_does_not_build_context_or_resubmit(self):
        rows = [{"type": "grid", "status": "active", "coin": "BTC", "levels": [
            {"oid": 9, "status": "filled", "economic_chain_id": "chain",
             "p2_replacement_intent": {"cloid": "0x" + "1" * 32}}]}]
        job = {"network": "mainnet", "account": "a", "oid": 9}
        outcome = {}
        with patch.object(stream, "prepare_order_status", return_value={"status": "unknownOid"}) as probe, \
             patch.object(worker, "lifecycle_context") as context:
            self.assertFalse(stream.process_job_locked(rows, worker, Path("unused"), job, outcome))
        self.assertEqual(probe.call_args.args[0]["oid"], "0x" + "1" * 32)
        self.assertTrue(job["_unknown_intent_deferred"])
        self.assertFalse(outcome)
        context.assert_not_called()

    def test_terminal_event_rejects_wrong_side_size_and_newer_open_update(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "inbox.sqlite3"
            update = {"order": {"oid": 9, "coin": "BTC", "side": "B",
                                "origSz": "0.3", "sz": "0"}, "status": "filled",
                      "statusTimestamp": 1234}
            inbox.ingest(path, "mainnet", "a", "order", [update])
            job = inbox.claim(path)
            row, source = {"coin": "BTC"}, {"side": "buy", "size": "0.3"}
            self.assertIsNotNone(stream.terminal_event_status(worker, path, job, row, source))
            self.assertIsNone(stream.terminal_event_status(worker, path, job, row, dict(source, side="sell")))
            self.assertIsNone(stream.terminal_event_status(worker, path, job, row, dict(source, size="0.2")))
            inbox.ingest(path, "mainnet", "a", "order", [dict(update, status="open", statusTimestamp=1235)])
            self.assertIsNone(stream.terminal_event_status(worker, path, job, row, source))

    def test_unknown_oid_with_complete_terminal_event_uses_existing_fill_path(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "inbox.sqlite3"
            update = {"order": {"oid": 9, "coin": "BTC", "side": "B",
                                "origSz": "0.3", "sz": "0"}, "status": "filled",
                      "statusTimestamp": 1234}
            inbox.ingest(path, "mainnet", "a", "order", [update])
            inbox.ingest(path, "mainnet", "a", "fill", [fill(sz="0.3")])
            job = inbox.claim(path)
            job["prepared_status"] = {"status": "unknownOid"}
            rows = [{"type": "grid", "status": "active", "coin": "BTC", "account": "a",
                     "levels": [{"oid": 9, "status": "active", "side": "buy",
                                 "size": "0.3", "economic_chain_id": "chain"}]}]
            ctx = {"account": "a", "coin": "BTC", "open_oids": set(), "fills_by_oid": {}}
            outcome = {}
            with patch.object(stream, "local_ledger_fills", return_value=[]), \
                 patch.object(stream, "record_fills_in_ledger") as record, \
                 patch.object(worker, "lifecycle_context", return_value=ctx), \
                 patch.object(worker, "save_server_batch"), \
                 patch.object(worker, "audit_grid_action"), \
                 patch.object(worker, "lifecycle_process_fills", side_effect=lambda r, *a: r["levels"].clear()) as process:
                self.assertTrue(stream.process_job_locked(rows, worker, path, job, outcome))
            record.assert_called_once()
            self.assertTrue(outcome["refresh"])
            self.assertEqual(ctx["order_status_by_oid"][9]["order"]["status"], "filled")
            process.assert_called_once()

    def test_unknown_oid_without_complete_evidence_defers_without_context_or_refresh(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "inbox.sqlite3"
            update = {"order": {"oid": 9, "coin": "BTC", "side": "B",
                                "origSz": "0.3", "sz": "0"}, "status": "filled",
                      "statusTimestamp": 1234}
            inbox.ingest(path, "mainnet", "a", "order", [update])
            inbox.ingest(path, "mainnet", "a", "fill", [fill(sz="0.1")])
            job = inbox.claim(path)
            job["prepared_status"] = {"status": "unknownOid"}
            rows = [{"type": "grid", "status": "active", "coin": "BTC", "levels": [
                {"oid": 9, "status": "active", "side": "buy", "size": "0.3",
                 "economic_chain_id": "chain"}]}]
            outcome = {}
            with patch.object(stream, "local_ledger_fills", return_value=[]), \
                 patch.object(worker, "lifecycle_context") as context:
                self.assertFalse(stream.process_job_locked(rows, worker, path, job, outcome))
                context.assert_not_called()
                self.assertTrue(job["_unknown_oid_deferred"])
                self.assertFalse(outcome)
                stream.process_one_locked(rows, worker, path, job, outcome=outcome)
            with stream.closing(stream.sqlite3.connect(path)) as db:
                done, delay, error = db.execute(
                    "SELECT done,next_at-?,last_error FROM jobs WHERE oid=9",
                    (__import__("time").time(),)).fetchone()
            self.assertEqual(done, 0)
            self.assertGreater(delay, 3500)
            self.assertEqual(error, "unknown_oid_evidence_incomplete")

    def test_repair_window_widens_and_respects_order_creation(self):
        now = 100_000_000
        response = status()
        response["order"]["statusTimestamp"] = now - 120_000
        response["order"]["order"]["timestamp"] = now - 2_000_000
        first = stream.repair_window(response, {}, 0, now)
        later = stream.repair_window(response, {}, 3, now)
        self.assertLess(later[0], first[0])
        self.assertEqual(later[0], now - 2_060_000)
        self.assertEqual(first[1], later[1])

    def test_local_ledger_and_shared_repair_cache(self):
        from grid_economic_ledger import ingest_fills
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "ledger.sqlite3"
            db = connect_db(path)
            ingest_fills(db, [fill()])
            db.commit()
            db.close()
            config = SimpleNamespace(ECONOMIC_LEDGER_DB_PATH=path, fill_matches_coin=worker.fill_matches_coin)
            self.assertEqual(stream.local_ledger_fills(config, 9, "BTC")[0]["tid"], 1)
            self.assertEqual(stream.local_ledger_fills(config, 9, "ETH"), [])
        stream._repair_cache.clear()
        info = Mock()
        info.user_fills_by_time.return_value = [fill()]
        ctx = {"account": "a", "info": info}
        self.assertEqual(stream.shared_repair_fills(ctx, 100, 200, "mainnet"), [fill()])
        stream.shared_repair_fills(ctx, 100, 200, "mainnet")
        info.user_fills_by_time.assert_called_once()
        stream._repair_cache.clear()

    def test_rate_limit_backoff_and_status(self):
        class Limited(Exception):
            status_code = 429
            header = {"Retry-After": "45"}
        self.assertEqual(stream.retry_delay(Limited(), 2), 45)
        self.assertEqual(stream.retry_label(Limited()), "Limited:http_429")
        self.assertEqual(stream.retry_delay(Limited(), 20), 300)

    def test_realtime_submission_budget_is_twenty_seconds(self):
        self.assertEqual(stream.P2_REALTIME_SUBMISSION_BUDGET_SECONDS, 20)

    def test_real_p2_commits_ledger_before_replacement(self):
        with tempfile.TemporaryDirectory() as directory:
            ledger = Path(directory) / "ledger.sqlite3"
            connect_db(ledger).close()
            source = {"oid": 9, "status": "active", "side": "buy", "is_buy": True,
                      "size": "0.3", "grid_leg": 0, "economic_chain_id": "chain"}
            row = {"id": "g", "levels": [source]}
            ctx = {"coin": "BTC", "account": "a", "asset": {}, "exchange": Mock(),
                   "info": Mock(), "now": 123, "position_size": Decimal(0),
                   "position_value": Decimal(0), "current_mid": Decimal(100),
                   "best_bid": None, "best_ask": None, "open_orders": [], "open_oids": set(),
                   "fills_by_oid": {9: inbox.aggregate_fills([fill(), fill(tid=2, sz="0.2")])}}
            ctx["info"].query_order_by_oid.return_value = status()
            cache = {"grid_rows": [row], "p2_durable_submissions": True,
                     "p2_event_raw_fills": [fill(), fill(tid=2, sz="0.2")]}
            def submit(*args, **kwargs):
                db = connect_db(ledger)
                self.assertEqual(db.execute("SELECT count(*) FROM fills").fetchone()[0], 2)
                db.close()
                self.assertIs(cache["p2_submission_source"], source)
                return "submitted"
            with patch.object(worker, "ECONOMIC_LEDGER_DB_PATH", ledger), \
                 patch.object(worker, "lifecycle_chain_net_size_before_order", return_value=Decimal(0)), \
                 patch.object(worker, "lifecycle_replacement_from_fill", return_value={"side": "sell", "is_buy": False}), \
                 patch.object(worker, "lifecycle_ensure_context_book"), \
                 patch.object(worker, "set_grid_order_reduce_only"), \
                 patch.object(worker, "lifecycle_submit_order", side_effect=submit), \
                 patch.object(worker, "audit_grid_action"), \
                 patch.object(worker, "persist_lifecycle_intent"):
                count, changed = worker.lifecycle_process_fills(row, ctx, cache, {9})
            self.assertEqual(count, 1)
            self.assertTrue(changed)
            self.assertNotIn("p2_submission_source", cache)
            self.assertEqual(len(row["levels"]), 1)
            self.assertEqual(row["levels"][0]["side"], "sell")

    def test_ledger_idempotence_and_chain_conflict(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "ledger.sqlite3"
            db = connect_db(path)
            db.close()
            config = SimpleNamespace(ECONOMIC_LEDGER_DB_PATH=path)
            source = {"oid": 9, "economic_chain_id": "chain"}
            stream.record_fills_in_ledger(config, source, [fill(), fill(tid=2)])
            stream.record_fills_in_ledger(config, source, [fill(), fill(tid=2)])
            db = connect_db(path)
            self.assertEqual(db.execute("SELECT count(*) FROM fills").fetchone()[0], 2)
            self.assertEqual(db.execute("SELECT count(*) FROM fills WHERE economic_chain_id='chain'").fetchone()[0], 2)
            db.close()
            with self.assertRaises(ValueError):
                stream.record_fills_in_ledger(config, dict(source, economic_chain_id="other"), [fill()])

    def test_partial_fill_waits_for_complete_evidence(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "inbox.sqlite3"
            inbox.ingest(path, "mainnet", "a", "fill", [fill()])
            job = inbox.claim(path)
            job["prepared_status"] = status()
            info = Mock()
            info.user_fills_by_time.return_value = [fill()]
            ctx = {"account": "a", "coin": "BTC", "info": info, "open_oids": set(), "fills_by_oid": {}}
            rows = [{"type": "grid", "status": "active", "network": "mainnet", "levels": [
                {"oid": 9, "status": "active", "economic_chain_id": "chain"}]}]
            with patch.object(worker, "lifecycle_context", return_value=ctx), \
                 patch.object(worker, "lifecycle_order_status_by_oid", return_value=status()), \
                 patch.object(worker, "lifecycle_process_fills") as process:
                self.assertFalse(stream.process_job_locked(rows, worker, path, job))
                process.assert_not_called()

    def test_open_partial_does_not_replace(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "inbox.sqlite3"
            inbox.ingest(path, "mainnet", "a", "fill", [fill()])
            job = inbox.claim(path)
            job["prepared_status"] = status("open", "0.3", "0.2")
            ctx = {"account": "a", "coin": "BTC", "open_oids": {9}, "fills_by_oid": {}}
            rows = [{"type": "grid", "status": "active", "levels": [
                {"oid": 9, "status": "active", "economic_chain_id": "chain"}]}]
            with patch.object(worker, "lifecycle_context", return_value=ctx), \
                 patch.object(worker, "lifecycle_order_status_by_oid", return_value=status("open", "0.3", "0.2")), \
                 patch.object(worker, "lifecycle_process_fills") as process:
                self.assertTrue(stream.process_job_locked(rows, worker, path, job))
                process.assert_not_called()

    def test_terminal_fill_passes_raw_trades_to_existing_p2(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "inbox.sqlite3"
            inbox.ingest(path, "mainnet", "a", "fill", [fill(), fill(tid=2, sz="0.2", px="103")])
            job = inbox.claim(path)
            job["prepared_status"] = status()
            ctx = {"account": "a", "coin": "BTC", "open_oids": set(), "fills_by_oid": {}}
            rows = [{"type": "grid", "status": "active", "levels": [
                {"oid": 9, "status": "active", "economic_chain_id": "chain"}]}]
            with patch.object(worker, "lifecycle_context", return_value=ctx), \
                 patch.object(worker, "lifecycle_order_status_by_oid", return_value=status()), \
                 patch.object(worker, "save_server_batch"), \
                 patch.object(worker, "audit_grid_action"), \
                 patch.object(worker, "lifecycle_process_fills", side_effect=lambda r, c, cache, ids: r["levels"].clear()) as process:
                self.assertTrue(stream.process_job_locked(rows, worker, path, job))
                self.assertEqual(Decimal(ctx["fills_by_oid"][9]["sz"]), Decimal("0.3"))
                self.assertEqual(len(process.call_args.args[2]["p2_event_raw_fills"]), 2)


if __name__ == "__main__":
    unittest.main()
