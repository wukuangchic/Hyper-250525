from __future__ import annotations

import multiprocessing
import tempfile
import time
import unittest
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import patch

import trail_worker
import p3_queue_add
from hl_order import server_batch_lock
from simple_hyper.manual_p3_inbox import (
    append_request,
    load_requests,
    pending_requests,
    settle_requests,
)


def hold_server_batch_lock(path_text: str, ready) -> None:
    with server_batch_lock(Path(path_text)):
        ready.set()
        time.sleep(0.5)


class FakeInfo:
    def all_mids(self, dex: str) -> dict[str, str]:
        return {"xyz:ANT": "100"}

    def open_orders(self, account: str, dex: str = "") -> list[dict]:
        return []


def fake_order_plan(coin, is_buy, size, price, asset, reduce_only, source):
    return {
        "is_buy": is_buy,
        "size": size,
        "limit_px": price,
        "reduce_only": reduce_only,
        "order_type": {"limit": {"tif": "Alo"}},
    }


def assign_test_chain_id(row, entry):
    entry["economic_chain_id"] = f"test-chain-{entry['p3_queue_seq']}"
    return entry["economic_chain_id"]


class ManualP3InboxTests(unittest.TestCase):
    def test_terminal_command_appends_inbox_while_worker_holds_main_lock(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            row = {
                "id": "grid-ant",
                "type": "grid",
                "status": "active",
                "network": "mainnet",
                "account": "0xabc",
                "coin": "xyz:ANT",
                "raw_coin": "xyz:ANT",
                "dex": "xyz",
                "sz_decimals": 2,
                "gap_rate": "0.01",
                "levels": [],
            }
            ready = multiprocessing.Event()
            process = multiprocessing.Process(
                target=hold_server_batch_lock,
                args=(str(root / "server_batch.lock"), ready),
            )
            process.start()
            try:
                self.assertTrue(ready.wait(2))
                with ExitStack() as stack:
                    stack.enter_context(patch.object(p3_queue_add, "read_account_address", return_value="0xabc"))
                    stack.enter_context(patch.object(p3_queue_add, "make_read_only_info", return_value=FakeInfo()))
                    stack.enter_context(patch.object(p3_queue_add, "resolve_perp_asset", return_value=("xyz:ANT", {"szDecimals": 2})))
                    stack.enter_context(patch.object(p3_queue_add, "load_server_batch", return_value=[row]))
                    stack.enter_context(patch.object(p3_queue_add, "confirm_twice", return_value=True))
                    stack.enter_context(patch.object(p3_queue_add, "SERVER_BATCH_PATH", root / "server_batch.json"))
                    stack.enter_context(patch.object(p3_queue_add, "MANUAL_P3_INBOX_PATH", root / "manual_p3_inbox.json"))
                    stack.enter_context(patch.object(p3_queue_add, "MANUAL_P3_INBOX_LOCK_PATH", root / "manual_p3_inbox.lock"))
                    result = p3_queue_add.main([
                        "xyz:ANT", "Sell", "Start_Price=99.5", "Size=0.11",
                        "Ladder=0.05", "End_Price=99.5",
                    ])
            finally:
                process.join(3)
                if process.is_alive():
                    process.terminate()
                    process.join()

            self.assertEqual(process.exitcode, 0)
            self.assertEqual(result, 0)
            queued = load_requests(root / "manual_p3_inbox.json")
            self.assertEqual(len(queued), 1)
            self.assertEqual(queued[0]["prices"], ["99.5"])

    def test_inbox_append_does_not_wait_for_server_batch_lock(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            batch_lock = root / "server_batch.lock"
            inbox_path = root / "manual_p3_inbox.json"
            inbox_lock = root / "manual_p3_inbox.lock"
            ready = multiprocessing.Event()
            process = multiprocessing.Process(
                target=hold_server_batch_lock,
                args=(str(batch_lock), ready),
            )
            process.start()
            try:
                self.assertTrue(ready.wait(2))
                append_request(inbox_path, inbox_lock, {"request_id": "request-a"})
            finally:
                process.join(3)
                if process.is_alive():
                    process.terminate()
                    process.join()
            self.assertEqual(process.exitcode, 0)
            self.assertEqual(
                [item["request_id"] for item in pending_requests(inbox_path, inbox_lock)],
                ["request-a"],
            )

    def test_settle_only_removes_applied_request_and_preserves_other_append(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "manual_p3_inbox.json"
            lock = root / "manual_p3_inbox.lock"
            append_request(path, lock, {"request_id": "first"})
            append_request(path, lock, {"request_id": "second"})

            settled = settle_requests(path, lock, applied_ids={"first"})

            self.assertEqual(settled, 1)
            self.assertEqual([item["request_id"] for item in load_requests(path)], ["second"])

    def test_retry_and_rejection_are_kept_with_distinct_statuses(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "manual_p3_inbox.json"
            lock = root / "manual_p3_inbox.lock"
            append_request(path, lock, {"request_id": "retry"})
            append_request(path, lock, {"request_id": "reject"})

            settle_requests(
                path,
                lock,
                rejected={"reject": "duplicate order"},
                retry_errors={"retry": "network timeout"},
                now=123,
            )

            stored = {item["request_id"]: item for item in load_requests(path)}
            self.assertEqual(stored["retry"]["status"], "pending")
            self.assertEqual(stored["retry"]["attempt_count"], 1)
            self.assertEqual(stored["reject"]["status"], "rejected")
            self.assertEqual([item["request_id"] for item in pending_requests(path, lock)], ["retry"])

    def test_worker_import_uses_highest_sequences_and_is_idempotent(self) -> None:
        target_grid = {
            "id": "grid-ant",
            "type": "grid",
            "status": "active",
            "network": "mainnet",
            "account": "0xabc",
            "coin": "xyz:ANT",
            "raw_coin": "xyz:ANT",
            "dex": "xyz",
            "sz_decimals": 2,
            "gap_rate": "0.01",
            "levels": [
                {"status": "chain_debt", "p3_queue_seq": 41, "side": "buy", "price": "80", "size": "0.11"}
            ],
        }
        other_grid = {
            "id": "grid-btc",
            "type": "grid",
            "status": "active",
            "network": "mainnet",
            "account": "0xabc",
            "coin": "BTC",
            "dex": "",
            "levels": [{"status": "chain_debt", "p3_queue_seq": 50}],
        }
        rows = [target_grid, other_grid]
        request = {
            "request_id": "batch-1",
            "status": "pending",
            "created_at": 100,
            "network": "mainnet",
            "account": "0xabc",
            "coin": "xyz:ANT",
            "raw_coin": "xyz:ANT",
            "dex": "xyz",
            "direction": "sell",
            "size": "0.11",
            "prices": ["99.50", "100.50"],
            "allow_duplicates": False,
        }
        asset = {"szDecimals": 2}

        with ExitStack() as stack:
            stack.enter_context(patch.object(trail_worker, "lifecycle_manual_p3_clients", return_value=(FakeInfo(), "0xabc", "mainnet", "xyz")))
            stack.enter_context(patch.object(trail_worker, "resolve_perp_asset", return_value=("xyz:ANT", asset)))
            stack.enter_context(patch.object(trail_worker, "build_grid_limit_order_plan", side_effect=fake_order_plan))
            stack.enter_context(patch.object(trail_worker, "economic_chain_id", side_effect=assign_test_chain_id))
            first = trail_worker.lifecycle_manual_p3_ingest_request(rows, request, {})
            second = trail_worker.lifecycle_manual_p3_ingest_request(rows, request, {})

        entries = [entry for entry in target_grid["levels"] if entry.get("manual_p3_batch_id") == "batch-1"]
        self.assertEqual(first["seq_start"], 52)
        self.assertEqual(first["seq_end"], 51)
        self.assertEqual([entry["price"] for entry in entries], ["99.5", "100.5"])
        self.assertEqual([entry["p3_queue_seq"] for entry in entries], [52, 51])
        self.assertEqual(len({entry["economic_chain_id"] for entry in entries}), 2)
        self.assertTrue(second["already_applied"])
        self.assertEqual(len(entries), 2)

    def test_new_coin_creates_zero_target_grid_only_at_import(self) -> None:
        rows = []
        request = {
            "request_id": "batch-new-coin",
            "created_at": 100,
            "network": "mainnet",
            "account": "0xabc",
            "coin": "xyz:ANT",
            "raw_coin": "xyz:ANT",
            "dex": "xyz",
            "direction": "buy",
            "size": "0.11",
            "prices": ["99.50"],
            "allow_duplicates": False,
        }
        asset = {"szDecimals": 2}
        gap_fields = {"gap": ["auto-2xMakerFee"], "gap_rate": "0.01", "effective_gap_rate": "0.01"}

        with ExitStack() as stack:
            stack.enter_context(patch.object(trail_worker, "lifecycle_manual_p3_clients", return_value=(FakeInfo(), "0xabc", "mainnet", "xyz")))
            stack.enter_context(patch.object(trail_worker, "resolve_perp_asset", return_value=("xyz:ANT", asset)))
            stack.enter_context(patch.object(trail_worker, "fixed_grid_gap_fields", return_value=gap_fields))
            stack.enter_context(patch.object(trail_worker, "build_grid_limit_order_plan", side_effect=fake_order_plan))
            stack.enter_context(patch.object(trail_worker, "economic_chain_id", side_effect=assign_test_chain_id))
            result = trail_worker.lifecycle_manual_p3_ingest_request(rows, request, {})

        self.assertTrue(result["new_grid"])
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["target_position_value"], "0")
        self.assertEqual(rows[0]["min_position_value"], "-50")
        self.assertEqual(rows[0]["max_position_value"], "50")
        self.assertEqual(rows[0]["levels"][0]["status"], "chain_debt")

    def test_startup_acknowledges_state_saved_before_inbox_crash(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            inbox_path = root / "manual_p3_inbox.json"
            inbox_lock = root / "manual_p3_inbox.lock"
            append_request(inbox_path, inbox_lock, {"request_id": "already-saved"})
            rows = [{"type": "grid", "levels": [{"manual_p3_batch_id": "already-saved"}]}]

            with (
                patch.object(trail_worker, "MANUAL_P3_INBOX_PATH", inbox_path),
                patch.object(trail_worker, "MANUAL_P3_INBOX_LOCK_PATH", inbox_lock),
            ):
                acknowledged = trail_worker.lifecycle_reconcile_manual_p3_inbox(rows)

            self.assertEqual(acknowledged, 1)
            self.assertEqual(load_requests(inbox_path), [])

    def test_run_once_drains_inbox_after_lifecycle_phases(self) -> None:
        observed_phases = []

        def record_ingest(rows, cache):
            observed_phases.append(cache.get("grid_action_phase"))
            return False, set(), {}, {}, []

        with ExitStack() as stack:
            stack.enter_context(patch.object(trail_worker, "load_server_batch", return_value=[]))
            stack.enter_context(patch.object(trail_worker, "has_pending_requests", return_value=True))
            stack.enter_context(patch.object(trail_worker, "lifecycle_ingest_manual_p3_inbox", side_effect=record_ingest))
            stack.enter_context(patch.object(trail_worker, "settle_requests", return_value=0))
            stack.enter_context(patch.object(trail_worker, "reconcile_cached_grid_open_orders"))
            stack.enter_context(patch.object(trail_worker, "emit_worker_api_stats"))

            trail_worker.run_once(discover_positions=False)

        self.assertEqual(observed_phases, ["p9"])


if __name__ == "__main__":
    unittest.main()
