#!/usr/bin/env python3
"""Persistent P2 feed and bounded consumers. All trading-state writes share the worker lock."""
from __future__ import annotations

import argparse
import json
import sqlite3
import threading
import time
import urllib.error
import urllib.request
from contextlib import closing
from pathlib import Path
from typing import Any

from simple_hyper import p2_events as inbox

P2_REALTIME_SUBMISSION_BUDGET_SECONDS = 20
P2_REPAIR_CACHE_SECONDS = 30
P2_DEFAULT_WORKERS = 6
P2_CLIENT_REUSE_SECONDS = 30 * 60
_repair_lock = threading.Lock()
_repair_cache: dict[tuple, tuple[float, int, list]] = {}


def local_ledger_fills(worker: Any, oid: int, coin: str) -> list[dict[str, Any]]:
    """Read only actual fills. Missing or unavailable ledgers supply no evidence."""
    path = worker.ECONOMIC_LEDGER_DB_PATH
    if not path.is_file():
        return []
    try:
        db = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=2)
        try:
            rows = db.execute("SELECT raw_json FROM fills WHERE oid=?", (str(oid),)).fetchall()
        finally:
            db.close()
        result = [json.loads(row[0]) for row in rows]
        return [f for f in result if isinstance(f, dict)
                and worker.fill_matches_coin(str(f.get("coin") or ""), coin)]
    except (sqlite3.Error, ValueError, TypeError):
        return []


def local_event_fills(path: Path, network: str, account: str, oid: int) -> list[dict[str, Any]]:
    """Read persisted WebSocket fills without creating or modifying the inbox."""
    if not path.is_file():
        return []
    try:
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=2)) as db:
            rows = db.execute(
                "SELECT payload FROM events WHERE network=? AND account=? AND oid=? AND kind='fill'",
                (network, account.lower(), oid),
            ).fetchall()
        return [json.loads(row[0]) for row in rows]
    except (sqlite3.Error, ValueError, TypeError):
        return []


def targeted_order_fills(worker: Any, ctx: dict, oid: int, response: dict, cache: dict) -> list[dict]:
    """Resolve one terminal order, widening exchange windows only if evidence is incomplete."""
    expected = expected_fill_size(worker, response)
    if expected is None or expected <= 0:
        return []
    network = str(ctx.get("network") or "mainnet")
    account = str(ctx["account"])
    coin = str(ctx["coin"])
    key = (network, account.lower(), coin, oid, str(expected), worker.grid_order_status_name(response),
           order_data(response).get("reduceOnly") is True, response["order"].get("statusTimestamp"))
    resolved = cache.setdefault("targeted_order_fills", {})
    if key in resolved:
        return resolved[key]

    def matching(items):
        return [f for f in items if isinstance(f, dict) and str(f.get("oid")) == str(oid)
                and worker.fill_matches_coin(str(f.get("coin") or ""), coin)]

    def unique(items):
        trades = {}
        for fill in items:
            if fill.get("tid") is None:
                continue
            key = str(fill["tid"])
            if key not in trades or (trades[key].get("fee") is None and fill.get("fee") is not None):
                trades[key] = fill
        return list(trades.values())

    def complete(items):
        trades = unique(items)
        if any(f.get("fee") is None for f in trades):
            return False
        return confirmed_order_fill(worker, response, trades) is not None

    fills = matching(local_ledger_fills(worker, oid, coin))
    fills += matching(local_event_fills(inbox_path(), network, account, oid))
    if not complete(fills):
        now_ms = int(time.time() * 1000)
        previous_window = None
        for attempt in range(4):
            start, end = repair_window(response, {}, attempt, now_ms)
            if (start, end) == previous_window:
                break
            previous_window = (start, end)
            try:
                fills += matching(shared_repair_fills(ctx, start, end, network))
            except Exception as exc:
                print(f"trail_worker: targeted fills oid={oid} retry={retry_label(exc)}")
                break
            if complete(fills):
                break
    # Incomplete evidence must never authorize a replacement or a chain close.
    result = unique(fills) if complete(fills) else []
    resolved[key] = result
    return result


def repair_window(response: dict, source: dict, attempts: int, now_ms: int) -> tuple[int, int]:
    """Start near the terminal event, widening on repeated incomplete evidence."""
    wrapper = response.get("order") if isinstance(response, dict) else None
    wrapper = wrapper if isinstance(wrapper, dict) else {}
    data = order_data(response)
    try:
        terminal = int(wrapper.get("statusTimestamp") or 0)
    except (TypeError, ValueError, OverflowError):
        terminal = 0
    end = min(now_ms, ((terminal + 60_000 + 899_999) // 900_000) * 900_000) if 0 < terminal <= now_ms else now_ms
    hours = (0.25, 1, 6, 24)[min(max(0, attempts), 3)]
    # Align windows so nearby orders share the same repair response.
    start = max(0, (end // 900_000) * 900_000 - int(hours * 3_600_000))
    try:
        created = int(data.get("timestamp") or 0)
        if not created:
            created = int(source.get("timestamp") or 0)
        if not created and source.get("submitted_at"):
            created = int(float(source["submitted_at"]) * 1000)
    except (TypeError, ValueError, OverflowError):
        created = 0
    if 0 < created <= end:
        start = max(start, max(0, created - 60_000))
    return start, end


def shared_repair_fills(ctx: dict, start: int, end: int, network: str) -> list:
    key = (network, str(ctx["account"]).lower(), start, end // 900_000)
    with _repair_lock:
        now = time.monotonic()
        cached = _repair_cache.get(key)
        if cached and now - cached[0] < P2_REPAIR_CACHE_SECONDS and cached[1] >= end:
            return cached[2]
        result = ctx["info"].user_fills_by_time(ctx["account"], start, end)
        if len(_repair_cache) >= 128:
            _repair_cache.clear()
        _repair_cache[key] = (now, end, result)
        return result


def retry_delay(exc: BaseException, attempts: int) -> float:
    status = getattr(exc, "status_code", None) or getattr(exc, "code", None)
    if status == 429:
        headers = getattr(exc, "header", None) or getattr(exc, "headers", None) or {}
        try:
            retry_after = float(headers.get("Retry-After") or 0)
        except (ValueError, TypeError):
            retry_after = 0
        return max(1, min(300, max(retry_after, 5 * 2 ** min(max(attempts - 1, 0), 6))))
    return 5


def retry_label(exc: BaseException) -> str:
    status = getattr(exc, "status_code", None) or getattr(exc, "code", None)
    return f"{type(exc).__name__}:http_{status}" if isinstance(status, int) and 400 <= status <= 599 else type(exc).__name__


def incomplete_delay(attempts: int) -> float:
    return min(300, 3 * 2 ** min(max(0, attempts - 1), 7))


def inbox_path() -> Path:
    from hl_order import RUNTIME_DIR
    return RUNTIME_DIR / "p2-events.sqlite3"


def order_data(response: Any) -> dict[str, Any]:
    wrapper = response.get("order") if isinstance(response, dict) else None
    data = wrapper.get("order") if isinstance(wrapper, dict) else None
    return data if isinstance(data, dict) else {}


def expected_fill_size(worker: Any, response: Any) -> Any:
    """Nominal execution. Only confirmed_order_fill can accept a clipped close."""
    data = order_data(response)
    original = worker.decimal_or_none(data.get("origSz"))
    remaining = worker.decimal_or_none(data.get("sz"))
    status = worker.grid_order_status_name(response).lower()
    if status == "filled":
        return original
    if worker.grid_order_status_is_cancelled(response) and original is not None and remaining is not None:
        return original - remaining
    return None


def confirmed_order_fill(worker: Any, response: dict, fills: list[dict], source: dict | None = None):
    """Use the same execution proof for streaming, REST repair and ledger commit."""
    expected = expected_fill_size(worker, response)
    merged = inbox.aggregate_fills(fills)
    if expected is None or not expected.is_finite() or expected <= 0 or not merged:
        return None
    actual = worker.decimal_or_none(merged["sz"])
    if actual == expected:
        return merged
    if actual is None or actual > expected or not inbox.reduce_only_full_close(response["order"], fills):
        return None
    order = order_data(response)
    if source is not None and (
        source.get("side") != ("buy" if order["side"] == "B" else "sell")
        or worker.decimal_or_none(source.get("size")) != expected
        or str(source.get("oid", order["oid"])) != str(order["oid"])
    ):
        return None
    return merged


P2_UNKNOWN_OID_RETRY_SECONDS = 3600
P2_UNKNOWN_INTENT_RETRY_SECONDS = 300


def terminal_event_status(worker: Any, path: Path, job: dict, row: dict, source: dict) -> dict | None:
    """Use a matching durable order update only when it proves terminal size."""
    from contextlib import closing
    try:
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=2)) as db:
            records = db.execute(
                """SELECT payload FROM events WHERE network=? AND account=? AND oid=?
                   AND kind='order' ORDER BY received_at DESC""",
                (job["network"], job["account"].lower(), job["oid"]),
            ).fetchall()
        events = [json.loads(payload) for (payload,) in records]
        events.sort(key=lambda e: int(e.get("statusTimestamp") or 0), reverse=True)
        for event in events:
            order = event.get("order") or {}
            if not isinstance(order, dict) or str(order.get("oid")) != str(job["oid"]):
                continue
            if not worker.fill_matches_coin(str(order.get("coin") or ""), str(row.get("coin") or "")):
                continue
            side = str(source.get("side") or "").lower()
            event_side = str(order.get("side") or "").upper()
            if side not in {"buy", "sell"} or event_side != ("B" if side == "buy" else "A"):
                return None
            status = str(event.get("status") or "")
            response = {"status": "order", "order": {
                "status": status, "order": order, "statusTimestamp": event.get("statusTimestamp"),
            }}
            original = worker.decimal_or_none(order.get("origSz"))
            remaining = worker.decimal_or_none(order.get("sz"))
            if (original is None or remaining is None or not original.is_finite()
                    or not remaining.is_finite() or original <= 0 or remaining < 0
                    or remaining > original):
                return None
            source_size = worker.decimal_or_none(source.get("size"))
            if source_size is None or not source_size.is_finite() or source_size != original:
                return None
            if status.lower() == "filled" and remaining != 0:
                return None
            if status.lower() == "filled" or worker.grid_order_status_is_cancelled(response):
                return response
            # The latest update is not terminal. Older updates cannot override it.
            return None
    except (sqlite3.Error, ValueError, TypeError):
        return None
    return None


def complete_terminal_evidence(worker: Any, path: Path, job: dict, row: dict, source: dict):
    """Return a terminal update and complete, deduplicated trades when available."""
    response = terminal_event_status(worker, path, job, row, source)
    expected = expected_fill_size(worker, response)
    if expected is None or expected <= 0:
        return None
    coin = str(row.get("coin") or "")
    side = "B" if source.get("side") == "buy" else "A"
    raw = inbox.fills_for(path, job) + local_ledger_fills(worker, int(job["oid"]), coin)
    trades = {}
    for fill in raw:
        if (str(fill.get("oid")) != str(job["oid"])
                or not worker.fill_matches_coin(str(fill.get("coin") or ""), coin)
                or str(fill.get("side") or "").upper() != side or fill.get("tid") is None):
            continue
        key = str(fill["tid"])
        if key not in trades or trades[key].get("fee") is None:
            trades[key] = fill
    fills = list(trades.values())
    if not fills or any(f.get("fee") is None for f in fills):
        return None
    merged = confirmed_order_fill(worker, response, fills, source)
    if merged is None:
        return None
    return response, fills, merged


def stream_has_complete_evidence(worker: Any, path: Path, job: dict) -> bool:
    """Check whether a REST status prefetch can be skipped. Recheck against state under lock."""
    try:
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=2)) as db:
            proof = db.execute(
                "SELECT revision FROM fill_evidence WHERE network=? AND account=? AND oid=?",
                (job["network"], job["account"].lower(), job["oid"]),
            ).fetchone()
            if proof and proof[0] == job["revision"]:
                return True
            row = db.execute(
                """SELECT payload FROM events WHERE network=? AND account=? AND oid=?
                   AND kind='order' ORDER BY received_at DESC LIMIT 1""",
                (job["network"], job["account"].lower(), job["oid"]),
            ).fetchone()
        if not row:
            return False
        order = (json.loads(row[0]).get("order") or {})
        side = {"B": "buy", "A": "sell"}.get(str(order.get("side") or "").upper())
        if not side:
            return False
        return complete_terminal_evidence(worker, path, job, {"coin": order.get("coin")},
                                          {"side": side, "size": order.get("origSz")}) is not None
    except (sqlite3.Error, ValueError, TypeError, AttributeError):
        return False


def prepare_runtime_cache(worker: Any, runtime: dict, rows: list) -> dict:
    """Reuse SDK clients briefly while discarding all changing account snapshots."""
    now = time.monotonic()
    if "_created_at" not in runtime or now - float(runtime["_created_at"]) >= P2_CLIENT_REUSE_SECONDS:
        runtime.clear()
        runtime["_created_at"] = now
    retained = {k: runtime[k] for k in ("_created_at", "clients", "shared_worker_clients", "perp_assets")
                if k in runtime}
    runtime.clear()
    runtime.update(retained)
    for info, _exchange, _account, _signer, _role in runtime.get("clients", {}).values():
        worker.clear_info_cache(info)
    runtime.update(grid_rows=rows, grid_action_phase=worker.GRID_LIFECYCLE_PHASE_P2,
                   p2_durable_submissions=True, p2_event_fills={}, p2_shared_leverage=True)
    return runtime


def record_fills_in_ledger(worker: Any, source: dict[str, Any], fills: list[dict[str, Any]]) -> None:
    """Commit the actual trades before creating their replacement."""
    from grid_economic_ledger import (
        connect_db, ingest_fills, map_fill_chain_allocations, map_order,
    )
    chain = str(source.get("economic_chain_id") or "").strip()
    if not chain or not worker.ECONOMIC_LEDGER_DB_PATH.is_file():
        raise ValueError("economic ledger or chain unavailable")
    db = connect_db(worker.ECONOMIC_LEDGER_DB_PATH)
    try:
        # SQLite serializes this short transaction with the scheduled ledger
        # sync. Its process lock covers sync runs and may span network I/O.
        db.execute("PRAGMA busy_timeout=2000")
        db.execute("BEGIN IMMEDIATE")
        oid = str(source["oid"])
        existing = db.execute("SELECT economic_chain_id FROM order_map WHERE oid=?", (oid,)).fetchone()
        if existing and existing[0] and str(existing[0]) != chain:
            raise ValueError("ledger chain mismatch")
        map_order(db, oid, chain, "grid_state", int(time.time()))
        map_fill_chain_allocations(db, oid, source.get("p8_chain_allocations"), int(time.time()))
        ingest_fills(db, fills)
        db.execute("UPDATE fills SET economic_chain_id=?, origin_action='grid_state' WHERE oid=? AND economic_chain_id IS NULL", (chain, oid))
        db.commit()
    finally:
        db.close()


def process_job_locked(rows: list[dict[str, Any]], worker: Any, path: Path, job: dict[str, Any],
                       outcome: dict | None = None, runtime: dict | None = None) -> bool:
    """Caller holds server_batch_lock. Return False when evidence is incomplete."""
    started = time.monotonic()
    oid = int(job["oid"])
    matches = []
    for row in rows:
        if not worker.grid_row_recoverable_from_error(row) or str(row.get("network") or "mainnet") != job["network"]:
            continue
        for entry in row.get("levels") or []:
            if isinstance(entry, dict) and str(entry.get("oid")) == str(oid):
                if entry.get("p2_replacement_intent") or entry.get("replacement_pending") or entry.get("status") == "active":
                    matches.append((row, entry))
    if not matches:
        # Untracked exchange orders are adopted by P9, never by this feed.
        return True
    if len(matches) != 1:
        raise ValueError("multiple local entries for exchange oid")
    row, source = matches[0]
    if row.get("account") and str(row["account"]).lower() != str(job["account"]).lower():
        raise ValueError("event account does not match configured trading account")
    if not str(source.get("economic_chain_id") or "").strip():
        return False  # The scheduled worker performs the normal lineage backfill.
    response = None
    used_terminal_event = False
    evidence = None
    intent = source.get("p2_replacement_intent")
    if isinstance(intent, dict) and intent.get("cloid"):
        intent_status = prepare_order_status(dict(job, oid=str(intent["cloid"])))
        if str(intent_status.get("status") or "").lower() == "unknownoid":
            job["_unknown_intent_deferred"] = True
            return False  # An unknown client ID never authorizes another submission.
    else:
        evidence = complete_terminal_evidence(worker, path, job, row, source)
        if evidence:
            response = evidence[0]
            used_terminal_event = True
        else:
            response = job.get("prepared_status")
            if not isinstance(response, dict):
                response = prepare_order_status(job)
        if str(response.get("status") or "").lower() == "unknownoid":
            fallback = terminal_event_status(worker, path, job, row, source)
            fills = inbox.fills_for(path, job) + local_ledger_fills(worker, oid, str(row.get("coin") or ""))
            side = "B" if source.get("side") == "buy" else "A"
            fills = [f for f in fills if str(f.get("oid")) == str(oid)
                     and str(f.get("side") or "").upper() == side
                     and worker.fill_matches_coin(str(f.get("coin") or ""), str(row.get("coin") or ""))]
            if fallback is None or confirmed_order_fill(worker, fallback, fills, source) is None:
                job["_unknown_oid_deferred"] = True
                return False
            response = fallback
            used_terminal_event = True
        if worker.grid_order_status_name(response).lower() in {"open", "resting", "triggered"} and not source.get("replacement_pending"):
            return True
    cutoff = job.get("_periodic_cutoff")
    if cutoff is not None and inbox.after_cutoff(path, job["network"], job["account"], oid, cutoff, response):
        return False
    ledger_committed = False
    if (evidence and worker.grid_order_status_name(evidence[0]).lower() == "filled"
            and row.get("account") and source.get("status") == "active" and not source.get("replacement_pending")):
        # Commit verified trades before the slower replacement context is built.
        record_fills_in_ledger(worker, source, evidence[1])
        ledger_committed = True
        source.update(status="filled", fill=evidence[2], replacement_pending=True,
                      filled_at=int(time.time()))
        worker.save_server_batch(rows)
        worker.audit_grid_action("p2_fill_evidence_confirmed", coin=row.get("coin"),
                                 oid=oid, economic_chain_id=source.get("economic_chain_id"),
                                 confirmed_at_ms=int(time.time() * 1000))
        if outcome is not None:
            outcome["refresh"] = True
    cache = {
        "grid_rows": rows, "grid_action_phase": worker.GRID_LIFECYCLE_PHASE_P2,
        "p2_durable_submissions": True, "p2_event_fills": {}, "p2_shared_leverage": True,
    }
    if runtime is not None:
        cache = prepare_runtime_cache(worker, runtime, rows)
    cache["p2_parallel_context"] = True
    context_started = time.monotonic()
    ctx = worker.lifecycle_context(row, cache)
    context_elapsed = time.monotonic() - context_started
    if str(ctx["account"]).lower() != job["account"].lower():
        raise ValueError("event account does not match configured trading account")
    if response is not None:
        ctx.setdefault("order_status_by_oid", {})[oid] = response
    if ledger_committed:
        cache["p2_committed_fill_oids"] = {oid}
    if source.get("p2_replacement_intent"):
        if outcome is not None:
            outcome["refresh"] = True
        changed = worker.lifecycle_reconcile_p2_intents(row, ctx, cache, {oid})
        return bool(changed) and not source.get("p2_replacement_intent")
    status = worker.grid_order_status_name(response).lower()
    if status in {"open", "resting", "triggered"}:
        return True  # A later terminal update or the periodic scan handles it.
    expected = expected_fill_size(worker, response)
    if expected is None:
        return False
    if expected == 0:
        return True  # Cancellation handling remains with the periodic P2 scan.
    fills = evidence[1] if evidence else inbox.fills_for(path, job) + local_ledger_fills(worker, oid, ctx["coin"])
    fills = [f for f in fills if str(f.get("oid")) == str(oid)
             and worker.fill_matches_coin(str(f.get("coin") or ""), ctx["coin"])]
    if used_terminal_event:
        side = "B" if source.get("side") == "buy" else "A"
        fills = [f for f in fills if str(f.get("side") or "").upper() == side]
    aggregate = confirmed_order_fill(worker, response, fills, source)
    if aggregate is None:
        # Reconnects can miss fills. Widen only when the smaller window
        # cannot prove the full executed size. Never submit on partial evidence.
        start, end = repair_window(response, source, int(job.get("attempts") or 0),
                                   int(time.time() * 1000))
        recent = shared_repair_fills(ctx, start, end, job["network"])
        fills += [f for f in recent if isinstance(f, dict) and str(f.get("oid")) == str(oid)
                  and worker.fill_matches_coin(str(f.get("coin") or ""), ctx["coin"])]
        aggregate = confirmed_order_fill(worker, response, fills, source)
    if aggregate is None:
        return False
    if cutoff is not None and inbox.after_cutoff(path, job["network"], job["account"], oid, cutoff, response, aggregate):
        return False
    ctx["fills_by_oid"][oid] = aggregate
    cache["p2_event_raw_fills"] = fills
    if oid in ctx["open_oids"]:
        return False
    cache["p2_submit_deadline"] = time.monotonic() + P2_REALTIME_SUBMISSION_BUDGET_SECONDS
    if outcome is not None:
        outcome["refresh"] = True
    cache["p2_stage_ms"] = {}
    lifecycle_started = time.monotonic()
    worker.lifecycle_process_fills(row, ctx, cache, {oid})
    lifecycle_elapsed = time.monotonic() - lifecycle_started
    save_started = time.monotonic()
    worker.save_server_batch(rows)
    api_ms = {}
    for item in cache.get("api_stats", {}).values():
        method = item["method"]
        api_ms[method] = round(api_ms.get(method, 0) + item["total_ms"], 1)
    worker.audit_grid_action("p2_processing_timing", oid=oid, coin=row.get("coin"),
                             runner="periodic" if outcome is not None else "stream",
                             final_save_ms=round((time.monotonic() - save_started) * 1000, 1),
                             stage_ms=cache["p2_stage_ms"], api_ms=api_ms,
                             context_ms=round(context_elapsed * 1000, 1),
                             context_read_ms=cache.get("p2_context_read_ms", {}),
                             lifecycle_ms=round(lifecycle_elapsed * 1000, 1),
                             total_ms=round((time.monotonic() - started) * 1000, 1))
    return not any(
        isinstance(e, dict) and str(e.get("oid")) == str(oid)
        and (e.get("p2_replacement_intent") or e.get("replacement_pending") or e.get("status") == "active")
        for e in row.get("levels") or []
    )


def process_one_locked(
    rows: list[dict[str, Any]], worker: Any, path: Path, job: dict[str, Any] | None = None,
    rate_guard=None, outcome: dict | None = None, runtime: dict | None = None,
    cutoff: float | None = None,
) -> bool:
    """Process one queued job while the caller owns the shared state lock."""
    if not path.exists():
        return False
    job = job or inbox.claim(path, cutoff=cutoff)
    if job is None:
        return False
    try:
        if cutoff is not None:
            job["_periodic_cutoff"] = cutoff
        done = process_job_locked(rows, worker, path, job, outcome, runtime)
        delay = (P2_UNKNOWN_INTENT_RETRY_SECONDS if job.get("_unknown_intent_deferred")
                 else P2_UNKNOWN_OID_RETRY_SECONDS if job.get("_unknown_oid_deferred")
                 else incomplete_delay(int(job.get("attempts") or 0)))
        inbox.settle(path, job, done=done, delay=0 if done else delay,
                     error=("unknown_intent_cloid" if job.get("_unknown_intent_deferred")
                            else "unknown_oid_evidence_incomplete" if job.get("_unknown_oid_deferred")
                            else None))
    except Exception as exc:
        # Do not include payloads, credentials or signed requests in errors.
        # Discard the failed client only. Durable intents still require reconciliation.
        if runtime is not None:
            runtime.clear()
        label = retry_label(exc)
        if rate_guard is not None:
            status = getattr(exc, "status_code", None) or getattr(exc, "code", None)
            if rate_guard.record(status == 429):
                print("p2-stream: consecutive HTTP 429; pausing requests for 60s", flush=True)
        inbox.settle(path, job, done=False, delay=retry_delay(exc, int(job.get("attempts") or 0) + 1), error=label)
        print(f"p2-stream: oid={job['oid']} retry={label}", flush=True)
    return True


def prepare_order_status(job: dict[str, Any]) -> dict[str, Any]:
    """Read-only prefetch, safe to run concurrently outside the state lock."""
    from hyperliquid.utils import constants
    base = constants.TESTNET_API_URL if job["network"] == "testnet" else constants.MAINNET_API_URL
    body = json.dumps({"type": "orderStatus", "user": job["account"], "oid": job["oid"]}).encode()
    request = urllib.request.Request(base + "/info", data=body, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=12) as response:
        result = json.load(response)
    if not isinstance(result, dict):
        raise ValueError("invalid order status response")
    return result


def consumer(stop: threading.Event, path: Path, prepared: dict, prepared_lock: threading.Lock,
             rate_guard=None, runtime: dict | None = None) -> None:
    import trail_worker as worker
    from hl_order import load_server_batch, server_batch_lock
    from simple_hyper.p2_coordination import periodic_waiting
    if rate_guard is None:
        from simple_hyper.rate_guard import RateGuard
        rate_guard = RateGuard()
    if runtime is None:
        runtime = {}
    while not stop.is_set():
        delay = rate_guard.remaining()
        if delay:
            stop.wait(delay)
            continue
        job = None
        try:
            # Leave jobs available for the periodic worker's safe checkpoints
            # while it owns the priority gate.
            if periodic_waiting(path.parent / "p2-periodic.lock"):
                stop.wait(0.5)
                continue
            if inbox.has_ready(path):
                job = inbox.claim(path)
                if job is None:
                    continue
                if not stream_has_complete_evidence(worker, path, job):
                    key = (job["network"], job["account"], job["oid"], job["revision"])
                    with prepared_lock:
                        cached = prepared.get(key)
                    if cached and time.monotonic() - cached[0] < 15:
                        job["prepared_status"] = cached[1]
                    else:
                        status = prepare_order_status(job)
                        rate_guard.record(False)
                        job["prepared_status"] = status
                        with prepared_lock:
                            if len(prepared) > 1000:
                                prepared.clear()
                            prepared[key] = (time.monotonic(), status)
                if not periodic_waiting(path.parent / "p2-periodic.lock"):
                    with server_batch_lock(blocking=False) as acquired:
                        if acquired and process_one_locked(load_server_batch(), worker, path, job, rate_guard, runtime=runtime):
                            continue
                inbox.settle(path, job, done=False, delay=0.5)
        except Exception as exc:
            status_code = getattr(exc, "status_code", None) or getattr(exc, "code", None)
            if rate_guard.record(status_code == 429):
                print("p2-stream: consecutive HTTP 429; pausing requests for 60s", flush=True)
            if job is not None:
                inbox.settle(path, job, done=False, delay=retry_delay(exc, int(job.get("attempts") or 0) + 1), error=retry_label(exc))
            print(f"p2-stream: consumer retry={retry_label(exc)}", flush=True)
        stop.wait(0.5)


def run_stream(network: str, workers: int, path: Path) -> None:
    import websocket
    from hl_order import build_clients, load_server_batch
    from hyperliquid.utils import constants
    from simple_hyper.rate_guard import RateGuard

    with inbox.session(path):
        pass
    stop = threading.Event()
    prepared: dict = {}
    # Access is serialized by server_batch_lock, including client reuse.
    runtime: dict = {}
    prepared_lock = threading.Lock()
    rate_guard = RateGuard()
    threads = [threading.Thread(target=consumer, args=(stop, path, prepared, prepared_lock, rate_guard, runtime), daemon=True)
               for _ in range(workers)]
    for thread in threads:
        thread.start()
    url = (constants.TESTNET_API_URL if network == "testnet" else constants.MAINNET_API_URL).replace("https://", "wss://") + "/ws"
    try:
        while not stop.is_set():
            try:
                _, _, account, _, _ = build_clients(network, 20, "BTC", need_exchange=False)
                connection_stop = threading.Event()
                subscribed: set[str] = set()
                inbox.mark_health(path, network, account, connected=False)

                def heartbeat(ws: Any) -> None:
                    while not connection_stop.wait(25):
                        try:
                            ws.send(json.dumps({"method": "ping"}))
                        except Exception:
                            return

                def on_open(ws: Any) -> None:
                    for channel in ("userFills", "orderUpdates"):
                        ws.send(json.dumps({"method": "subscribe", "subscription": {"type": channel, "user": account}}))
                    threading.Thread(target=heartbeat, args=(ws,), daemon=True).start()

                def on_message(ws: Any, message: str) -> None:
                    try:
                        data = json.loads(message)
                        channel, body = data.get("channel"), data.get("data")
                        if channel == "subscriptionResponse" and isinstance(body, dict):
                            subscription = body.get("subscription") or {}
                            subscribed.add(str(subscription.get("type") or ""))
                            if {"userFills", "orderUpdates"} <= subscribed:
                                inbox.mark_health(path, network, account, connected=True)
                                print("p2-stream: subscriptions confirmed", flush=True)
                        elif channel == "pong" and {"userFills", "orderUpdates"} <= subscribed:
                            inbox.mark_health(path, network, account, connected=True)
                        elif channel == "userFills" and isinstance(body, dict):
                            if str(body.get("user") or "").lower() != account.lower():
                                return
                            fills = body.get("fills") or []
                            if body.get("isSnapshot"):
                                # Old unrelated fills are already handled by the ledger sync.
                                tracked = {str(e.get("oid")) for row in load_server_batch()
                                           if row.get("type") == "grid" and str(row.get("network") or "mainnet") == network
                                           for e in row.get("levels") or [] if isinstance(e, dict)}
                                cutoff = int(time.time() * 1000) - 300_000
                                fills = [f for f in fills if isinstance(f, dict) and
                                         (str(f.get("oid")) in tracked or int(f.get("time") or 0) >= cutoff)]
                            inbox.ingest(path, network, account, "fill", fills)
                        elif channel == "orderUpdates" and isinstance(body, list):
                            terminal = [item for item in body if isinstance(item, dict)
                                        and str(item.get("status") or "").lower() not in {"open", "resting"}]
                            inbox.ingest(path, network, account, "order", terminal)
                    except Exception as exc:
                        print(f"p2-stream: receive failed={type(exc).__name__}", flush=True)
                        ws.close()  # Reconnect and request a fresh fill snapshot.

                ws = websocket.WebSocketApp(url, on_open=on_open, on_message=on_message)
                try:
                    ws.run_forever()
                finally:
                    connection_stop.set()
                    inbox.mark_health(path, network, account, connected=False)
            except Exception as exc:
                print(f"p2-stream: reconnect={type(exc).__name__}", flush=True)
            stop.wait(3)
    except KeyboardInterrupt:
        pass
    finally:
        stop.set()
        for thread in threads:
            thread.join(timeout=5)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--network", choices=("mainnet", "testnet"), default="mainnet")
    parser.add_argument("--workers", type=int, default=P2_DEFAULT_WORKERS)
    args = parser.parse_args()
    if not 1 <= args.workers <= 16:
        parser.error("--workers must be between 1 and 16")
    run_stream(args.network, args.workers, inbox_path())


if __name__ == "__main__":
    main()
