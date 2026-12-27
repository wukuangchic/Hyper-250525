#!/usr/bin/env python3
"""One-shot server worker for batched trailing stop maintenance."""

from __future__ import annotations

import json
import math
import random
import secrets
import signal
import sqlite3
import sys
import threading
import time
import uuid
from argparse import Namespace
from contextlib import closing, contextmanager
from copy import deepcopy
from decimal import Decimal, InvalidOperation, ROUND_CEILING, ROUND_FLOOR, ROUND_HALF_UP
from pathlib import Path
from typing import Any

from simple_hyper.runtime import ensure_local_venv


ensure_local_venv(__file__)

from hl_order import (  # noqa: E402
    DEFAULT_SLIPPAGE,
    ECONOMIC_LEDGER_DB_PATH,
    GRID_TARGET_ORDERS_PER_SIDE,
    MANUAL_P3_INBOX_LOCK_PATH,
    MANUAL_P3_INBOX_PATH,
    SERVER_BATCH_PATH,
    all_dex_names,
    asset_requires_isolated_margin,
    coin_dex,
    build_clients,
    build_grid_limit_order_plan,
    build_trigger_order_plan,
    clear_info_cache,
    collect_frontend_open_orders,
    decimal_or_none,
    decimal_to_plain,
    effective_perp_fee_rates,
    fill_matches_coin,
    format_signed_percent,
    grid_avg_multiplier,
    grid_avg_topup_params,
    grid_batch_open_oids,
    grid_limit_policy_from_row,
    grid_order_allowed_by_max,
    grid_order_should_reduce_only,
    grid_order_would_add_risk,
    grid_position_bounds,
    grid_size_for_min_notional,
    is_post_only_reject_text,
    load_server_batch,
    log_event,
    mask,
    minimum_grid_gap,
    order_plan_request,
    position_matches_coin,
    p2_dynamic_gap_multiplier,
    signed_position_value,
    successful_cancel_oids,
    resolve_perp_asset,
    resolve_grid_spacing,
    rounded_perp_price,
    save_server_batch,
    server_batch_lock,
    trail_stop_price,
    unified_account_leverage_from_snapshots,
    update_isolated_opening_leverage,
)
from simple_hyper.manual_p3_inbox import (
    has_pending_requests,
    pending_requests,
    settle_requests,
)
from simple_hyper.order_specs import MIN_NOTIONAL, canonical_coin_input, rounded_perp_price_outward
from reconcile_historical_fills import is_reconciled_history
from hyperliquid.utils.types import Cloid


RATE_LIMIT_LOG_PATH = SERVER_BATCH_PATH.parent / "logs" / "trail-rate-limit.jsonl"
ACTION_AUDIT_LOG_PATH = SERVER_BATCH_PATH.parent / "logs" / "trail-action-audit.jsonl"
API_TIMING_LOG_PATH = SERVER_BATCH_PATH.parent / "logs" / "trail-api-timing.jsonl"
DONE_RETENTION_DAYS = 7
DONE_RETENTION_MAX = 500
GRID_LEVEL_HISTORY_MAX = 120
GRID_USER_FILLS_HARD_TIMEOUT_SECONDS = 30.0
GRID_MAX_SUBMISSIONS_PER_SIDE_PER_RUN = 1
GRID_ADD_RISK_BRAKE_STREAK = 2
GRID_ADD_RISK_BRAKE_PAIR_RETENTION_SECONDS = 24 * 60 * 60
GRID_ADD_RISK_BRAKE_HISTORY_RETENTION_SECONDS = 7 * 24 * 60 * 60
GRID_UNKNOWN_OID_RECOVERY_MAX_AGE_SECONDS = 30 * 60
GRID_ALO_PRICE_ATTEMPT_LIMIT = 20
GRID_P2_REPLACEMENT_ALO_OUTWARD_MOVE_LIMIT = 100
GRID_ALO_SPACING_MULTIPLIER = Decimal("0.95")
GRID_NEAR_REGRID_STALE_GAP_MULTIPLE = Decimal("30")
GRID_NEAR_REGRID_TARGET_GAP_MULTIPLE = Decimal("15")
GRID_PANIC_RATIO_THRESHOLD = Decimal("1")
GRID_PANIC_REVERSAL_GAP_MULTIPLIER = Decimal("2")
GRID_EMERGENCY_ACTION_LIMIT_WAIT_SECONDS = 10
GRID_PANIC_REDUCE_TARGET_NOTIONAL = Decimal("20")
GRID_LIMIT_CHASE_MIN_NOTIONAL_MULTIPLIER = Decimal("1.10")
GRID_P4_ZERO_TARGET_MIN_NOTIONAL = Decimal("10")
GRID_P4_ACTIVE_ORDER_GAP_MULTIPLE = Decimal("10")
GRID_P4_BIRTH_PANIC_RATIO_LIMIT = Decimal("10")
GRID_P4_BIRTH_COOLDOWN_SECONDS = 24 * 60 * 60
GRID_PENDING_CANCEL_STATUS = "pending_cancel"
GRID_PENDING_CANCEL_MIN_RATE_PERCENT = Decimal("1")
GRID_PENDING_CANCEL_SPECIAL_RATE = Decimal("0.20")
GRID_ROE_MIN_POSITION_VALUE = Decimal("100")
GRID_ROE_DENSITY_THRESHOLD = Decimal("-0.10")
GRID_ROE_STOP_THRESHOLD = Decimal("-0.40")
GRID_SURVIVAL_ACTIVE_ORDERS_PER_SIDE = 1
GRID_WITHDRAWABLE_REDUCE_ONLY_THRESHOLD = Decimal("5")
GRID_WITHDRAWABLE_PAUSE_THRESHOLD = Decimal("10")
GRID_P1_WITHDRAWABLE_THRESHOLD = Decimal("1")
GRID_LIFECYCLE_VERSION = 2
GRID_LEGACY_PAUSE_STATUS = "legacy_pause"
GRID_MARGIN_STATUS = "margin"
GRID_CHAIN_DEBT_STATUS = "chain_debt"
GRID_BIRTH_INTENT_UNKNOWN_GRACE_SECONDS = 120
GRID_P5_RAW_DEFICIT_THRESHOLD = -100
GRID_P5_WITHDRAWABLE_THRESHOLD = Decimal("5")
GRID_P5_MIN_ACTIVE_PER_SIDE = 5
GRID_P5_MIN_ORDER_AGE_SECONDS = 10 * 60
GRID_P5_SEQ_RESTRUCTURE_COOLDOWN_SECONDS = 24 * 60 * 60
GRID_P7_WITHDRAWABLE_THRESHOLD = Decimal("1")
GRID_P3_P7_DEFERRED_STATUS = "p3_p7_deferred"
GRID_ZERO_TARGET_CAPACITY_DEFERRED_RESULT = "zero_target_capacity_deferred"
GRID_P8_BUDGET_DEFERRED_RESULT = "p8_budget_deferred"
GRID_P3_MAX_RESTORES_PER_RUN = 10
GRID_MANUAL_P3_MAX_REQUESTS_PER_RUN = 10
GRID_PANIC_RATIO_LEGACY_DEFAULT_THRESHOLDS = {
    Decimal("100"),
    Decimal("10"),
    Decimal("20"),
    Decimal("30"),
    Decimal("50"),
    Decimal("60"),
    Decimal("65"),
    Decimal("70"),
    Decimal("75"),
    Decimal("80"),
    Decimal("85"),
}
GRID_REPLACEMENT_PAUSE_STATUS = "paused_replacement"
GRID_RISK_DENSITY_PAUSE_STATUS = "paused_risk_density"
GRID_ROE_PAUSE_STATUS = "paused_roe"
GRID_ACTIVE_CAP_PAUSE_STATUS = "paused_active_cap"
GRID_WITHDRAWABLE_PAUSE_STATUS = "paused_withdrawable"
GRID_ACTION_LIMIT_PAUSE_STATUS = "paused_action_limit"
GRID_ACTION_LIMIT_P1_BUDGET_PER_RUN = 1
GRID_ACTION_LIMIT_P2_HEADROOM_THRESHOLD = 100
GRID_REPLACEMENT_ACTIVE_CAP_SUBMIT_THRESHOLD = 32
GRID_ACTION_PHASE_P0 = "p0"
GRID_ACTION_PHASE_P1_LATEST_REPLACEMENT = "p1_latest_replacement"
GRID_ACTION_PHASE_P1_PAUSED_REPLACEMENT = "p1_paused_replacement"
GRID_ACTION_PHASE_P1_CANCELS = "p1_cancels"
GRID_ACTION_PHASE_P1_TOPUP = "p1_topup"
GRID_ACTION_PHASE_P1_RESTORE = "p1_restore"
GRID_ACTION_PHASE_P1_WITHDRAWABLE = "p1_withdrawable"
GRID_ACTION_PHASE_P2 = "p2"
GRID_ACTION_PHASES = (
    GRID_ACTION_PHASE_P0,
    GRID_ACTION_PHASE_P1_LATEST_REPLACEMENT,
    GRID_ACTION_PHASE_P1_PAUSED_REPLACEMENT,
    GRID_ACTION_PHASE_P1_CANCELS,
    GRID_ACTION_PHASE_P1_TOPUP,
    GRID_ACTION_PHASE_P1_RESTORE,
    GRID_ACTION_PHASE_P1_WITHDRAWABLE,
    GRID_ACTION_PHASE_P2,
)
GRID_LIFECYCLE_PHASE_P0 = "p0"
GRID_LIFECYCLE_PHASE_P1 = "p1"
GRID_LIFECYCLE_PHASE_P2 = "p2"
GRID_LIFECYCLE_PHASE_P3 = "p3"
GRID_LIFECYCLE_PHASE_P4 = "p4"
# Dispatch numbering is contiguous. The underlying feature helpers and
# persisted keys retain their historical names for state compatibility.
GRID_LIFECYCLE_PHASE_P5 = "p5"  # debt restructure (historically P7)
GRID_LIFECYCLE_PHASE_P6 = "p6"  # partial-debt accumulator (historically P8)
GRID_LIFECYCLE_PHASE_P7 = "p7"  # withdrawable tail (historically P9)
GRID_LIFECYCLE_PHASE_P8 = "p8"  # per-coin, per-side active notional cap
GRID_LIFECYCLE_PHASE_P10 = "p10"  # terminal stage after P9; not a per-row lifecycle pass
GRID_LIFECYCLE_PHASE_P11 = "p11"
GRID_P11_NO_FILL_SECONDS = 3600
GRID_P11_PROMOTION_COOLDOWN_SECONDS = 3600
GRID_P11_BIRTH_COOLDOWN_SECONDS = 24 * 3600
GRID_LIFECYCLE_PHASES = (
    GRID_LIFECYCLE_PHASE_P0,
    GRID_LIFECYCLE_PHASE_P1,
    GRID_LIFECYCLE_PHASE_P2,
    GRID_LIFECYCLE_PHASE_P3,
    GRID_LIFECYCLE_PHASE_P4,
    GRID_LIFECYCLE_PHASE_P5,
    GRID_LIFECYCLE_PHASE_P6,
    GRID_LIFECYCLE_PHASE_P7,
    GRID_LIFECYCLE_PHASE_P8,
)
GRID_P8_REACCUMULATE_STATUS = "p8_reaccumulate"
GRID_P8_RESTORE_BUDGET_FRACTION = Decimal("0.90")
GRID_P3_MAX_RAW_DEFICIT = -10000
GRID_P10_ISOLATED_MARGIN_FLOOR = Decimal("1")
GRID_P10_ISOLATED_MARGIN_INCREMENT = Decimal("1")
GRID_MAX_LEVELS_PER_SIDE = 1024
GRID_MAX_ACTIVE_ORDERS_PER_SIDE = 16
GRID_PAUSED_STATUSES = {
    "paused_max",
    "paused_limit",
    "paused_margin",
    "paused_reduce_capacity",
    GRID_ACTION_LIMIT_PAUSE_STATUS,
    GRID_REPLACEMENT_PAUSE_STATUS,
    GRID_RISK_DENSITY_PAUSE_STATUS,
    GRID_ROE_PAUSE_STATUS,
    GRID_ACTIVE_CAP_PAUSE_STATUS,
    GRID_WITHDRAWABLE_PAUSE_STATUS,
}
GRID_PRICE_OCCUPANCY_STATUSES = {
    "active",
    "pending",
    "recovery_deferred",
    GRID_PENDING_CANCEL_STATUS,
    *GRID_PAUSED_STATUSES,
}
TRANSIENT_STATUS_CODES = {429, 500, 502, 503, 504}
TRANSIENT_ERROR_TEXTS = (
    "incompleteread",
    "chunkedencodingerror",
    "response ended prematurely",
    "connection reset",
    "connection aborted",
    "connection refused",
    "remote end closed connection",
    "temporarily unavailable",
    "timed out",
    "timeout",
)


class GridPostOnlyRejected(Exception):
    """A post-only grid child became marketable before submission."""


class GridActionBudgetUnavailable(Exception):
    """A P1 exchange action has no remaining pre-reserved request budget."""


class WorkerApiHardTimeout(TimeoutError):
    """A read-only SDK call exceeded the worker's wall-clock deadline."""


@contextmanager
def worker_api_hard_timeout(seconds: float, label: str):
    """Enforce a wall-clock deadline for a read call in the Linux worker."""
    if (
        seconds <= 0
        or threading.current_thread() is not threading.main_thread()
        or not hasattr(signal, "SIGALRM")
        or not hasattr(signal, "setitimer")
    ):
        yield
        return

    def timeout_handler(_signum: int, _frame: Any) -> None:
        raise WorkerApiHardTimeout(f"{label} hard timeout after {seconds:g}s")

    previous_handler = signal.getsignal(signal.SIGALRM)
    previous_timer = signal.getitimer(signal.ITIMER_REAL)
    signal.signal(signal.SIGALRM, timeout_handler)
    signal.setitimer(signal.ITIMER_REAL, seconds)
    try:
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous_handler)
        if previous_timer[0] > 0:
            signal.setitimer(signal.ITIMER_REAL, *previous_timer)


class WorkerRateLimited(BaseException):
    """Stop at a saved worker checkpoint after repeated HTTP 429s."""


class WorkerApiProxy:
    """Measure high-level SDK calls without changing their return values."""

    def __init__(self, target: Any, cache: dict[str, Any], client: str) -> None:
        self._worker_api_target = target
        self._worker_api_cache = cache
        self._worker_api_client = client

    def __getattr__(self, name: str) -> Any:
        attribute = getattr(self._worker_api_target, name)
        if not callable(attribute) or name.startswith("_") or name == "clear_cache":
            return attribute

        def measured(*args: Any, **kwargs: Any) -> Any:
            started_at = time.monotonic()
            error = False
            error_reason: str | None = None
            try:
                if self._worker_api_client == "info" and name == "user_fills_by_time":
                    with worker_api_hard_timeout(
                        GRID_USER_FILLS_HARD_TIMEOUT_SECONDS,
                        "info.user_fills_by_time",
                    ):
                        result = attribute(*args, **kwargs)
                else:
                    result = attribute(*args, **kwargs)
                guard = self._worker_api_cache.get("rate_guard")
                if guard:
                    guard.record(False)
                return result
            except Exception as exc:
                error = True
                error_reason = worker_api_error_reason(exc)
                guard = self._worker_api_cache.get("rate_guard")
                if guard:
                    guard.record(error_reason.endswith(":http_429"))
                raise
            finally:
                record_worker_api_timing(
                    self._worker_api_cache,
                    self._worker_api_client,
                    name,
                    time.monotonic() - started_at,
                    error,
                    error_reason,
                )

        return measured


def worker_api_stat_key(cache: dict[str, Any], client: str, method: str) -> str:
    phase = str(cache.get("grid_action_phase") or cache.get("api_stat_phase") or "setup")
    context = str(cache.get("api_stat_context") or "-")
    return f"{phase}|{context}|{client}.{method}"


def worker_api_error_reason(exc: BaseException) -> str:
    """Return a safe exception label with HTTP status, without response data."""
    pending: list[Any] = [exc]
    seen: set[int] = set()
    while pending:
        current = pending.pop(0)
        if current is None or id(current) in seen:
            continue
        seen.add(id(current))
        candidates = [
            getattr(current, "status_code", None),
            getattr(current, "code", None),
            getattr(getattr(current, "response", None), "status_code", None),
        ]
        for value in candidates:
            if isinstance(value, int) and not isinstance(value, bool) and 100 <= value <= 599:
                return f"{type(current).__name__}:http_{value}"
        pending.extend((getattr(current, "__cause__", None), getattr(current, "__context__", None)))
    return type(exc).__name__


def record_worker_api_timing(
    cache: dict[str, Any],
    client: str,
    method: str,
    elapsed: float,
    error: bool = False,
    error_reason: str | None = None,
) -> None:
    stats = cache.setdefault("api_stats", {})
    key = worker_api_stat_key(cache, client, method)
    item = stats.setdefault(
        key,
        {
            "phase": key.split("|", 1)[0],
            "context": key.split("|", 2)[1],
            "method": f"{client}.{method}",
            "count": 0,
            "errors": 0,
            "error_reasons": {},
            "total_ms": 0.0,
            "max_ms": 0.0,
        },
    )
    elapsed_ms = max(0.0, elapsed * 1000)
    item["count"] += 1
    item["errors"] += int(error)
    if error:
        reasons = item.setdefault("error_reasons", {})
        reason = error_reason or "unknown"
        reasons[reason] = int(reasons.get(reason, 0)) + 1
    item["total_ms"] += elapsed_ms
    item["max_ms"] = max(float(item["max_ms"]), elapsed_ms)


def instrument_worker_client_tuple(
    clients: tuple[Any, Any | None, str, str, dict[str, Any]],
    cache: dict[str, Any],
) -> tuple[Any, Any | None, str, str, dict[str, Any]]:
    info, exchange, account, signer, role = clients
    raw_info = getattr(info, "_info", None)
    if raw_info is not None:
        if not isinstance(raw_info, WorkerApiProxy):
            info._info = WorkerApiProxy(raw_info, cache, "info")
    elif not isinstance(info, WorkerApiProxy):
        info = WorkerApiProxy(info, cache, "info")
    if exchange is not None and not isinstance(exchange, WorkerApiProxy):
        exchange = WorkerApiProxy(exchange, cache, "exchange")
    return info, exchange, account, signer, role


def build_worker_clients(
    cache: dict[str, Any],
    network: str,
    timeout: float,
    raw_coin: str,
    *,
    need_exchange: bool = True,
) -> tuple[Any, Any | None, str, str, dict[str, Any]]:
    # One SDK client can resolve all DEX assets. Share only within this run;
    # account/price/order caches still refresh at the existing phase boundaries.
    dex_names = sorted({
        str(row.get("dex") or "")
        for row in cache.get("grid_rows", [])
        if row.get("status") == "active"
        and str(row.get("network") or "mainnet") == network
    })
    shared_key = (network, timeout, need_exchange, tuple(dex_names))
    shared = cache.setdefault("shared_worker_clients", {})
    if len(dex_names) > 1 and shared_key in shared:
        return shared[shared_key]
    started_at = time.monotonic()
    error = False
    error_reason: str | None = None
    try:
        kwargs = {"perp_dexs": dex_names} if len(dex_names) > 1 else {}
        clients = build_clients(network, timeout, raw_coin, need_exchange=need_exchange, **kwargs)
    except Exception as exc:
        error = True
        error_reason = worker_api_error_reason(exc)
        raise
    finally:
        record_worker_api_timing(
            cache,
            "client",
            "build_clients",
            time.monotonic() - started_at,
            error,
            error_reason,
        )
    result = instrument_worker_client_tuple(clients, cache)
    if len(dex_names) > 1:
        shared[shared_key] = result
    return result


def worker_api_stats_payload(cache: dict[str, Any]) -> dict[str, Any] | None:
    stats = cache.get("api_stats")
    if not isinstance(stats, dict) or not stats:
        return None
    methods = sorted(
        (
            {
                **item,
                "total_ms": round(float(item["total_ms"]), 3),
                "max_ms": round(float(item["max_ms"]), 3),
            }
            for item in stats.values()
        ),
        key=lambda item: (-float(item["total_ms"]), str(item["phase"]), str(item["method"])),
    )
    request_methods = [item for item in methods if not str(item["method"]).startswith("client.")]
    return {
        "ts": int(time.time()),
        "run_started_at": int(cache.get("run_started_at") or 0),
        "run_elapsed_ms": round((time.monotonic() - float(cache.get("run_monotonic_started_at") or 0)) * 1000, 3),
        "request_count": sum(int(item["count"]) for item in request_methods),
        "error_count": sum(int(item["errors"]) for item in request_methods),
        "api_total_ms": round(sum(float(item["total_ms"]) for item in request_methods), 3),
        "client_build_count": sum(
            int(item["count"]) for item in methods if str(item["method"]) == "client.build_clients"
        ),
        "observed_total_ms": round(sum(float(item["total_ms"]) for item in methods), 3),
        "methods": methods,
    }


def emit_worker_api_stats(cache: dict[str, Any]) -> dict[str, Any] | None:
    payload = worker_api_stats_payload(cache)
    if payload is None:
        return None
    try:
        API_TIMING_LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
        with API_TIMING_LOG_PATH.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(payload, ensure_ascii=False, default=str) + "\n")
    except OSError as exc:
        print(f"trail_worker: api_stats_write_error={type(exc).__name__}: {exc}")
    top = payload["methods"][:8]
    top_text = "; ".join(
        f"{item['phase']}/{item['context']}/{item['method']}="
        f"{item['count']}x/{item['total_ms']:.1f}ms/max{item['max_ms']:.1f}/err{item['errors']}"
        for item in top
    )
    print(
        f"trail_worker: api_stats requests={payload['request_count']} errors={payload['error_count']} "
        f"api_total={payload['api_total_ms']:.1f}ms client_builds={payload['client_build_count']} "
        f"observed_total={payload['observed_total_ms']:.1f}ms "
        f"run_elapsed={payload['run_elapsed_ms']:.1f}ms top={top_text}"
    )
    return payload


def audit_grid_action(action: str, **payload: Any) -> None:
    record = {"ts": int(time.time()), "action": action, **payload}
    ACTION_AUDIT_LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
    with ACTION_AUDIT_LOG_PATH.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(record, ensure_ascii=False, default=str) + "\n")


ECONOMIC_CHAIN_ID_RANDOM_ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
ECONOMIC_CHAIN_ID_RANDOM_LENGTH = 4
ECONOMIC_CHAIN_ID_PREFIX = "C"
ECONOMIC_CHAIN_ID_CHINA_UTC_OFFSET_SECONDS = 8 * 60 * 60
_ECONOMIC_CHAIN_IDS_GENERATED_THIS_RUN: set[str] = set()
_ECONOMIC_CHAIN_IDS_BY_LINEAGE: dict[tuple[str, ...], str] = {}


def economic_chain_lineage_key(
    row: dict[str, Any],
    entry: dict[str, Any],
) -> tuple[str, ...]:
    """Return the best available stable lineage evidence for one order."""
    grid_id = str(row.get("id") or row.get("coin") or "grid")
    birth_intent_cloid = str(entry.get("birth_intent_cloid") or "").strip()
    if birth_intent_cloid:
        return (grid_id, "birth", birth_intent_cloid)
    for key in ("source_oid", "p9_source_oid", "confirmed_filled_oid", "oid"):
        value = entry.get(key)
        if value is not None and str(value).strip():
            return (grid_id, "oid", str(value))
    queue_seq = entry.get("p3_queue_seq")
    if queue_seq is not None:
        return (grid_id, "p3", str(queue_seq))
    created_at = (
        entry.get("submitted_at")
        or entry.get("created_at")
        or entry.get("chain_debt_at")
        or entry.get("margin_at")
        or 0
    )
    return (
        grid_id,
        "legacy",
        str(created_at),
        str(entry.get("side") or "-"),
        str(entry.get("price", entry.get("limit_px")) or "-"),
        str(entry.get("size") or "-"),
    )


def lifecycle_prepare_economic_chain_ids(rows: list[dict[str, Any]]) -> None:
    """Prepare persisted lineage inheritance and reset this-run ID tracking."""
    _ECONOMIC_CHAIN_IDS_GENERATED_THIS_RUN.clear()
    _ECONOMIC_CHAIN_IDS_BY_LINEAGE.clear()

    def visit(row: dict[str, Any], value: Any) -> None:
        if isinstance(value, dict):
            chain_id = str(value.get("economic_chain_id") or "").strip()
            if chain_id:
                _ECONOMIC_CHAIN_IDS_BY_LINEAGE.setdefault(
                    economic_chain_lineage_key(row, value), chain_id,
                )
            for nested in value.values():
                visit(row, nested)
        elif isinstance(value, list):
            for nested in value:
                visit(row, nested)

    for row in rows:
        visit(row, row)


def new_economic_chain_id() -> str:
    """Generate C+China YYMMDDHHmm+4 letters, unique within this worker run."""
    timestamp = time.strftime(
        "%y%m%d%H%M",
        time.gmtime(time.time() + ECONOMIC_CHAIN_ID_CHINA_UTC_OFFSET_SECONDS),
    )
    while True:
        suffix = "".join(
            secrets.choice(ECONOMIC_CHAIN_ID_RANDOM_ALPHABET)
            for _ in range(ECONOMIC_CHAIN_ID_RANDOM_LENGTH)
        )
        chain_id = f"{ECONOMIC_CHAIN_ID_PREFIX}{timestamp}{suffix}"
        if chain_id not in _ECONOMIC_CHAIN_IDS_GENERATED_THIS_RUN:
            _ECONOMIC_CHAIN_IDS_GENERATED_THIS_RUN.add(chain_id)
            return chain_id


def current_economic_chain_id(value: Any) -> bool:
    """Return whether an ID was born under the complete C+time+random scheme."""
    chain_id = str(value or "").strip()
    root, separator, branch = chain_id.partition("_")
    return (
        len(root) == 15
        and root.startswith(ECONOMIC_CHAIN_ID_PREFIX)
        and root[1:11].isdigit()
        and root[11:].isalpha()
        and (not separator or (branch.isdigit() and int(branch) > 0))
    )


def economic_chain_id(row: dict[str, Any], entry: dict[str, Any]) -> str:
    """Return one stable identifier for the economic order chain."""
    existing = str(entry.get("economic_chain_id") or "").strip()
    if existing:
        _ECONOMIC_CHAIN_IDS_BY_LINEAGE.setdefault(
            economic_chain_lineage_key(row, entry), existing,
        )
        entry["economic_chain_id"] = existing
        return existing
    lineage_key = economic_chain_lineage_key(row, entry)
    chain_id = _ECONOMIC_CHAIN_IDS_BY_LINEAGE.get(lineage_key)
    if chain_id is None:
        chain_id = new_economic_chain_id()
        _ECONOMIC_CHAIN_IDS_BY_LINEAGE[lineage_key] = chain_id
    entry["economic_chain_id"] = chain_id
    return chain_id


def pending_cancel_rate(deficit: int) -> Decimal | None:
    if deficit <= 0:
        return None
    if deficit == 1:
        return GRID_PENDING_CANCEL_SPECIAL_RATE
    return max(
        GRID_PENDING_CANCEL_MIN_RATE_PERCENT,
        Decimal("4") / Decimal(str(math.log10(deficit))),
    ) / Decimal("100")


def action_limit_deficit(cache: dict[str, Any] | None) -> int:
    if not isinstance(cache, dict):
        return 0
    try:
        return max(0, int(cache.get("action_limit_deficit") or 0))
    except (TypeError, ValueError):
        return 0


def raw_action_limit_deficit(cache: dict[str, Any] | None) -> int:
    """Return used-cap, preserving negative headroom for lifecycle phase gates."""
    if not isinstance(cache, dict):
        return 0
    if "action_limit_headroom" in cache and not action_limit_error(cache):
        try:
            return -max(0, int(cache.get("action_limit_headroom") or 0))
        except (TypeError, ValueError):
            return 0
    try:
        return int(cache.get("action_limit_raw_deficit", cache.get("action_limit_deficit", 0)) or 0)
    except (TypeError, ValueError):
        return 0


def lifecycle_p3_restore_allowed(cache: dict[str, Any] | None) -> bool:
    if cache and cache.get("lifecycle_p1_cancelled"):
        return False
    return raw_action_limit_deficit(cache) <= GRID_P3_MAX_RAW_DEFICIT




def lifecycle_p3_market_delisted(row: dict[str, Any], cache: dict[str, Any] | None) -> bool:
    """Use this run's exchange metadata without changing the saved obligation."""
    assets = (cache or {}).get("perp_assets") or {}
    if not assets:
        return False
    key = (
        str(row.get("network") or "mainnet"),
        str(row.get("dex") or ""),
        batch_row_raw_coin(row),
    )
    resolved = assets.get(key)
    return bool(resolved is not None and resolved[1].get("isDelisted") is True)


def lifecycle_p3_pending_pool(
    rows: list[dict[str, Any]],
    active_grid_indexes: list[int],
    *,
    now: int | None = None,
    cache: dict[str, Any] | None = None,
) -> list[tuple[int, dict[str, Any]]]:
    """Snapshot P3 debt newest queue sequence first, across all grids."""
    if now is None:
        now = int(time.time())
    pending: list[tuple[int, dict[str, Any]]] = []
    for index in active_grid_indexes:
        if lifecycle_p3_market_delisted(rows[index], cache):
            continue
        for entry in rows[index].get("levels") or []:
            if (
                isinstance(entry, dict)
                and str(entry.get("status") or "") in {GRID_MARGIN_STATUS, GRID_CHAIN_DEBT_STATUS}
            ):
                pending.append((index, entry))
    # Keep persisted sequences intact; only reverse scheduling priority.
    # Snapshot once so requeued debt is not retried again in this P3 phase.
    return sorted(pending, key=lambda item: int(item[1]["p3_queue_seq"]), reverse=True)


def lifecycle_p3_restore_budget(withdrawable: Decimal | None) -> int:
    """Snapshot the strict withdrawable ladder for one P3 worker phase."""
    if withdrawable is None:
        return 0
    return sum(
        1
        for threshold in range(1, GRID_P3_MAX_RESTORES_PER_RUN + 1)
        if withdrawable > Decimal(threshold)
    )


def lifecycle_initialize_p3_queue(
    rows: list[dict[str, Any]],
    active_grid_indexes: list[int],
) -> bool:
    """Backfill stable queue sequences for debt loaded from older state."""
    maximum = -1
    for index in active_grid_indexes:
        for entry in rows[index].get("levels") or []:
            if not isinstance(entry, dict):
                continue
            if str(entry.get("status") or "") not in {GRID_MARGIN_STATUS, GRID_CHAIN_DEBT_STATUS}:
                continue
            try:
                maximum = max(maximum, int(entry["p3_queue_seq"]))
            except (KeyError, TypeError, ValueError):
                continue
    changed = False
    next_seq = maximum + 1
    for index in sorted(active_grid_indexes):
        for entry in rows[index].get("levels") or []:
            if not isinstance(entry, dict):
                continue
            if str(entry.get("status") or "") not in {GRID_MARGIN_STATUS, GRID_CHAIN_DEBT_STATUS}:
                continue
            try:
                int(entry["p3_queue_seq"])
            except (KeyError, TypeError, ValueError):
                entry["p3_queue_seq"] = next_seq
                next_seq += 1
                changed = True
    return changed


def lifecycle_backfill_economic_chain_ids(
    rows: list[dict[str, Any]],
    active_grid_indexes: list[int],
    now: int,
) -> tuple[int, dict[str, int], dict[str, int]]:
    """Persist stable chain IDs for historical active orders and P3 debt."""
    total = 0
    by_status: dict[str, int] = {}
    by_coin: dict[str, int] = {}
    target_statuses = {"active", GRID_MARGIN_STATUS, GRID_CHAIN_DEBT_STATUS}
    for index in sorted(active_grid_indexes):
        row = rows[index]
        row_count = 0
        for entry in row.get("levels") or []:
            if not isinstance(entry, dict):
                continue
            status = str(entry.get("status") or "")
            if status not in target_statuses:
                continue
            if str(entry.get("economic_chain_id") or "").strip():
                continue
            economic_chain_id(row, entry)
            entry["economic_chain_id_backfilled_at"] = now
            total += 1
            row_count += 1
            by_status[status] = by_status.get(status, 0) + 1
            coin = str(row.get("coin") or "-")
            by_coin[coin] = by_coin.get(coin, 0) + 1
        if row_count:
            row["economic_chain_id_backfilled_at"] = now
            row["economic_chain_id_backfilled_count"] = int(
                row.get("economic_chain_id_backfilled_count") or 0
            ) + row_count
    return total, by_status, by_coin


def lifecycle_record_p3_queue_reason(entry: dict[str, Any], reason: str | None) -> None:
    """Persist why this item most recently entered or was reprioritized in P3."""
    reason_text = str(reason or "").strip()
    if reason_text and str(entry.get("status") or "") in {GRID_MARGIN_STATUS, GRID_CHAIN_DEBT_STATUS}:
        entry["p3_queue_reason"] = reason_text


def lifecycle_assign_p3_queue_seq(
    entry: dict[str, Any], cache: dict[str, Any], *, reason: str | None = None
) -> None:
    """Assign one worker-global sequence to newly created P3 debt."""
    if str(entry.get("status") or "") not in {GRID_MARGIN_STATUS, GRID_CHAIN_DEBT_STATUS}:
        return
    lifecycle_record_p3_queue_reason(entry, reason)
    try:
        int(entry["p3_queue_seq"])
        return
    except (KeyError, TypeError, ValueError):
        pass
    next_seq = cache.get("lifecycle_p3_next_seq")
    if next_seq is None:
        maximum = -1
        for row in cache.get("grid_rows") or []:
            for candidate in row.get("levels") or []:
                try:
                    maximum = max(maximum, int(candidate.get("p3_queue_seq")))
                except (AttributeError, TypeError, ValueError):
                    continue
        next_seq = maximum + 1
    entry["p3_queue_seq"] = int(next_seq)
    cache["lifecycle_p3_next_seq"] = int(next_seq) + 1


def lifecycle_assign_p3_queue_tail_seqs(
    entries: list[dict[str, Any]],
    cache: dict[str, Any],
    fallback_row: dict[str, Any] | None = None,
    *,
    reason: str | None = None,
) -> None:
    """Place a group of new P3 debts below the current global queue tail."""
    rows = list(cache.get("grid_rows") or [])
    if fallback_row is not None and not any(row is fallback_row for row in rows):
        rows.append(fallback_row)
    minimum: int | None = None
    for row in rows:
        if not isinstance(row, dict):
            continue
        for candidate in row.get("levels") or []:
            if (
                not isinstance(candidate, dict)
                or str(candidate.get("status") or "")
                not in {GRID_MARGIN_STATUS, GRID_CHAIN_DEBT_STATUS}
            ):
                continue
            try:
                seq = int(candidate["p3_queue_seq"])
            except (KeyError, TypeError, ValueError):
                continue
            minimum = seq if minimum is None else min(minimum, seq)

    next_seq = minimum - 1 if minimum is not None else -1
    for entry in entries:
        if str(entry.get("status") or "") not in {GRID_MARGIN_STATUS, GRID_CHAIN_DEBT_STATUS}:
            continue
        lifecycle_record_p3_queue_reason(entry, reason)
        entry["p3_queue_seq"] = next_seq
        next_seq -= 1


def lifecycle_assign_p3_queue_seq_by_position(
    entry: dict[str, Any],
    cache: dict[str, Any],
    position_size: Decimal,
    fallback_row: dict[str, Any] | None = None,
    *,
    reason: str | None = None,
) -> None:
    """Put add-to-position P1/P2 debt at the queue tail; prioritize reductions."""
    side = str(entry.get("side") or "")
    if side not in {"buy", "sell"}:
        lifecycle_assign_p3_queue_seq(entry, cache, reason=reason)
        return
    is_buy = bool(entry.get("is_buy")) if entry.get("is_buy") is not None else side == "buy"
    if position_size != 0 and grid_order_would_add_risk(position_size, is_buy):
        lifecycle_assign_p3_queue_tail_seqs([entry], cache, fallback_row, reason=reason)
    else:
        lifecycle_assign_p3_queue_seq(entry, cache, reason=reason)


def lifecycle_p3_failure_is_unknown(entry: dict[str, Any]) -> bool:
    """Only deprioritize errors without a known retry/recovery path."""
    error_text = str(entry.get("last_error") or "").strip()
    if not error_text:
        return False
    lowered = error_text.lower()
    known_retryable = (
        is_insufficient_margin_text(error_text)
        or is_post_only_reject_text(error_text)
        or is_cumulative_action_limit_text(error_text)
        or any(marker in lowered for marker in TRANSIENT_ERROR_TEXTS)
    )
    return not known_retryable


def lifecycle_p7_farthest_pair(
    row: dict[str, Any],
    now: int | None = None,
) -> tuple[dict[str, Any], dict[str, Any]] | None:
    """Return the farthest eligible active leg-1 buy/sell pair for one grid."""
    buys: list[tuple[Decimal, dict[str, Any]]] = []
    sells: list[tuple[Decimal, dict[str, Any]]] = []
    active_buy_count = 0
    active_sell_count = 0
    for entry in row.get("levels") or []:
        if (
            isinstance(entry, dict)
            and str(entry.get("status") or "") == "active"
            and not grid_order_is_never_cancel(entry)
        ):
            if str(entry.get("side") or "") == "buy":
                active_buy_count += 1
            elif str(entry.get("side") or "") == "sell":
                active_sell_count += 1
        if (
            not isinstance(entry, dict)
            or str(entry.get("status") or "") != "active"
            or grid_order_is_never_cancel(entry)
            or bool(entry.get("zero_target_reduce_only"))
            or lifecycle_leg(entry) != 1
            or entry.get("oid") is None
        ):
            continue
        price = decimal_or_none(entry.get("price", entry.get("limit_px")))
        if price is None or price <= 0:
            continue
        if now is not None:
            try:
                submitted_at = int(entry.get("submitted_at") or 0)
            except (TypeError, ValueError):
                submitted_at = 0
            # Missing/invalid timestamps are treated as infinitely old by policy.
            if submitted_at > 0 and now - submitted_at < GRID_P5_MIN_ORDER_AGE_SECONDS:
                continue
        side = str(entry.get("side") or "")
        if side == "buy":
            buys.append((price, entry))
        elif side == "sell":
            sells.append((price, entry))
    if (
        active_buy_count <= GRID_P5_MIN_ACTIVE_PER_SIDE
        or active_sell_count <= GRID_P5_MIN_ACTIVE_PER_SIDE
        or not buys
        or not sells
    ):
        return None
    return min(buys, key=lambda item: item[0])[1], max(sells, key=lambda item: item[0])[1]


def lifecycle_p5_queued_pairs(
    row: dict[str, Any],
) -> list[tuple[dict[str, Any], dict[str, Any]]]:
    """List queued BUY/SELL pairs with equal size and distinct chains, widest first."""
    by_size: dict[Decimal, dict[str, list[tuple[Decimal, dict[str, Any]]]]] = {}
    for entry in row.get("levels") or []:
        if (
            not isinstance(entry, dict)
            or str(entry.get("status") or "")
            not in {GRID_MARGIN_STATUS, GRID_CHAIN_DEBT_STATUS}
            or isinstance(entry.get("p8_chain_allocations"), list)
        ):
            continue
        side = str(entry.get("side") or "")
        if side not in {"buy", "sell"}:
            continue
        chain_id = str(entry.get("economic_chain_id") or "").strip()
        size = decimal_or_none(entry.get("size"))
        price = decimal_or_none(entry.get("price", entry.get("limit_px")))
        if not chain_id or size is None or size == 0 or price is None or price <= 0:
            continue
        by_size.setdefault(abs(size), {"buy": [], "sell": []})[side].append((price, entry))

    pairs: list[tuple[Decimal, Decimal, dict[str, Any], dict[str, Any]]] = []
    for abs_size, sides in by_size.items():
        if not sides["buy"] or not sides["sell"]:
            continue
        for buy_price, buy in sides["buy"]:
            for sell_price, sell in sides["sell"]:
                if (
                    sell_price <= buy_price
                    or str(buy.get("economic_chain_id") or "")
                    == str(sell.get("economic_chain_id") or "")
                ):
                    continue
                pairs.append((sell_price - buy_price, abs_size, buy, sell))
    pairs.sort(
        key=lambda item: (
            item[0],
            item[1],
            str(item[2].get("p3_queue_seq") or ""),
            str(item[3].get("p3_queue_seq") or ""),
        ),
        reverse=True,
    )
    return [(buy, sell) for _spread, _size, buy, sell in pairs]


def lifecycle_p5_seq_in_restructure_cooldown(
    entry: dict[str, Any], now: int
) -> bool:
    """Return whether this P3 sequence was restructured within the last 24 hours."""
    if "p5_last_restructured_at" not in entry:
        return False
    try:
        last_restructured_at = int(entry["p5_last_restructured_at"])
    except (TypeError, ValueError, OverflowError):
        # A malformed persisted marker must not silently bypass the cooldown.
        return True
    if last_restructured_at <= 0:
        return True
    return int(now) - last_restructured_at < GRID_P5_SEQ_RESTRUCTURE_COOLDOWN_SECONDS


def lifecycle_p7_debt_value(row: dict[str, Any]) -> Decimal | None:
    """Estimate the reworkable leg-1 debt value for P5 prioritization."""
    if lifecycle_p7_farthest_pair(row) is None:
        return None
    buy_size = Decimal("0")
    sell_size = Decimal("0")
    for entry in row.get("levels") or []:
        if (
            not isinstance(entry, dict)
            or str(entry.get("status") or "") != "active"
            or grid_order_is_never_cancel(entry)
            or lifecycle_leg(entry) != 1
        ):
            continue
        size = decimal_or_none(entry.get("size"))
        if size is None or size <= 0:
            continue
        if str(entry.get("side") or "") == "buy":
            buy_size += size
        elif str(entry.get("side") or "") == "sell":
            sell_size += size
    min_order_value = decimal_or_none(row.get("min_order_value")) or MIN_NOTIONAL
    leverage = decimal_or_none(row.get("lifecycle_max_leverage"))
    if min(buy_size, sell_size) <= 0 or min_order_value <= 0 or leverage is None or leverage <= 0:
        return None
    return min(buy_size, sell_size) * min_order_value / leverage


def lifecycle_p5_restructure_priority_indexes(rows: list[dict[str, Any]], indexes: list[int]) -> list[int]:
    """Order P5 work by debt value, while finishing persisted intents first."""
    def priority(index: int) -> tuple[int, Decimal]:
        row = rows[index]
        value = lifecycle_p7_debt_value(row)
        return (
            int(isinstance(row.get("p7_restructure_intent"), dict)),
            value or Decimal("0"),
        )

    return sorted(indexes, key=priority, reverse=True)


def lifecycle_p7_source_snapshot(entry: dict[str, Any]) -> dict[str, Any]:
    """Keep enough of a cancelled source order to restore it through P3."""
    snapshot = deepcopy(entry)
    snapshot["oid"] = None
    snapshot["status"] = GRID_CHAIN_DEBT_STATUS
    snapshot.pop("submitted_at", None)
    snapshot.pop("cancelled_at", None)
    snapshot.pop("pending_cancel_at", None)
    snapshot.pop("pending_cancel_reason", None)
    snapshot["p7_restore"] = True
    snapshot["p7_restructure"] = True
    return snapshot


def lifecycle_p7_cancel_result(
    exchange: Any,
    coin: str,
    requests: list[dict[str, int]],
    cache: dict[str, Any],
) -> tuple[set[int], list[str]]:
    """Cancel a P5 pair while retaining legacy P7 state information."""
    try:
        reserve_grid_exchange_actions(cache, len(requests))
        result = exchange.bulk_cancel(requests)
    except Exception as exc:
        return set(), [str(exc)]
    audit_grid_action(
        "grid_p5_restructure_cancel",
        coin=coin,
        requests=requests,
        result=result,
        phase=cache.get("grid_action_phase"),
    )
    if not isinstance(result, dict) or result.get("status") != "ok":
        return set(), [str(result)]
    return successful_cancel_oids(result, requests)


def lifecycle_process_p5_restructure(row: dict[str, Any], ctx: dict[str, Any], cache: dict[str, Any]) -> tuple[bool, int]:
    """Recenter one confirmed, equal-size queued BUY/SELL pair across any legs."""
    if (
        raw_action_limit_deficit(cache) >= GRID_P5_RAW_DEFICIT_THRESHOLD
        or ctx["withdrawable"] is None
        or ctx["withdrawable"] >= GRID_P5_WITHDRAWABLE_THRESHOLD
    ):
        return False, 0

    # Old releases could persist an in-flight active-order cancellation intent.
    # Do not resume its cancellations under the queue-only policy; leave it
    # intact and make the skipped legacy state visible for manual reconciliation.
    intent = row.get("p7_restructure_intent")
    if isinstance(intent, dict):
        audit_grid_action(
            "grid_p5_legacy_active_intent_skipped",
            coin=ctx["coin"],
            buy_oid=intent.get("buy_oid"),
            sell_oid=intent.get("sell_oid"),
            buy_cancelled=bool(intent.get("buy_cancelled")),
            sell_cancelled=bool(intent.get("sell_cancelled")),
            reason="P5 now processes queued P3 orders only",
        )
        return False, 0

    queued_pairs = lifecycle_p5_queued_pairs(row)
    if not queued_pairs:
        return False, 0

    queued_claims = cache.setdefault("lifecycle_p5_queued_claims", set())
    queued_claim_key = (
        ctx["network"], str(ctx["account"]).lower(), str(ctx["coin"])
    )
    if queued_claim_key in queued_claims:
        return False, 0

    selected_pair: (
        tuple[dict[str, Any], dict[str, Any], str, str, Decimal, Decimal] | None
    ) = None
    unconfirmed_pairs = 0
    cooldown_pairs = 0
    now = int(ctx["now"])
    for candidate_buy, candidate_sell in queued_pairs:
        if (
            lifecycle_p5_seq_in_restructure_cooldown(candidate_buy, now)
            or lifecycle_p5_seq_in_restructure_cooldown(candidate_sell, now)
        ):
            cooldown_pairs += 1
            continue
        candidate_buy_chain_id = str(candidate_buy.get("economic_chain_id") or "").strip()
        candidate_sell_chain_id = str(candidate_sell.get("economic_chain_id") or "").strip()
        candidate_buy_pnl = lifecycle_chain_profit_for_exit(
            candidate_buy, cache, current_mid=ctx.get("current_mid")
        )
        candidate_sell_pnl = lifecycle_chain_profit_for_exit(
            candidate_sell, cache, current_mid=ctx.get("current_mid")
        )
        if candidate_buy_pnl is None or candidate_sell_pnl is None:
            unconfirmed_pairs += 1
            continue
        selected_pair = (
            candidate_buy,
            candidate_sell,
            candidate_buy_chain_id,
            candidate_sell_chain_id,
            candidate_buy_pnl,
            candidate_sell_pnl,
        )
        break

    if selected_pair is None:
        audit_grid_action(
            "grid_p5_queue_pair_reprice_skipped",
            coin=ctx["coin"],
            unconfirmed_pair_count=unconfirmed_pairs,
            cooldown_pair_count=cooldown_pairs,
            reason=(
                "all candidate pairs include a seq restructured within the last 24 hours"
                if cooldown_pairs == len(queued_pairs)
                else "no eligible equal-size queued pair has two confirmed mid-marked chain PnLs"
            ),
        )
        return False, 0

    buy, sell, buy_chain_id, sell_chain_id, buy_chain_pnl, sell_chain_pnl = selected_pair

    buy_price = decimal_or_none(buy.get("price", buy.get("limit_px")))
    sell_price = decimal_or_none(sell.get("price", sell.get("limit_px")))
    current_mid = decimal_or_none(ctx.get("current_mid"))
    if buy_price is None or sell_price is None or current_mid is None or current_mid <= 0:
        return False, 0

    spread = sell_price - buy_price
    half = spread / Decimal("2")
    sz_decimals = int(ctx["asset"]["szDecimals"])
    new_buy_price = rounded_perp_price_outward(current_mid - half, sz_decimals, is_buy=True)
    new_sell_price = rounded_perp_price_outward(current_mid + half, sz_decimals, is_buy=False)
    if new_buy_price <= 0 or new_buy_price >= new_sell_price:
        audit_grid_action(
            "grid_p5_queue_pair_reprice_skipped",
            coin=ctx["coin"],
            buy_leg=lifecycle_leg(buy),
            sell_leg=lifecycle_leg(sell),
            reason="recentered prices are not tradable",
            mid=decimal_to_plain(current_mid),
            source_spread=decimal_to_plain(spread),
        )
        return False, 0

    debt_transfer: dict[str, Any] | None = None
    transfer_delta = (sell_chain_pnl - buy_chain_pnl) / Decimal("2")
    if transfer_delta != 0:
        if transfer_delta > 0:
            from_chain_id, to_chain_id = buy_chain_id, sell_chain_id
            transfer_amount = transfer_delta
        else:
            from_chain_id, to_chain_id = sell_chain_id, buy_chain_id
            transfer_amount = -transfer_delta
        transfer_seed = json.dumps(
            [
                str(ctx["network"]),
                str(ctx["account"]).lower(),
                str(row.get("id") or ctx["coin"]),
                buy_chain_id,
                sell_chain_id,
                str(buy.get("p3_queue_seq") or ""),
                str(sell.get("p3_queue_seq") or ""),
                decimal_to_plain(buy_chain_pnl),
                decimal_to_plain(sell_chain_pnl),
                decimal_to_plain(transfer_amount),
                from_chain_id,
                to_chain_id,
            ],
            ensure_ascii=False,
            separators=(",", ":"),
        )
        transfer_id = uuid.uuid5(uuid.NAMESPACE_URL, transfer_seed).hex
        debt_transfer = {
            "transfer_id": transfer_id,
            "at": int(ctx["now"]),
            "coin": ctx["coin"],
            "from_chain_id": from_chain_id,
            "to_chain_id": to_chain_id,
            "amount_usdc": decimal_to_plain(transfer_amount),
            "buy_chain_id": buy_chain_id,
            "sell_chain_id": sell_chain_id,
            "buy_leg": lifecycle_leg(buy),
            "sell_leg": lifecycle_leg(sell),
            "size": decimal_to_plain(abs(decimal_or_none(buy.get("size")) or Decimal("0"))),
            "buy_p3_queue_seq": buy.get("p3_queue_seq"),
            "sell_p3_queue_seq": sell.get("p3_queue_seq"),
            "buy_adjusted_pnl_before": decimal_to_plain(buy_chain_pnl),
            "sell_adjusted_pnl_before": decimal_to_plain(sell_chain_pnl),
        }

    transfer_history = row.get("p5_debt_transfers")
    if transfer_history is not None and not isinstance(transfer_history, list):
        audit_grid_action(
            "grid_p5_queue_pair_reprice_skipped",
            coin=ctx["coin"],
            buy_chain_id=buy_chain_id,
            sell_chain_id=sell_chain_id,
            reason="p5_debt_transfers state is not a list",
        )
        return False, 0

    if debt_transfer is not None:
        if transfer_history is None:
            transfer_history = row.setdefault("p5_debt_transfers", [])
        if not any(
            isinstance(item, dict)
            and str(item.get("transfer_id") or "") == debt_transfer["transfer_id"]
            for item in transfer_history
        ):
            transfer_history.append(
                {
                    **debt_transfer,
                    "network": ctx["network"],
                    "account": str(ctx["account"]).lower(),
                    "grid_id": row.get("id"),
                }
            )

    queued_claims.add(queued_claim_key)
    set_grid_order_price(buy, new_buy_price)
    set_grid_order_price(sell, new_sell_price)
    restructured_at = now
    buy["p5_last_restructured_at"] = restructured_at
    sell["p5_last_restructured_at"] = restructured_at
    if debt_transfer is not None:
        audit_grid_action(
            "grid_p5_debt_transfer",
            **debt_transfer,
            network=ctx["network"],
            account=str(ctx["account"]).lower(),
            grid_id=row.get("id"),
        )
    audit_grid_action(
        "grid_p5_queue_pair_repriced",
        coin=ctx["coin"],
        buy_leg=lifecycle_leg(buy),
        sell_leg=lifecycle_leg(sell),
        mid=decimal_to_plain(current_mid),
        source_spread=decimal_to_plain(spread),
        repriced_spread=decimal_to_plain(new_sell_price - new_buy_price),
        seq_cooldown_seconds=GRID_P5_SEQ_RESTRUCTURE_COOLDOWN_SECONDS,
        seq_cooldown_until=restructured_at + GRID_P5_SEQ_RESTRUCTURE_COOLDOWN_SECONDS,
        debt_transfer=debt_transfer,
        buy={
            "before": decimal_to_plain(buy_price),
            "after": decimal_to_plain(new_buy_price),
            "size": decimal_to_plain(abs(decimal_or_none(buy.get("size")) or Decimal("0"))),
            "seq": buy.get("p3_queue_seq"),
            "economic_chain_id": buy.get("economic_chain_id"),
        },
        sell={
            "before": decimal_to_plain(sell_price),
            "after": decimal_to_plain(new_sell_price),
            "size": decimal_to_plain(abs(decimal_or_none(sell.get("size")) or Decimal("0"))),
            "seq": sell.get("p3_queue_seq"),
            "economic_chain_id": sell.get("economic_chain_id"),
        },
    )
    return True, 2

def grid_order_far_from_mid(entry: dict[str, Any], current_mid: Decimal, rate: Decimal) -> bool:
    price = decimal_or_none(entry.get("price", entry.get("limit_px")))
    if price is None or price <= 0 or current_mid <= 0:
        return False
    side = str(entry.get("side") or "")
    if side == "buy":
        return price < current_mid * (Decimal("1") - rate)
    if side == "sell":
        return price > current_mid * (Decimal("1") + rate)
    return False


def restore_pending_cancel_entries(
    row: dict[str, Any],
    current_mid: Decimal,
    cache: dict[str, Any] | None,
    now: int,
) -> int:
    rate = pending_cancel_rate(action_limit_deficit(cache))
    restored = 0
    for entry in row.get("levels") or []:
        if not isinstance(entry, dict) or str(entry.get("status")) != GRID_PENDING_CANCEL_STATUS:
            continue
        if entry.get("oid") is None:
            entry["status"] = "cancelled"
            entry["cancelled_at"] = now
            entry.pop("pending_cancel_reason", None)
            entry.pop("pending_cancel_at", None)
            entry.pop("pending_cancel_mid", None)
            entry.pop("pending_cancel_rate", None)
            restored += 1
            continue
        if rate is not None and grid_order_far_from_mid(entry, current_mid, rate):
            continue
        entry["status"] = "active"
        entry["pending_cancel_restored_at"] = now
        entry.pop("pending_cancel_reason", None)
        entry.pop("pending_cancel_at", None)
        entry.pop("pending_cancel_mid", None)
        entry.pop("pending_cancel_rate", None)
        audit_grid_action(
            "pending_cancel_restore",
            coin=row.get("coin"),
            side=entry.get("side"),
            oid=entry.get("oid"),
            price=entry.get("price", entry.get("limit_px")),
            deficit=action_limit_deficit(cache),
        )
        restored += 1
    return restored


def is_cumulative_action_limit_text(text: str) -> bool:
    lowered = text.lower()
    return "too many cumulative requests" in lowered and "cumulative volume traded" in lowered


def clear_cumulative_action_limit_retry_cache(cache: dict[str, Any] | None) -> None:
    if not isinstance(cache, dict):
        return
    cache.pop("action_limit_error", None)
    cache.pop("action_limit_at", None)
    cache.pop("action_limit_deficit", None)
    cache.pop("action_limit_raw_deficit", None)
    rate_cache = cache.get("user_action_rate_limits")
    if isinstance(rate_cache, dict):
        rate_cache.clear()


def submit_with_cumulative_action_limit_wait(
    submit: Any,
    *,
    cache: dict[str, Any] | None = None,
    on_wait: Any = None,
) -> Any:
    """Retry emergency actions every 10 seconds until cumulative capacity opens."""
    wait_count = 0
    while True:
        try:
            result = submit()
        except RuntimeError as exc:
            error_text = str(exc)
            if not is_cumulative_action_limit_text(error_text):
                raise
        else:
            error_text = str(result)
            if not is_cumulative_action_limit_text(error_text):
                return result
        wait_count += 1
        if callable(on_wait):
            on_wait(wait_count, error_text)
        time.sleep(GRID_EMERGENCY_ACTION_LIMIT_WAIT_SECONDS)
        clear_cumulative_action_limit_retry_cache(cache)


def is_temporary_action_limit_text(text: str) -> bool:
    lowered = text.lower()
    return is_cumulative_action_limit_text(text) or any(
        pattern in lowered
        for pattern in ("action limit", "rate limit", "too many requests", "status 429", "status_code=429")
    )


def action_limit_error(cache: dict[str, Any] | None) -> str | None:
    if not isinstance(cache, dict):
        return None
    error = cache.get("action_limit_error")
    return str(error) if error else None


def mark_action_limit_hit(cache: dict[str, Any] | None, error_text: str, now: int) -> None:
    if not isinstance(cache, dict):
        return
    cache["action_limit_error"] = error_text
    cache["action_limit_at"] = now
    cache.setdefault("action_limit_p1_budget_remaining", 0)


def pause_grid_order_for_action_limit(
    order: dict[str, Any],
    now: int,
    error_text: str,
    old_oid: int | None = None,
) -> None:
    order["action_limit_deferred_status"] = order.get("status")
    order["last_error"] = error_text
    order["action_limit_deferred_at"] = now
    if old_oid is not None:
        order["action_limit_deferred_oid"] = old_oid


def action_limit_p1_budget_remaining(cache: dict[str, Any] | None) -> int | None:
    if not isinstance(cache, dict):
        return 0
    if "action_limit_p1_budget_remaining" not in cache:
        return None
    try:
        return max(0, int(cache.get("action_limit_p1_budget_remaining") or 0))
    except (TypeError, ValueError):
        return 0


def action_limit_p1_enabled(cache: dict[str, Any] | None) -> bool:
    return bool(isinstance(cache, dict) and cache.get("action_limit_p1_enabled"))


def consume_action_limit_p1_budget(cache: dict[str, Any] | None) -> None:
    remaining = action_limit_p1_budget_remaining(cache)
    if remaining is None or not isinstance(cache, dict):
        return
    cache["action_limit_p1_budget_remaining"] = max(0, remaining - 1)


def consume_action_limit_headroom(cache: dict[str, Any] | None, count: int = 1) -> None:
    if not isinstance(cache, dict) or "action_limit_headroom" not in cache:
        return
    try:
        headroom = int(cache.get("action_limit_headroom") or 0)
    except (TypeError, ValueError):
        headroom = 0
    remaining_headroom = max(0, headroom - max(0, count))
    cache["action_limit_headroom"] = remaining_headroom
    if "action_limit_p1_budget_remaining" in cache:
        try:
            p1_remaining = max(0, int(cache.get("action_limit_p1_budget_remaining") or 0))
        except (TypeError, ValueError):
            p1_remaining = 0
        cache["action_limit_p1_budget_remaining"] = min(
            p1_remaining,
            max(0, remaining_headroom - 1),
        )


def reserve_grid_exchange_actions(
    cache: dict[str, Any] | None,
    count: int = 1,
    *,
    consume_p1_budget: bool = False,
) -> None:
    """Reserve address action capacity immediately before an exchange call."""
    count = max(0, count)
    if count == 0 or not isinstance(cache, dict):
        return
    if consume_p1_budget and p1_budget_tracked(cache):
        if not action_limit_p1_enabled(cache):
            raise GridActionBudgetUnavailable("P1 action budget is not enabled")
        remaining = action_limit_p1_budget_remaining(cache) or 0
        if remaining < count:
            raise GridActionBudgetUnavailable(
                f"P1 action budget exhausted before exchange submit: required={count} remaining={remaining}"
            )
        cache["action_limit_p1_budget_remaining"] = remaining - count
    consume_action_limit_headroom(cache, count)


def enable_action_limit_p1_budget(cache: dict[str, Any] | None) -> None:
    if isinstance(cache, dict):
        cache["action_limit_p1_enabled"] = True


def p1_budget_available(cache: dict[str, Any] | None) -> bool:
    remaining = action_limit_p1_budget_remaining(cache)
    return remaining is None or remaining > 0


def p1_budget_tracked(cache: dict[str, Any] | None) -> bool:
    return isinstance(cache, dict) and "action_limit_p1_budget_remaining" in cache


def noncritical_grid_work_allowed(cache: dict[str, Any] | None) -> bool:
    if isinstance(cache, dict) and cache.get("grid_action_phase") not in (None, GRID_ACTION_PHASE_P2):
        return False
    if action_limit_error(cache):
        return False
    if not isinstance(cache, dict) or "action_limit_headroom" not in cache:
        return True
    try:
        return int(cache.get("action_limit_headroom") or 0) > GRID_ACTION_LIMIT_P2_HEADROOM_THRESHOLD
    except (TypeError, ValueError):
        return False


def action_limit_p1_budget_for_deficit(deficit: int) -> int:
    if deficit < 3:
        return GRID_ACTION_LIMIT_P1_BUDGET_PER_RUN
    probability = Decimal("1") / Decimal(str(math.log(deficit)))
    return GRID_ACTION_LIMIT_P1_BUDGET_PER_RUN if random.random() < float(probability) else 0


def action_limit_p1_budget_for_headroom(headroom: int) -> int:
    return max(GRID_ACTION_LIMIT_P1_BUDGET_PER_RUN, headroom - 1)


def user_action_rate_limit(info: Any, account: str, cache: dict[str, Any], network: str) -> dict[str, Any] | None:
    rate_cache = cache.setdefault("user_action_rate_limits", {})
    rate_key = (network, account)
    if rate_key not in rate_cache:
        try:
            result = info.post("/info", {"type": "userRateLimit", "user": account})
        except Exception as exc:
            log_event("user_action_rate_limit_error", {"type": type(exc).__name__, "message": str(exc)})
            result = None
        else:
            log_event("user_action_rate_limit", result)
        rate_cache[rate_key] = result if isinstance(result, dict) else None
    return rate_cache[rate_key]


def precheck_action_limit(info: Any, account: str, cache: dict[str, Any], network: str, now: int) -> str | None:
    existing = action_limit_error(cache)
    if existing:
        return existing
    rate = user_action_rate_limit(info, account, cache, network)
    if not isinstance(rate, dict):
        return None
    try:
        used = int(rate.get("nRequestsUsed") or 0)
        cap = int(rate.get("nRequestsCap") or 0)
    except (TypeError, ValueError):
        return None
    cache["action_limit_raw_deficit"] = used - cap if cap > 0 else 0
    cache["action_limit_deficit"] = max(0, used - cap) if cap > 0 else 0
    audit_snapshots = cache.setdefault("rate_limit_audit_snapshots", {})
    audit_key = (network, account)
    snapshot = (used, cap)
    if audit_snapshots.get(audit_key) != snapshot:
        audit_grid_action(
            "rate_limit_snapshot",
            network=network,
            nRequestsUsed=used,
            nRequestsCap=cap,
            deficit=cache["action_limit_deficit"],
        )
        audit_snapshots[audit_key] = snapshot
    if cap > 0 and used >= cap:
        deficit = used - cap
        error_text = (
            "address action limit exhausted before P1 submissions: "
            f"nRequestsUsed={used} nRequestsCap={cap} deficit={deficit}"
        )
        mark_action_limit_hit(cache, error_text, now)
        if not cache.get("action_limit_p1_budget_initialized"):
            cache["action_limit_p1_budget_remaining"] = action_limit_p1_budget_for_deficit(deficit)
            cache["action_limit_p1_budget_initialized"] = True
        return error_text
    if cap > 0 and not cache.get("action_limit_p1_budget_initialized"):
        headroom = max(0, cap - used)
        cache["action_limit_p1_budget_remaining"] = action_limit_p1_budget_for_headroom(headroom)
        cache["action_limit_p1_budget_initialized"] = True
        cache["action_limit_headroom"] = headroom
    return None


def batch_row_raw_coin(row: dict[str, Any]) -> str:
    coin = str(row.get("coin") or "")
    if ":" in coin:
        return coin
    raw_coin = str(row.get("raw_coin") or row["coin"])
    dex = str(row.get("dex") or "")
    if dex and ":" not in raw_coin:
        return f"{dex}:{raw_coin}"
    return raw_coin


def transient_error_status(exc: Exception) -> int | None:
    status_code = getattr(exc, "status_code", None)
    if status_code is None and exc.args:
        status_code = exc.args[0]
    try:
        status_int = int(status_code)
    except (TypeError, ValueError):
        return 0 if is_transient_error_text(str(exc)) else None
    return status_int if status_int in TRANSIENT_STATUS_CODES else None


def is_transient_error_text(text: str) -> bool:
    lowered = text.lower()
    return any(pattern in lowered for pattern in TRANSIENT_ERROR_TEXTS)


def append_rate_limit_log(row: dict[str, Any], status_code: int, exc: Exception) -> None:
    RATE_LIMIT_LOG_PATH.parent.mkdir(exist_ok=True)
    entry = {
        "ts": int(time.time()),
        "status_code": status_code,
        "type": row.get("type"),
        "id": row.get("id"),
        "coin": row.get("coin"),
        "oid": row.get("oid"),
        "network": row.get("network", "mainnet"),
        "account": mask(str(row.get("account", ""))) if row.get("account") else "",
        "stop_px": row.get("stop_px"),
        "best_px": row.get("best_px"),
        "last_mid_px": row.get("last_mid_px"),
        "error": str(exc),
    }
    with RATE_LIMIT_LOG_PATH.open("a") as handle:
        handle.write(json.dumps(entry, ensure_ascii=False, default=str) + "\n")


def transient_note(status_code: int) -> str:
    if status_code in TRANSIENT_STATUS_CODES:
        return f"transient HTTP {status_code}; will retry"
    return "transient network error; will retry"


def is_isolated_opening_leverage_error_text(text: str) -> bool:
    lowered = text.lower()
    return (
        "failed to set isolated opening leverage" in lowered
        and "order was not submitted" in lowered
    )


def is_grid_nonpositive_price_error_text(text: str) -> bool:
    """Return whether a dynamic grid gap temporarily produced no valid price."""
    return "price must be positive" in text.lower()


def is_grid_qualified_coin_key_error_text(text: str) -> bool:
    """Recognize a bare KeyError for a qualified DEX coin."""
    stripped = text.strip()
    if len(stripped) < 5 or stripped[0] != stripped[-1] or stripped[0] not in {"'", '"'}:
        return False
    coin = stripped[1:-1]
    dex, separator, symbol = coin.partition(":")
    return separator == ":" and dex in {"xyz", "mkts"} and bool(symbol) and not any(
        character.isspace() for character in coin
    )


def grid_row_recoverable_from_error(row: dict[str, Any]) -> bool:
    if row.get("type") != "grid":
        return False
    if row.get("status") == "active":
        return True
    if row.get("status") != "error":
        return False
    error_text = " ".join(str(row.get(key, "")) for key in ("error", "last_error", "note"))
    raw_error_texts = {str(row.get(key, "")).strip() for key in ("error", "last_error")}
    bare_coin_key_errors = {
        repr(str(row.get("coin") or "")),
        repr(str(row.get("raw_coin") or "")),
        repr(batch_row_raw_coin(row)),
    }
    if (
        is_post_only_reject_text(error_text)
        or is_transient_error_text(error_text)
        or is_min_order_value_error_text(error_text)
        or is_reduce_only_would_increase_text(error_text)
        or is_insufficient_margin_text(error_text)
        or is_cancel_terminal_race_text(error_text)
        or is_isolated_opening_leverage_error_text(error_text)
        or is_grid_nonpositive_price_error_text(error_text)
        or any(is_grid_qualified_coin_key_error_text(text) for text in raw_error_texts)
        or (
            "unknown perp coin" in error_text.lower()
            and batch_row_raw_coin(row) != str(row.get("raw_coin") or row.get("coin") or "")
        )
        or bool(raw_error_texts & bare_coin_key_errors)
    ):
        return True
    for entry in row.get("levels") or []:
        if isinstance(entry, dict) and is_post_only_reject_text(str(entry.get("error", ""))):
            return True
    return False


def is_min_order_value_error_text(text: str) -> bool:
    lowered = text.lower()
    return "minimum value" in lowered or "min value" in lowered or "mintradentlrejected" in lowered


def is_reduce_only_would_increase_text(text: str) -> bool:
    lowered = text.lower()
    return "reduce only" in lowered and "increase position" in lowered


def is_insufficient_margin_text(text: str) -> bool:
    return "insufficient margin" in text.lower()


def is_cancel_terminal_race_text(text: str) -> bool:
    """Return whether a cancel lost a race to an exchange terminal state."""
    lowered = text.lower()
    return (
        "order was never placed, already canceled, or filled" in lowered
        or "order was never placed, already cancelled, or filled" in lowered
        or "order was already filled" in lowered
        or "order was already canceled" in lowered
        or "order was already cancelled" in lowered
    )


def is_grid_child_order_reject_text(text: str) -> bool:
    return "failed to submit grid child order:" in text.lower()


def skip_grid_exchange_reject(order: dict[str, Any], error_text: str, now: int) -> bool:
    if not is_grid_child_order_reject_text(error_text):
        return False
    order["status"] = "skipped_exchange_reject"
    order["oid"] = None
    order["last_error"] = error_text
    order["skipped_at"] = now
    return True


def grid_margin_pause_active(
    row: dict[str, Any],
    side: str,
    now: int,
    position_value: Decimal,
    position_size: Decimal,
) -> bool:
    pauses = row.get("margin_pauses")
    if not isinstance(pauses, dict):
        return False
    pause = pauses.get(side)
    if not isinstance(pause, dict):
        return False

    paused_at = int(pause.get("paused_at") or 0)
    paused_position_value = decimal_or_none(pause.get("position_value"))
    stale_run = paused_at != now
    position_reduced = paused_position_value is not None and position_value < paused_position_value
    if stale_run or position_reduced:
        pauses.pop(side, None)
        if not pauses:
            row.pop("margin_pauses", None)
        return False
    return True


def account_spot_withdrawable(
    info: Any,
    account: str,
    network: str,
    cache: dict[str, Any],
) -> tuple[Decimal, Decimal] | None:
    states = cache.setdefault("spot_user_states", {})
    cache_key = (network, account)
    if cache_key not in states:
        try:
            states[cache_key] = info.spot_user_state(account)
        except Exception as exc:
            log_event("spot_user_state_error", {"type": type(exc).__name__, "message": str(exc)})
            states[cache_key] = None
    state = states[cache_key]
    if not isinstance(state, dict):
        return None
    for balance in state.get("balances", []):
        if not isinstance(balance, dict):
            continue
        if balance.get("token") != 0 and str(balance.get("coin", "")).upper() != "USDC":
            continue
        total = decimal_or_none(balance.get("total"))
        hold = decimal_or_none(balance.get("hold"))
        if total is None or hold is None:
            return None
        return max(Decimal("0"), total - hold), total
    return None


def account_withdrawable_reduce_only(withdrawable: Decimal | None) -> bool:
    return withdrawable is not None and withdrawable < GRID_WITHDRAWABLE_REDUCE_ONLY_THRESHOLD


def account_withdrawable_pause_active(withdrawable: Decimal | None) -> bool:
    return withdrawable is not None and withdrawable < GRID_WITHDRAWABLE_PAUSE_THRESHOLD


def account_withdrawable_pause_phase(withdrawable: Decimal | None) -> str | None:
    if withdrawable is None or withdrawable >= GRID_WITHDRAWABLE_PAUSE_THRESHOLD:
        return None
    if withdrawable == 0:
        return GRID_ACTION_PHASE_P0
    if withdrawable < GRID_WITHDRAWABLE_REDUCE_ONLY_THRESHOLD:
        return GRID_ACTION_PHASE_P1_WITHDRAWABLE
    return GRID_ACTION_PHASE_P2


def grid_limit_chase_direction(
    row: dict[str, Any],
    position_size: Decimal,
    position_value: Decimal,
) -> bool | None:
    """Return the market-chase direction for a signed --limit breach."""
    if grid_limit_policy_from_row(row) != "limit":
        return None
    minimum = Decimal(str(row.get("min_position_value") or "0"))
    maximum = Decimal(str(row.get("max_position_value") or "0"))
    lower_bound, upper_bound = grid_position_bounds("limit", minimum, maximum)
    signed_value = signed_position_value(position_size, position_value)
    if signed_value < lower_bound:
        return True
    if signed_value > upper_bound:
        return False
    return None


def grid_position_opposes_limit_target(
    row: dict[str, Any],
    position_size: Decimal,
    position_value: Decimal,
) -> bool:
    """Return whether a signed position points outside the configured target side."""
    if grid_limit_policy_from_row(row) != "limit" or position_size == 0:
        return False
    minimum = Decimal(str(row.get("min_position_value") or "0"))
    maximum = Decimal(str(row.get("max_position_value") or "0"))
    lower_bound, upper_bound = grid_position_bounds("limit", minimum, maximum)
    signed_value = signed_position_value(position_size, position_value)
    if lower_bound >= 0 and upper_bound > 0:
        return signed_value < 0
    if upper_bound <= 0 and lower_bound < 0:
        return signed_value > 0
    return False


def grid_limit_chase_reduction_target_size(
    row: dict[str, Any],
    position_size: Decimal,
    position_value: Decimal,
    current_mid: Decimal,
    is_buy: bool,
    sz_decimals: int,
) -> Decimal | None:
    """Return the one-shot P4 reduction needed to reach the nearest limit bound."""
    if current_mid <= 0 or position_size == 0:
        return None
    if (is_buy and position_size >= 0) or (not is_buy and position_size <= 0):
        return None
    minimum = Decimal(str(row.get("min_position_value") or "0"))
    maximum = Decimal(str(row.get("max_position_value") or "0"))
    lower_bound, upper_bound = grid_position_bounds("limit", minimum, maximum)
    signed_value = signed_position_value(position_size, position_value)
    excess_value = lower_bound - signed_value if is_buy else signed_value - upper_bound
    if excess_value <= 0:
        return None
    step = Decimal(1).scaleb(-sz_decimals)
    return (excess_value / current_mid / step).to_integral_value(rounding=ROUND_CEILING) * step


def lifecycle_p4_order_within_mid_window(
    order: dict[str, Any], current_mid: Decimal, gap_rate: Decimal
) -> bool:
    if current_mid <= 0 or gap_rate <= 0:
        return False
    price = decimal_or_none(order.get("limitPx", order.get("price")))
    if price is None or price <= 0:
        return False
    window_rate = gap_rate * GRID_P4_ACTIVE_ORDER_GAP_MULTIPLE
    lower = current_mid * (Decimal("1") - window_rate)
    upper = current_mid * (Decimal("1") + window_rate)
    return lower <= price <= upper


def lifecycle_p4_projected_signed_value(ctx: dict[str, Any], gap_rate: Decimal) -> Decimal:
    """Project position using same-coin active orders within 10 gaps of mid."""
    position_size = decimal_or_none(ctx.get("position_size")) or Decimal("0")
    position_value = decimal_or_none(ctx.get("position_value")) or Decimal("0")
    current_mid = decimal_or_none(ctx.get("current_mid")) or Decimal("0")
    projected = signed_position_value(position_size, position_value)
    for order in ctx.get("open_orders") or []:
        if not isinstance(order, dict):
            continue
        if not fill_matches_coin(str(order.get("coin") or ""), str(ctx.get("coin") or "")):
            continue
        if bool(order.get("isTrigger")) or bool(order.get("isPositionTpsl")):
            continue
        if not lifecycle_p4_order_within_mid_window(order, current_mid, gap_rate):
            continue
        side_value = str(order.get("side") or "").strip().lower()
        if side_value in {"b", "buy"}:
            is_buy = True
        elif side_value in {"a", "sell"}:
            is_buy = False
        else:
            continue
        price = decimal_or_none(order.get("limitPx", order.get("price")))
        size = decimal_or_none(order.get("sz", order.get("size")))
        if price is None or size is None or price <= 0 or size <= 0:
            continue
        if bool(order.get("reduceOnly")) and not grid_order_reduces_position(
            {"side": "buy" if is_buy else "sell", "is_buy": is_buy}, position_size
        ):
            continue
        notional = price * size
        projected += notional if is_buy else -notional
    return projected


def lifecycle_p11_no_recent_fills(coin: str, network: str, account: str, now: int) -> bool:
    """Require covered local ledger history and a healthy fill stream."""
    from p2_stream_worker import inbox_path
    start = (now - GRID_P11_NO_FILL_SECONDS) * 1000
    end = now * 1000
    try:
        with closing(sqlite3.connect(ECONOMIC_LEDGER_DB_PATH.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            meta = dict(db.execute("SELECT key,value FROM meta WHERE key IN "
                                   "('fills_scan_start_ms','fills_scan_end_ms','fills_scan_account')"))
            scan_start = int(meta.get("fills_scan_start_ms") or 0)
            scan_end = int(meta.get("fills_scan_end_ms") or 0)
            if (not account or meta.get("fills_scan_account") != account.lower()
                or not 0 < scan_start <= start or not -1000 <= end - scan_end <= 300000):
                return False
            if db.execute("SELECT 1 FROM fills WHERE coin=? AND time_ms>=? LIMIT 1",
                          (coin, start)).fetchone():
                return False
            if db.execute("SELECT 1 FROM actions WHERE coin=? AND ts>=? AND "
                          "action IN ('grid_fill_confirmed','grid_p0_pool_recorded',"
                          "'grid_p0_chain_reduce_filled') LIMIT 1", (coin, start // 1000)).fetchone():
                return False
        with closing(sqlite3.connect(inbox_path().resolve().as_uri() + "?mode=ro", uri=True)) as db:
            health = db.execute("SELECT last_seen,last_scan FROM stream_health "
                                "WHERE network=? AND account=?", (network, account.lower())).fetchone()
            # The ledger coverage watermark already verifies the REST scan.
            # A healthy fill subscription covers the interval since that scan.
            if not health or not -1 <= now - health[0] < 50:
                return False
            for (payload,) in db.execute(
                "SELECT payload FROM events WHERE network=? AND account=? AND kind='fill' "
                "AND received_at>=?", (network, account.lower(), start / 1000)
            ):
                fill = json.loads(payload)
                if fill.get("coin") == coin and int(fill.get("time") or 0) >= start:
                    return False
        pool = ECONOMIC_LEDGER_DB_PATH.parent / "p0-pool.sqlite3"
        if pool.is_file():
            with closing(sqlite3.connect(pool.resolve().as_uri() + "?mode=ro", uri=True)) as db:
                if db.execute("SELECT 1 FROM executions WHERE coin=? AND time_ms>=? LIMIT 1",
                              (coin, start)).fetchone():
                    return False
        return True
    except (OSError, sqlite3.Error, ValueError, TypeError, KeyError):
        return False


def lifecycle_p11_refresh(row: dict[str, Any], ctx: dict[str, Any], cache: dict[str, Any]) -> bool:
    """Promote one in-spread P3 order or enqueue a midpoint pair."""
    now = int(ctx["now"])
    coin = ctx["coin"]
    if ctx["position_size"] == 0 or ctx["current_mid"] is None or ctx["current_mid"] <= 0:
        return False
    same_coin_rows = [other for other in (cache.get("grid_rows") or [row])
                      if str(other.get("coin") or "").lower() == str(row.get("coin") or "").lower()]

    def cooling_down(field: str, seconds: int) -> bool:
        return any(0 < int(other.get(field, other.get("p11_last_at")) or 0)
                   and now - int(other.get(field, other.get("p11_last_at")) or 0) < seconds
                   for other in same_coin_rows)
    if not lifecycle_p11_no_recent_fills(coin, ctx["network"], ctx["account"], now):
        return False
    buys, sells = [], []
    for order in ctx.get("open_orders") or []:
        if order.get("coin") != coin:
            continue
        side = {"B": "buy", "A": "sell"}.get(str(order.get("side")))
        price = decimal_or_none(order.get("limitPx"))
        size = decimal_or_none(order.get("sz"))
        if side and price and price > 0 and size and size > 0:
            (buys if side == "buy" else sells).append((price, size))
    if not buys or not sells:
        return False
    bid, bid_size = max(buys, key=lambda item: item[0])
    ask, ask_size = min(sells, key=lambda item: item[0])
    mid = ctx["current_mid"]
    if not bid < mid < ask:
        return False
    candidates = []
    for entry in row.get("levels") or []:
        if not isinstance(entry, dict) or entry.get("status") not in {GRID_MARGIN_STATUS, GRID_CHAIN_DEBT_STATUS}:
            continue
        px = decimal_or_none(entry.get("price", entry.get("limit_px")))
        if px is not None and (bid < px < mid or mid < px < ask):
            candidates.append((abs(px - mid), entry))
    seq = lifecycle_p4_p3_max_seq(cache, row) + 1
    if candidates:
        if cooling_down("p11_last_promoted_at", GRID_P11_PROMOTION_COOLDOWN_SECONDS):
            return False
        entry = min(candidates, key=lambda item: item[0])[1]
        old_seq = entry.get("p3_queue_seq")
        entry["p3_queue_seq"] = seq
        lifecycle_record_p3_queue_reason(entry, "P11 无成交，提级价差内最近订单")
        audit_grid_action("grid_p11_promoted", coin=coin, old_p3_queue_seq=old_seq,
                          p3_queue_seq=seq, price=entry.get("price"))
    else:
        if cooling_down("p11_last_birth_at", GRID_P11_BIRTH_COOLDOWN_SECONDS):
            return False
        decimals = int(row.get("sz_decimals") or ctx["asset"]["szDecimals"])
        buy_px = rounded_perp_price_outward((mid + bid) / 2, decimals, is_buy=True)
        sell_px = rounded_perp_price_outward((mid + ask) / 2, decimals, is_buy=False)
        minimum = max(MIN_NOTIONAL, decimal_or_none(row.get("min_order_value")) or MIN_NOTIONAL)
        if not bid < buy_px < mid < sell_px < ask or min(buy_px * bid_size, sell_px * ask_size) < minimum:
            return False
        entries = []
        for is_buy, price, size in ((True, buy_px, bid_size), (False, sell_px, ask_size)):
            entry = grid_order_entry(row, coin, ctx["asset"], is_buy, price, False,
                                     size=size, preserve_size=True)
            entry.update(status=GRID_CHAIN_DEBT_STATUS, economic_chain_id=new_economic_chain_id(),
                         grid_leg=0, created_at=now, chain_debt_at=now,
                         birth_source="p11", p3_queue_seq=seq)
            lifecycle_record_p3_queue_reason(entry, "P11 无成交，中间价差内新建")
            entries.append(entry)
            seq += 1
        row.setdefault("levels", []).extend(entries)
        audit_grid_action("grid_p11_pair_enqueued", coin=coin,
                          orders=[{k: e.get(k) for k in ("side","price","size","p3_queue_seq","economic_chain_id")}
                                  for e in entries])
    cache["lifecycle_p3_next_seq"] = (seq + 1 if candidates else seq)
    # Preserve the legacy timestamp until both independent clocks are initialized.
    legacy_last = int(row.get("p11_last_at") or 0)
    row.setdefault("p11_last_promoted_at", legacy_last)
    row.setdefault("p11_last_birth_at", legacy_last)
    row["p11_last_promoted_at" if candidates else "p11_last_birth_at"] = now
    row["p11_last_at"] = now
    return True


def lifecycle_p4_p3_max_seq(cache: dict[str, Any], fallback_row: dict[str, Any]) -> int:
    maximum = -1
    rows = cache.get("grid_rows")
    if not isinstance(rows, list):
        rows = [fallback_row]
    for row in rows:
        if not isinstance(row, dict):
            continue
        for entry in row.get("levels") or []:
            if not isinstance(entry, dict):
                continue
            if str(entry.get("status") or "") not in {GRID_MARGIN_STATUS, GRID_CHAIN_DEBT_STATUS}:
                continue
            try:
                maximum = max(maximum, int(entry["p3_queue_seq"]))
            except (KeyError, TypeError, ValueError):
                continue
    next_seq = cache.get("lifecycle_p3_next_seq")
    if next_seq is not None:
        try:
            maximum = max(maximum, int(next_seq) - 1)
        except (TypeError, ValueError):
            pass
    return maximum


def lifecycle_p4_recent_reduction_debt(
    row: dict[str, Any], position_size: Decimal, now: int, available_size: Decimal,
    current_mid: Decimal, gap_rate: Decimal,
) -> dict[str, Any] | None:
    reduce_side = reduce_side_for_position(position_size)
    if reduce_side is None:
        return None
    candidates: list[tuple[int, int, dict[str, Any]]] = []
    for entry in row.get("levels") or []:
        if not isinstance(entry, dict):
            continue
        if str(entry.get("status") or "") not in {GRID_MARGIN_STATUS, GRID_CHAIN_DEBT_STATUS}:
            continue
        if str(entry.get("side") or "").lower() != reduce_side:
            continue
        if bool(entry.get("p10_never_cancel")):
            continue
        price = decimal_or_none(entry.get("price", entry.get("limit_px")))
        size = decimal_or_none(entry.get("size"))
        if price is None or size is None or price <= 0 or size <= 0 or size > available_size:
            continue
        if not lifecycle_p4_order_within_mid_window(
            {"price": price}, current_mid, gap_rate
        ):
            continue
        try:
            queue_seq = int(entry.get("p3_queue_seq"))
        except (TypeError, ValueError):
            queue_seq = -1
        try:
            created_at = int(entry.get("chain_debt_at") or entry.get("margin_at") or entry.get("created_at") or 0)
        except (TypeError, ValueError):
            created_at = 0
        candidates.append((queue_seq, created_at, entry))
    if not candidates:
        return None
    return max(candidates, key=lambda candidate: candidate[:2])[2]


def lifecycle_p4_nearest_reduction_debt(
    row: dict[str, Any], position_size: Decimal, available_size: Decimal,
    current_mid: Decimal,
) -> dict[str, Any] | None:
    """Pick the nearest eligible same-coin reducing debt, regardless of Gap distance."""
    reduce_side = reduce_side_for_position(position_size)
    if reduce_side is None or current_mid <= 0 or available_size <= 0:
        return None
    candidates: list[tuple[Decimal, int, int, dict[str, Any]]] = []
    for entry in row.get("levels") or []:
        if not isinstance(entry, dict):
            continue
        if str(entry.get("status") or "") not in {GRID_MARGIN_STATUS, GRID_CHAIN_DEBT_STATUS}:
            continue
        if str(entry.get("side") or "").lower() != reduce_side:
            continue
        if bool(entry.get("p10_never_cancel")):
            continue
        price = decimal_or_none(entry.get("price", entry.get("limit_px")))
        size = decimal_or_none(entry.get("size"))
        if price is None or size is None or price <= 0 or size <= 0 or size > available_size:
            continue
        try:
            queue_seq = int(entry.get("p3_queue_seq"))
        except (TypeError, ValueError):
            queue_seq = -1
        try:
            created_at = int(entry.get("chain_debt_at") or entry.get("margin_at") or entry.get("created_at") or 0)
        except (TypeError, ValueError):
            created_at = 0
        candidates.append((abs(price - current_mid), -queue_seq, -created_at, entry))
    if not candidates:
        return None
    return min(candidates, key=lambda candidate: candidate[:3])[3]


def lifecycle_p4_last_birth_at(row: dict[str, Any]) -> int:
    """Return the persisted P4 birth time, deriving it for pre-cooldown rows."""
    timestamps: list[int] = []
    values = [row.get("p4_last_birth_at")]
    for entry in row.get("levels") or []:
        if not isinstance(entry, dict) or entry.get("birth_source") != "p4_zero_target":
            continue
        values.extend((entry.get("p4_birth_at"), entry.get("created_at")))
    for value in values:
        try:
            timestamp = int(value)
        except (TypeError, ValueError):
            continue
        if timestamp > 0:
            timestamps.append(timestamp)
    return max(timestamps, default=0)


def lifecycle_zero_target_available_size(
    ctx: dict[str, Any], position_size: Decimal, gap_rate: Decimal
) -> Decimal:
    """Reserve inventory for near-mid resting orders already reducing position."""
    current_mid = decimal_or_none(ctx.get("current_mid")) or Decimal("0")
    reserved_size = Decimal("0")
    for open_order in ctx.get("open_orders") or []:
        if not isinstance(open_order, dict):
            continue
        if not fill_matches_coin(str(open_order.get("coin") or ""), str(ctx["coin"])):
            continue
        if bool(open_order.get("isTrigger")) or bool(open_order.get("isPositionTpsl")):
            continue
        if not lifecycle_p4_order_within_mid_window(open_order, current_mid, gap_rate):
            continue
        side_value = str(open_order.get("side") or "").strip().lower()
        is_reduce_side_order = side_value in ({"a", "sell"} if position_size > 0 else {"b", "buy"})
        size = decimal_or_none(open_order.get("sz", open_order.get("size")))
        if is_reduce_side_order and size is not None and size > 0:
            reserved_size += size
    return max(Decimal("0"), abs(position_size) - reserved_size)


GRID_GAP_FORMULA_VERSION = 4


def fixed_grid_gap_fields(
    info: Any, account: str, asset: dict[str, Any], dex: str, mid: Decimal
) -> dict[str, Any]:
    args = Namespace(gap=None)
    gap = resolve_grid_spacing(args, info, account, asset, dex, mid)
    gap_text = decimal_to_plain(gap)
    return {
        "gap": args.resolved_grid_gap_spec[0],
        "gap_rate": gap_text,
        "effective_gap_rate": gap_text,
        "grid_gap_formula_version": GRID_GAP_FORMULA_VERSION,
        "grid_gap_anchor_mid": decimal_to_plain(mid),
    }


def lifecycle_use_fixed_fee_gap(row: dict[str, Any], ctx: dict[str, Any]) -> bool:
    """Migrate existing Grid spacing once without changing its order records."""
    if (
        row.get("grid_gap_formula_version") == GRID_GAP_FORMULA_VERSION
        or ctx["asset"].get("isDelisted") is True
    ):
        return False
    mid = ctx.get("current_mid")
    if mid is None or not mid.is_finite() or mid <= 0:
        return False
    try:
        fields = fixed_grid_gap_fields(ctx["info"], ctx["account"], ctx["asset"], ctx["dex"], mid)
    except Exception as exc:
        print(f"trail_worker: fixed gap deferred for {ctx['coin']}: {type(exc).__name__}")
        return False
    old_gap = row.get("gap_rate")
    row.update(fields)
    audit_grid_action(
        "grid_fixed_fee_gap_set",
        coin=ctx["coin"], grid_id=row.get("id"), previous_gap_rate=old_gap,
        gap_rate=row["gap_rate"], anchor=row["grid_gap_anchor_mid"],
    )
    return True


def lifecycle_p4_zero_target_reduce(
    row: dict[str, Any], ctx: dict[str, Any], cache: dict[str, Any]
) -> tuple[str, bool]:
    """Prioritize a P3 reduction or birth one only below the P4 panic-ratio gate."""
    if ctx["asset"].get("isDelisted") is True:
        return "delisted", False
    current_mid = decimal_or_none(ctx.get("current_mid")) or Decimal("0")
    position_size = decimal_or_none(ctx.get("position_size")) or Decimal("0")
    gap_rate = decimal_or_none(row.get("gap_rate")) or Decimal("0")
    projected_value = lifecycle_p4_projected_signed_value(ctx, gap_rate)
    changed = False
    projected_text = decimal_to_plain(projected_value)
    if row.get("p4_zero_target_projected_value") != projected_text:
        row["p4_zero_target_projected_value"] = projected_text
        changed = True
    if abs(projected_value) <= GRID_P4_ZERO_TARGET_MIN_NOTIONAL:
        if row.get("p4_zero_target_status") != "within_threshold":
            row["p4_zero_target_status"] = "within_threshold"
            changed = True
        return "within_threshold", changed
    if (
        position_size == 0
        or current_mid <= 0
        or projected_value == 0
        or (projected_value > 0) != (position_size > 0)
    ):
        if row.get("p4_zero_target_status") != "waiting_for_position_or_order_reconciliation":
            row["p4_zero_target_status"] = "waiting_for_position_or_order_reconciliation"
            changed = True
        audit_grid_action(
            "grid_p4_zero_target_waiting",
            coin=ctx["coin"], grid_id=row.get("id"),
            position_size=decimal_to_plain(position_size),
            projected_position_value=decimal_to_plain(projected_value),
        )
        return "waiting", changed

    available_size = lifecycle_zero_target_available_size(ctx, position_size, gap_rate)
    debt = lifecycle_p4_recent_reduction_debt(
        row, position_size, int(ctx["now"]), available_size, current_mid, gap_rate
    )
    selection_scope = "within_10_gap" if debt is not None else ""
    panic_ratio = None
    last_birth_at = lifecycle_p4_last_birth_at(row)
    cooldown_remaining = max(
        0,
        last_birth_at + GRID_P4_BIRTH_COOLDOWN_SECONDS - int(ctx["now"]),
    ) if last_birth_at else 0
    if debt is None and cooldown_remaining > 0:
        debt = lifecycle_p4_nearest_reduction_debt(
            row, position_size, available_size, current_mid
        )
        if debt is not None:
            selection_scope = "birth_cooldown_fallback"
        else:
            blocked_status = "birth_cooldown"
            if row.get("p4_zero_target_status") != blocked_status:
                row["p4_zero_target_status"] = blocked_status
                changed = True
            audit_grid_action(
                "grid_p4_birth_suppressed_cooldown",
                coin=ctx["coin"], grid_id=row.get("id"),
                last_birth_at=last_birth_at,
                cooldown_remaining_seconds=cooldown_remaining,
                projected_position_value=decimal_to_plain(projected_value),
                fallback_candidate_found=False,
            )
            return "birth_cooldown", changed
    if debt is None:
        panic_ratio = grid_panic_ratio(
            row, position_size, current_mid, decimal_or_none(ctx.get("liquidation_px"))
        )
        if panic_ratio is None or panic_ratio >= GRID_P4_BIRTH_PANIC_RATIO_LIMIT:
            debt = lifecycle_p4_nearest_reduction_debt(
                row, position_size, available_size, current_mid
            )
            if debt is not None:
                selection_scope = "nearest_p3_fallback"
            else:
                blocked_status = "birth_blocked_panic_ratio"
                if row.get("p4_zero_target_status") != blocked_status:
                    row["p4_zero_target_status"] = blocked_status
                    changed = True
                audit_grid_action(
                    "grid_p4_birth_suppressed_panic_ratio",
                    coin=ctx["coin"], grid_id=row.get("id"),
                    panic_ratio=(decimal_to_plain(panic_ratio) if panic_ratio is not None else None),
                    panic_ratio_limit=decimal_to_plain(GRID_P4_BIRTH_PANIC_RATIO_LIMIT),
                    fallback_candidate_found=False,
                    projected_position_value=decimal_to_plain(projected_value),
                )
                return "birth_blocked_panic_ratio", changed
    if debt is not None:
        economic_chain_id(row, debt)
        old_seq = debt.get("p3_queue_seq")
        new_seq = lifecycle_p4_p3_max_seq(cache, row) + 1
        debt["p3_queue_seq"] = new_seq
        if selection_scope == "birth_cooldown_fallback":
            queue_reason = "P4 新建单冷却期内，将距中间价最近的减仓债务提到队首"
        elif selection_scope == "nearest_p3_fallback":
            queue_reason = "P4 出生门槛未满足，将距中间价最近的减仓债务提到队首"
        else:
            queue_reason = "P4 将 10×基础 Gap 内的零目标减仓债务提到队首"
        lifecycle_record_p3_queue_reason(debt, queue_reason)
        cache["lifecycle_p3_next_seq"] = new_seq + 1
        changed = True
        if not bool(debt.get("reduce_only")):
            set_grid_order_reduce_only(debt, True)
            changed = True
        if not bool(debt.get("zero_target_reduce_only")):
            debt["zero_target_reduce_only"] = True
            changed = True
        if row.get("p4_zero_target_status") != "prioritized_p3_reduction":
            row["p4_zero_target_status"] = "prioritized_p3_reduction"
            changed = True
        audit_grid_action(
            "grid_p4_p3_reduction_prioritized",
            coin=ctx["coin"], grid_id=row.get("id"),
            economic_chain_id=economic_chain_id(row, debt),
            side=debt.get("side"), price=debt.get("price", debt.get("limit_px")),
            size=debt.get("size"), old_p3_queue_seq=old_seq,
            p3_queue_seq=debt.get("p3_queue_seq"),
            projected_position_value=decimal_to_plain(projected_value),
            selection_scope=selection_scope,
            distance_to_mid=decimal_to_plain(
                abs((decimal_or_none(debt.get("price", debt.get("limit_px"))) or current_mid) - current_mid)
            ),
            panic_ratio=(decimal_to_plain(panic_ratio) if panic_ratio is not None else None),
        )
        return "prioritized", changed

    reduce_side = reduce_side_for_position(position_size)
    if reduce_side is None:
        if row.get("p4_zero_target_status") != "waiting_for_position":
            row["p4_zero_target_status"] = "waiting_for_position"
            changed = True
        return "waiting", changed
    is_buy = reduce_side == "buy"
    sz_decimals = int(row.get("sz_decimals") or ctx["asset"]["szDecimals"])
    price_offset = current_mid * gap_rate * GRID_P4_ACTIVE_ORDER_GAP_MULTIPLE
    raw_price = current_mid - price_offset if is_buy else current_mid + price_offset
    price = rounded_perp_price_outward(raw_price, sz_decimals, is_buy=is_buy)
    if gap_rate <= 0 or price <= 0:
        if row.get("p4_zero_target_status") != "invalid_gap_or_price":
            row["p4_zero_target_status"] = "invalid_gap_or_price"
            changed = True
        return "invalid", changed

    side_key = "base_buy_size" if is_buy else "base_sell_size"
    legacy_size_key = "buy_size" if is_buy else "sell_size"
    base_size = decimal_or_none(row.get(side_key)) or decimal_or_none(row.get(legacy_size_key))
    if base_size is None or base_size <= 0:
        base_size = available_size
    size = min(base_size, available_size)
    step = Decimal(1).scaleb(-sz_decimals)
    size = (size / step).to_integral_value(rounding=ROUND_FLOOR) * step
    minimum = max(MIN_NOTIONAL, decimal_or_none(row.get("min_order_value")) or MIN_NOTIONAL)
    if size > 0 and size * price < minimum:
        min_size = grid_size_for_min_notional(size, price, sz_decimals, minimum)
        if min_size <= available_size:
            size = min_size
    if size <= 0 or size * price < minimum:
        if row.get("p4_zero_target_status") != "position_below_minimum_reducible_notional":
            row["p4_zero_target_status"] = "position_below_minimum_reducible_notional"
            changed = True
        audit_grid_action(
            "grid_p4_zero_target_below_minimum",
            coin=ctx["coin"], grid_id=row.get("id"),
            position_size=decimal_to_plain(position_size),
            available_size=decimal_to_plain(available_size),
            price=decimal_to_plain(price), minimum_notional=decimal_to_plain(minimum),
        )
        return "below_minimum", changed

    order = grid_order_entry(
        row, ctx["coin"], ctx["asset"], is_buy, price, True,
        size=size, gap=gap_rate, preserve_size=True,
    )
    p4_birth_at = int(ctx["now"])
    order.update({
        "grid_leg": 1,
        "status": GRID_CHAIN_DEBT_STATUS,
        "chain_debt_at": p4_birth_at,
        "created_at": p4_birth_at,
        "p4_birth_at": p4_birth_at,
        "birth_source": "p4_zero_target",
        "preserve_fill_size": True,
        "zero_target_reduce_only": True,
        "p4_projected_position_value": decimal_to_plain(projected_value),
        "grid_id": row.get("id"),
    })
    lifecycle_record_p3_queue_reason(order, "P4 检测到零目标仓位偏差并新建减仓单")
    seq = lifecycle_p4_p3_max_seq(cache, row) + 1
    order["p3_queue_seq"] = seq
    cache["lifecycle_p3_next_seq"] = seq + 1
    economic_chain_id(row, order)
    row.setdefault("levels", []).append(order)
    row["p4_last_birth_at"] = p4_birth_at
    row["p4_zero_target_status"] = "reduction_enqueued"
    audit_grid_action(
        "grid_p4_zero_target_reduction_enqueued",
        coin=ctx["coin"], grid_id=row.get("id"),
        economic_chain_id=order.get("economic_chain_id"),
        side=order.get("side"), price=order.get("price"), size=order.get("size"),
        p3_queue_seq=seq, projected_position_value=decimal_to_plain(projected_value),
        gap_rate=decimal_to_plain(gap_rate), reduce_only=True,
    )
    return "enqueued", True


def grid_reduce_only_capacity_available(
    row: dict[str, Any],
    order: dict[str, Any],
    position_size: Decimal,
    position_value: Decimal,
    *,
    withdrawable_protected_restore: bool = False,
) -> bool:
    if not bool(order.get("reduce_only", False)):
        return True
    requested_size = decimal_or_none(order.get("size")) or Decimal("0")
    if requested_size <= 0 or position_size == 0:
        return False
    available_size, reserved_size = grid_reduce_only_available_size(
        row,
        order,
        position_size,
        include_protected_reductions=withdrawable_protected_restore,
    )
    if requested_size > available_size:
        return False
    reserved_notional = Decimal("0")
    for entry in active_grid_entries(row, str(order.get("side"))):
        if entry is order:
            continue
        if not bool(entry.get("reduce_only", False)) and not (
            withdrawable_protected_restore
            and grid_order_reduces_position(entry, position_size)
        ):
            continue
        entry_price = decimal_or_none(entry.get("price", entry.get("limit_px"))) or Decimal("0")
        entry_size = decimal_or_none(entry.get("size")) or Decimal("0")
        reserved_notional += entry_size * entry_price
    if withdrawable_protected_restore:
        return True
    policy = grid_limit_policy_from_row(row)
    min_position_value = Decimal(str(row.get("min_position_value") or "0"))
    max_position_value = Decimal(str(row.get("max_position_value") or "0"))
    requested_price = decimal_or_none(order.get("price", order.get("limit_px"))) or Decimal("0")
    requested_notional = requested_size * requested_price
    if policy != "limit":
        position_matches_target = (policy == "long" and position_size > 0) or (policy == "short" and position_size < 0)
        minimum = min_position_value if position_matches_target else Decimal("0")
        return position_value - reserved_notional - requested_notional >= minimum

    lower_bound, upper_bound = grid_position_bounds(policy, min_position_value, max_position_value)
    signed_value = signed_position_value(position_size, position_value)
    if position_size < 0:
        projected_value = signed_value + reserved_notional + requested_notional
    else:
        projected_value = signed_value - reserved_notional - requested_notional
    return lower_bound <= projected_value <= upper_bound


def grid_reduce_only_available_size(
    row: dict[str, Any],
    order: dict[str, Any],
    position_size: Decimal,
    *,
    include_protected_reductions: bool = False,
) -> tuple[Decimal, Decimal]:
    """Return (unreserved_position_size, reserved_reduce_only_size)."""
    if position_size == 0:
        return Decimal("0"), Decimal("0")
    reserved_size = Decimal("0")
    for entry in active_grid_entries(row, str(order.get("side"))):
        if entry is order:
            continue
        if not bool(entry.get("reduce_only", False)) and not (
            include_protected_reductions
            and grid_order_reduces_position(entry, position_size)
        ):
            continue
        reserved_size += decimal_or_none(entry.get("size")) or Decimal("0")
    available_size = max(Decimal("0"), abs(position_size) - reserved_size)
    return available_size, reserved_size


def grid_order_reduces_position(order: dict[str, Any], position_size: Decimal) -> bool:
    side = str(order.get("side") or "")
    if side not in {"buy", "sell"} or position_size == 0:
        return False
    is_buy = bool(order.get("is_buy")) if order.get("is_buy") is not None else side == "buy"
    return not grid_order_would_add_risk(position_size, is_buy)


def withdrawable_protected_paused_restore(
    entry: dict[str, Any],
    position_size: Decimal,
    account_margin_protected: bool,
) -> bool:
    return account_margin_protected and grid_order_reduces_position(entry, position_size)


def withdrawable_protected_restore_submission_available(
    cache: dict[str, Any],
    network: str,
    account: Any,
    coin: str,
    side: str,
) -> bool:
    submitted = cache.setdefault("withdrawable_protected_restore_submissions", set())
    return (network, str(account), coin, side) not in submitted


def mark_withdrawable_protected_restore_submitted(
    cache: dict[str, Any],
    network: str,
    account: Any,
    coin: str,
    side: str,
) -> None:
    submitted = cache.setdefault("withdrawable_protected_restore_submissions", set())
    submitted.add((network, str(account), coin, side))


def pause_grid_margin_side(
    row: dict[str, Any],
    side: str,
    now: int,
    position_value: Decimal,
) -> None:
    pauses = row.setdefault("margin_pauses", {})
    pauses[side] = {
        "paused_at": now,
        "position_value": decimal_to_plain(position_value),
    }


def clear_stale_grid_margin_pauses(row: dict[str, Any], now: int) -> bool:
    pauses = row.get("margin_pauses")
    if not isinstance(pauses, dict):
        return False
    stale_sides = [
        side
        for side, pause in pauses.items()
        if not isinstance(pause, dict) or int(pause.get("paused_at") or 0) != now
    ]
    for side in stale_sides:
        pauses.pop(side, None)
    if not pauses:
        row.pop("margin_pauses", None)
    return bool(stale_sides)


def pause_grid_margin_side_entries(row: dict[str, Any], side: str, now: int, error_text: str) -> int:
    paused = 0
    for entry in row.get("levels") or []:
        if not isinstance(entry, dict) or str(entry.get("side") or "") != side:
            continue
        status = str(entry.get("status", "active"))
        has_oid = entry.get("oid") is not None
        if status == "active" and has_oid:
            continue
        if status not in {
            "active",
            "pending",
            "recovery_deferred",
            "paused_margin",
            "paused_reduce_capacity",
            GRID_REPLACEMENT_PAUSE_STATUS,
        }:
            continue
        entry["status"] = "paused_margin"
        entry["oid"] = None
        entry["last_error"] = error_text
        entry["paused_at"] = now
        paused += 1
    return paused


def find_current_position_from_state(state: dict[str, Any], coin: str) -> dict[str, Any] | None:
    for item in state.get("assetPositions", []):
        if not isinstance(item, dict):
            continue
        position = item.get("position", {})
        if not isinstance(position, dict) or not position_matches_coin(str(position.get("coin", "")), coin):
            continue
        size = decimal_or_none(position.get("szi")) or Decimal("0")
        if size != 0:
            return position
    return None


def best_bid_ask(info: Any, coin: str) -> tuple[Decimal | None, Decimal | None]:
    try:
        book = info.l2_snapshot(coin)
        log_event("grid_l2_snapshot", {"coin": coin, "book": book})
        levels = book.get("levels") if isinstance(book, dict) else None
        if not isinstance(levels, list) or len(levels) < 2:
            return None, None
        bid_level = levels[0][0] if isinstance(levels[0], list) and levels[0] else None
        ask_level = levels[1][0] if isinstance(levels[1], list) and levels[1] else None
        bid = decimal_or_none(bid_level.get("px")) if isinstance(bid_level, dict) else None
        ask = decimal_or_none(ask_level.get("px")) if isinstance(ask_level, dict) else None
        return bid, ask
    except Exception as exc:
        log_event("grid_l2_snapshot_error", {"coin": coin, "type": type(exc).__name__, "message": str(exc)})
        return None, None


def grid_reference_price(side: str, current_mid: Decimal, best_bid: Decimal | None, best_ask: Decimal | None) -> Decimal:
    if side == "buy" and best_bid is not None and best_bid > 0:
        return best_bid
    if side == "sell" and best_ask is not None and best_ask > 0:
        return best_ask
    return current_mid


def grid_recovery_price_would_cross_market(
    entry: dict[str, Any],
    current_mid: Decimal,
    best_bid: Decimal | None,
    best_ask: Decimal | None,
) -> bool:
    price = decimal_or_none(entry.get("price", entry.get("limit_px")))
    if price is None or price <= 0:
        return False
    return grid_price_would_cross_market(str(entry.get("side") or ""), price, current_mid, best_bid, best_ask)


def grid_price_would_cross_market(
    side: str,
    price: Decimal,
    current_mid: Decimal,
    best_bid: Decimal | None,
    best_ask: Decimal | None,
) -> bool:
    if side == "buy":
        reference = best_ask if best_ask is not None and best_ask > 0 else current_mid
        return price >= reference
    if side == "sell":
        reference = best_bid if best_bid is not None and best_bid > 0 else current_mid
        return price <= reference
    return False


def skip_stale_grid_recovery(
    entry: dict[str, Any],
    old_oid: int,
    now: int,
    current_mid: Decimal,
    best_bid: Decimal | None,
    best_ask: Decimal | None,
) -> bool:
    if not grid_recovery_price_would_cross_market(entry, current_mid, best_bid, best_ask):
        return False
    price = decimal_or_none(entry.get("price", entry.get("limit_px")))
    entry["status"] = "skipped_stale_recovery"
    entry["oid"] = None
    entry["stale_recovery_oid"] = old_oid
    entry["stale_recovery_at"] = now
    entry["stale_recovery_mid"] = decimal_to_plain(current_mid)
    if price is not None:
        entry["stale_recovery_price"] = decimal_to_plain(price)
    if best_bid is not None:
        entry["stale_recovery_best_bid"] = decimal_to_plain(best_bid)
    if best_ask is not None:
        entry["stale_recovery_best_ask"] = decimal_to_plain(best_ask)
    entry["last_error"] = "missing order recovery skipped because saved price would immediately match current market"
    return True


def pause_reduce_only_canceled_entry(entry: dict[str, Any], old_oid: int, now: int) -> None:
    entry["status"] = "paused_reduce_capacity"
    entry["oid"] = None
    entry["reduce_only_canceled_oid"] = old_oid
    entry["reduce_only_canceled_at"] = now
    entry["last_error"] = "exchange canceled reduce-only order; waiting for restore when reduce capacity is available"
    entry["paused_at"] = now


def defer_paused_grid_restore_if_crossing(
    entry: dict[str, Any],
    now: int,
    current_mid: Decimal,
    best_bid: Decimal | None,
    best_ask: Decimal | None,
) -> bool:
    if not grid_recovery_price_would_cross_market(entry, current_mid, best_bid, best_ask):
        return False
    price = decimal_or_none(entry.get("price", entry.get("limit_px")))
    entry["restore_deferred_at"] = now
    entry["restore_deferred_reason"] = "would_cross_market"
    entry["restore_deferred_mid"] = decimal_to_plain(current_mid)
    if price is not None:
        entry["restore_deferred_price"] = decimal_to_plain(price)
    if best_bid is not None:
        entry["restore_deferred_best_bid"] = decimal_to_plain(best_bid)
    if best_ask is not None:
        entry["restore_deferred_best_ask"] = decimal_to_plain(best_ask)
    return True


def grid_order_status_name(order_status: Any) -> str:
    if not isinstance(order_status, dict):
        return ""
    order = order_status.get("order")
    if isinstance(order, dict) and order.get("status") is not None:
        return str(order.get("status") or "")
    if order_status.get("status") is not None:
        return str(order_status.get("status") or "")
    return ""


def grid_order_status_is_cancelled(order_status: Any) -> bool:
    status_name = grid_order_status_name(order_status).strip().lower()
    return status_name.endswith(("cancel", "canceled", "cancelled"))


def grid_order_status_partial_fill_size(order_status: Any) -> Decimal | None:
    """Return exchange-confirmed filled size when a terminal order was partial."""
    if not isinstance(order_status, dict):
        return None
    status_order = order_status.get("order")
    if not isinstance(status_order, dict):
        return None
    exchange_order = status_order.get("order")
    if not isinstance(exchange_order, dict):
        exchange_order = status_order
    original_size = decimal_or_none(exchange_order.get("origSz"))
    remaining_size = decimal_or_none(exchange_order.get("sz"))
    if (
        original_size is None
        or remaining_size is None
        or original_size <= 0
        or remaining_size <= 0
        or remaining_size >= original_size
    ):
        return None
    return original_size - remaining_size


def grid_order_status_partial_remainder(
    order_status: Any,
) -> tuple[Decimal, Decimal | None] | None:
    """Return exchange-confirmed unfilled size and saved limit price."""
    if not isinstance(order_status, dict):
        return None
    status_order = order_status.get("order")
    if not isinstance(status_order, dict):
        return None
    exchange_order = status_order.get("order")
    if not isinstance(exchange_order, dict):
        exchange_order = status_order
    original_size = decimal_or_none(exchange_order.get("origSz"))
    remaining_size = decimal_or_none(exchange_order.get("sz"))
    if (
        original_size is None
        or remaining_size is None
        or original_size <= 0
        or remaining_size <= 0
        or remaining_size >= original_size
    ):
        return None
    return remaining_size, decimal_or_none(exchange_order.get("limitPx"))


def mark_pending_cancel_confirmed_cancelled(
    entry: dict[str, Any],
    old_oid: int,
    now: int,
    order_status: Any,
) -> bool:
    if str(entry.get("status")) != GRID_PENDING_CANCEL_STATUS:
        return False
    if not grid_order_status_is_cancelled(order_status):
        return False
    entry["status"] = "cancelled"
    entry["oid"] = None
    entry["cancelled_oid"] = old_oid
    entry["cancelled_at"] = now
    entry["exchange_cancel_status"] = grid_order_status_name(order_status)
    entry.pop("pending_cancel_reason", None)
    entry.pop("pending_cancel_at", None)
    entry.pop("pending_cancel_mid", None)
    entry.pop("pending_cancel_rate", None)
    return True


def mark_missing_order_confirmed_open(
    entry: dict[str, Any],
    old_oid: int,
    now: int,
    order_status: Any,
    open_orders: list[dict[str, Any]] | None,
    coin: str,
) -> bool:
    if grid_order_status_name(order_status).strip().lower() != "open":
        return False
    entry["status"] = "active"
    entry["oid"] = old_oid
    entry["confirmed_open_oid"] = old_oid
    entry["confirmed_open_at"] = now
    record_submitted_open_grid_order(open_orders, coin, entry, old_oid, now)
    return True


def grid_entry_age_seconds(entry: dict[str, Any], now: int) -> int:
    for key in ("submitted_at", "recovered_at", "filled_at", "cancelled_at", "skipped_at", "paused_at"):
        try:
            value = int(entry.get(key) or 0)
        except (TypeError, ValueError):
            value = 0
        if value > 0:
            return max(0, now - value)
    return 0


def skip_unknown_oid_grid_recovery(
    entry: dict[str, Any],
    old_oid: int,
    now: int,
    order_status: Any,
) -> bool:
    status_name = grid_order_status_name(order_status)
    if status_name != "unknownOid":
        return False
    age_seconds = grid_entry_age_seconds(entry, now)
    if age_seconds < GRID_UNKNOWN_OID_RECOVERY_MAX_AGE_SECONDS:
        return False
    entry["status"] = "skipped_unknown_oid"
    entry["oid"] = None
    entry["unknown_oid"] = old_oid
    entry["unknown_oid_at"] = now
    entry["unknown_oid_age_seconds"] = age_seconds
    entry["unknown_oid_status"] = status_name
    entry["last_error"] = "missing order recovery skipped because exchange returned unknownOid with no fill"
    return True


def find_open_order_by_oid(info: Any, account: str, dex: str, oid: int) -> dict[str, Any] | None:
    open_orders = collect_frontend_open_orders(info, account, dex)
    return next((order for order in open_orders if order.get("oid") is not None and int(order.get("oid", -1)) == oid), None)


def find_replacement_trail_order(info: Any, account: str, dex: str, row: dict[str, Any]) -> dict[str, Any] | None:
    target_trigger = Decimal(str(row["stop_px"]))
    target_size = Decimal(str(row["size"]))
    target_coin = str(row["coin"]).upper()
    target_side = str(row["side"]).upper()
    open_orders = collect_frontend_open_orders(info, account, dex)
    for order in open_orders:
        if str(order.get("coin", "")).upper() != target_coin:
            continue
        if str(order.get("side", "")).upper() != target_side:
            continue
        trigger_px = decimal_or_none(order.get("triggerPx"))
        if trigger_px is None or trigger_px != target_trigger:
            continue
        size = decimal_or_none(order.get("sz", order.get("origSz")))
        if size is not None and size != target_size:
            continue
        return order
    return None


def modify_trail_stop(
    row: dict[str, Any],
    mid_px: Decimal,
    api_cache: dict[str, Any] | None = None,
) -> tuple[dict[str, Any], bool]:
    network = str(row.get("network") or "mainnet")
    timeout = float(row.get("timeout") or 20)
    raw_coin = batch_row_raw_coin(row)
    clients = (
        build_clients(network, timeout, raw_coin)
        if api_cache is None
        else build_worker_clients(api_cache, network, timeout, raw_coin)
    )
    info, exchange, account, _signer, _role = clients
    coin, asset = resolve_perp_asset(info, batch_row_raw_coin(row))
    dex = str(row.get("dex") or "")
    oid = int(row["oid"])

    if find_open_order_by_oid(info, account, dex, oid) is None:
        replacement = find_replacement_trail_order(info, account, dex, row)
        if replacement is not None and replacement.get("oid") is not None:
            oid = int(replacement["oid"])
            row["oid"] = oid
            row["note"] = "recovered replacement oid after modify"
            row["updated_at"] = int(time.time())
        else:
            row["status"] = "done"
            row["done_at"] = int(time.time())
            row["note"] = "order is no longer open"
            return row, True

    if find_open_order_by_oid(info, account, dex, oid) is None:
        row["status"] = "done"
        row["done_at"] = int(time.time())
        row["note"] = "order is no longer open"
        return row, True

    is_buy = bool(row["is_buy"])
    sz_decimals = int(row.get("sz_decimals") or asset["szDecimals"])
    best_px = Decimal(str(row["best_px"]))
    old_stop_px = Decimal(str(row["stop_px"]))
    distance = Decimal(str(row["trail_distance"]))

    if is_buy:
        best_px = min(best_px, mid_px)
    else:
        best_px = max(best_px, mid_px)

    new_stop_px = trail_stop_price(best_px, distance, is_buy, sz_decimals)
    should_modify = new_stop_px < old_stop_px if is_buy else new_stop_px > old_stop_px
    row["best_px"] = decimal_to_plain(best_px)
    row["last_mid_px"] = decimal_to_plain(mid_px)
    row["checked_at"] = int(time.time())
    if not should_modify:
        return row, True

    plan = build_trigger_order_plan(
        coin,
        is_buy,
        Decimal(str(row["amount"])),
        asset,
        exchange,
        Decimal(str(row.get("slippage") or DEFAULT_SLIPPAGE)),
        "trail-stop",
        rounded_perp_price(new_stop_px, sz_decimals),
        None,
        bool(row.get("reduce_only", True)),
        tpsl="sl",
        size=Decimal(str(row["size"])),
    )
    result = exchange.modify_order(
        oid,
        coin,
        is_buy,
        float(plan["size"]),
        float(plan["limit_px"]),
        plan["order_type"],
        reduce_only=bool(row.get("reduce_only", True)),
    )
    log_event("trail_modify_order", {"id": row.get("id"), "oid": oid, "stop_px": decimal_to_plain(new_stop_px), "result": result})
    if result.get("status") != "ok":
        if is_temporary_action_limit_text(str(result)):
            row["status"] = "active"
            row["last_error"] = str(result)
            row["note"] = "temporary action/rate limit; retrying"
            row["updated_at"] = int(time.time())
            return row, True
        row["status"] = "error"
        row["error"] = str(result)
        row["updated_at"] = int(time.time())
        return row, True

    statuses = result.get("response", {}).get("data", {}).get("statuses", [])
    status_errors = [str(status["error"]) for status in statuses if isinstance(status, dict) and status.get("error")]
    if status_errors:
        if all(is_temporary_action_limit_text(error) for error in status_errors):
            row["status"] = "active"
            row["last_error"] = str(statuses)
            row["note"] = "temporary action/rate limit; retrying"
            row["updated_at"] = int(time.time())
            return row, True
        row["status"] = "error"
        row["error"] = str(statuses)
        row["updated_at"] = int(time.time())
        return row, True

    row["stop_px"] = decimal_to_plain(new_stop_px)
    row["updated_at"] = int(time.time())
    row["plan"] = plan
    for status in statuses:
        if isinstance(status, dict) and "resting" in status and status["resting"].get("oid") is not None:
            row["oid"] = int(status["resting"]["oid"])
            break
        if isinstance(status, dict) and "filled" in status and status["filled"].get("oid") is not None:
            row["oid"] = int(status["filled"]["oid"])
            break
    return row, True


def open_order_oids(info: Any, account: str, dex: str, coin: str, open_orders: list[dict[str, Any]] | None = None) -> set[int]:
    oids: set[int] = set()
    for order in open_orders if open_orders is not None else collect_frontend_open_orders(info, account, dex):
        if not fill_matches_coin(str(order.get("coin", "")), coin):
            continue
        try:
            oids.add(int(order["oid"]))
        except (KeyError, TypeError, ValueError):
            continue
    return oids


def recent_fills_by_oid(
    info: Any,
    account: str,
    coin: str,
    start_ms: int,
    end_ms: int,
    fills: list[dict[str, Any]] | None = None,
) -> dict[int, dict[str, Any]]:
    if fills is None:
        fills = info.user_fills_by_time(account, start_ms, end_ms)
        log_event("grid_user_fills_by_time", {"coin": coin, "start_ms": start_ms, "end_ms": end_ms, "count": len(fills)})
    from simple_hyper.p2_events import aggregate_fills

    grouped: dict[int, list[dict[str, Any]]] = {}
    for fill in fills:
        if not isinstance(fill, dict) or not fill_matches_coin(str(fill.get("coin", "")), coin):
            continue
        try:
            oid = int(fill["oid"])
            fill_time = int(fill.get("time") or 0)
        except (KeyError, TypeError, ValueError):
            continue
        if fill_time < start_ms or fill_time > end_ms:
            continue
        grouped.setdefault(oid, []).append(fill)
    return {oid: merged for oid, items in grouped.items()
            if (merged := aggregate_fills(items)) is not None}


class P2SubmissionUncertain(RuntimeError):
    """A P2 order may have reached the exchange. Reconcile before retrying."""


def submit_grid_child_order(
    exchange: Any,
    coin: str,
    order: dict[str, Any],
    cache: dict[str, Any] | None = None,
    *,
    consume_p1_budget: bool = False,
    increment_iteration: bool = False,
) -> tuple[int | None, str, dict[str, Any] | None]:
    plan = order.get("plan")
    if not isinstance(plan, dict):
        raise ValueError("grid child order is missing its saved plan")
    reserve_grid_exchange_actions(cache, consume_p1_budget=consume_p1_budget)
    if increment_iteration:
        order["iteration"] = lifecycle_iteration(order) + 1
        for allocation in order.get("p8_chain_allocations") or []:
            if isinstance(allocation, dict):
                try:
                    allocation["iteration"] = max(0, int(allocation.get("iteration") or 0)) + 1
                except (TypeError, ValueError):
                    allocation["iteration"] = 1
    source = (cache or {}).get("p2_submission_source")
    cloid = None
    if isinstance(source, dict):
        cloid = Cloid.from_int(uuid.uuid4().int)
        source["p2_replacement_intent"] = {
            "cloid": str(cloid), "created_at": int(time.time()), "child": deepcopy(order),
        }
        persist_lifecycle_intent(cache)
    kwargs = {"reduce_only": bool(plan.get("reduce_only", False))}
    if cloid is not None:
        kwargs["cloid"] = cloid
    try:
        result = exchange.order(
            coin, bool(plan["is_buy"]), float(plan["size"]),
            float(plan["limit_px"]), plan["order_type"], **kwargs,
        )
    except Exception as exc:
        if cloid is not None:
            raise P2SubmissionUncertain(f"P2 submission requires reconciliation: {cloid}") from exc
        raise
    audit_grid_action(
        "grid_order_submit",
        coin=coin,
        side="buy" if plan["is_buy"] else "sell",
        price=decimal_to_plain(plan["limit_px"]),
        size=decimal_to_plain(plan["size"]),
        reduce_only=bool(plan.get("reduce_only", False)),
        replacement=bool(order.get("replacement_order")),
        phase=order.get("audit_phase"),
        deficit=order.get("audit_deficit"),
        economic_chain_id=order.get("economic_chain_id") or order.get("birth_intent_cloid"),
        grid_id=order.get("grid_id"),
        birth_source=order.get("birth_source"),
        birth_slot=order.get("birth_slot"),
        grid_leg=order.get("grid_leg"),
        iteration=order.get("iteration"),
        source_oid=order.get("source_oid"),
        p9_source_oid=order.get("p9_source_oid"),
        p3_queue_seq=order.get("p3_queue_seq"),
        p8_bundle_id=order.get("p8_bundle_id"),
        p8_chain_allocations=(
            order.get("p8_chain_allocations")
            if isinstance(order.get("p8_chain_allocations"), list)
            else None
        ),
        **{
            key: order[key]
            for key in (
                "p2_replacement_base_gap_rate",
                "p2_replacement_effective_gap_rate",
                "p2_replacement_gap_multiplier",
                "p2_replacement_position_value_at_creation",
                "p2_replacement_unified_leverage",
                "p2_replacement_account_leverage_multiplier",
                "p2_replacement_account_leverage_source",
            )
            if key in order
        },
        result=result,
    )
    log_event("grid_child_order", {"side": "buy" if plan["is_buy"] else "sell", "result": result})
    if result.get("status") != "ok":
        if cloid is not None:
            raise P2SubmissionUncertain(f"P2 submission requires reconciliation: {cloid}")
        if is_post_only_reject_text(str(result)):
            raise GridPostOnlyRejected(str(result))
        raise RuntimeError(f"Failed to submit grid child order: {result}")
    statuses = result.get("response", {}).get("data", {}).get("statuses", [])
    for status in statuses:
        if not isinstance(status, dict):
            continue
        if status.get("error"):
            if cloid is not None:
                source.pop("p2_replacement_intent", None)
                persist_lifecycle_intent(cache)
            if is_post_only_reject_text(str(status["error"])):
                raise GridPostOnlyRejected(str(status["error"]))
            raise RuntimeError(f"Failed to submit grid child order: {status['error']}")
        if isinstance(status.get("resting"), dict):
            oid = int(status["resting"]["oid"])
            if cloid is not None and oid <= 0:
                raise P2SubmissionUncertain("P2 submission requires reconciliation")
            return oid, "active", status
        if isinstance(status.get("filled"), dict):
            oid = int(status["filled"].get("oid", 0))
            if cloid is not None and oid <= 0:
                raise P2SubmissionUncertain("P2 submission requires reconciliation")
            return oid, "filled", status
    if cloid is not None:
        raise P2SubmissionUncertain(f"P2 submission requires reconciliation: {cloid}")
    raise RuntimeError(f"Grid child order response did not include an order id: {result}")


def matching_open_grid_order(
    open_orders: list[dict[str, Any]] | None,
    coin: str,
    order: dict[str, Any],
    row: dict[str, Any],
) -> dict[str, Any] | None:
    if not open_orders:
        return None
    plan = order.get("plan")
    if not isinstance(plan, dict):
        return None
    desired_side = "B" if bool(plan.get("is_buy")) else "A"
    desired_price = decimal_or_none(plan.get("limit_px"))
    desired_size = decimal_or_none(plan.get("size"))
    desired_reduce_only = bool(plan.get("reduce_only", False))
    if desired_price is None or desired_size is None:
        return None
    tracked_oids = grid_batch_open_oids(row)
    try:
        current_oid = int(order.get("oid") or 0)
    except (TypeError, ValueError):
        current_oid = 0
    if current_oid:
        tracked_oids.discard(current_oid)
    for open_order in open_orders:
        if not isinstance(open_order, dict):
            continue
        if not position_matches_coin(str(open_order.get("coin", "")), coin):
            continue
        if str(open_order.get("side") or "") != desired_side:
            continue
        oid = open_order.get("oid")
        try:
            oid_int = int(oid)
        except (TypeError, ValueError):
            continue
        if oid_int in tracked_oids:
            continue
        open_price = decimal_or_none(open_order.get("limitPx"))
        open_size = decimal_or_none(open_order.get("sz"))
        if open_price != desired_price or open_size != desired_size:
            continue
        if bool(open_order.get("reduceOnly", False)) != desired_reduce_only:
            continue
        return open_order
    return None


def adopt_matching_open_grid_order(
    open_orders: list[dict[str, Any]] | None,
    coin: str,
    order: dict[str, Any],
    now: int,
    row: dict[str, Any],
) -> bool:
    open_order = matching_open_grid_order(open_orders, coin, order, row)
    if open_order is None:
        return False
    oid = int(open_order["oid"])
    order["oid"] = oid
    order["status"] = "active"
    order["submitted_at"] = now
    order["adopted_open_order_at"] = now
    order["last_submit_status"] = {
        "adopted_open_order": {
            "oid": oid,
            "limitPx": open_order.get("limitPx"),
            "sz": open_order.get("sz"),
            "side": open_order.get("side"),
            "timestamp": open_order.get("timestamp"),
        }
    }
    log_event(
        "grid_child_order_adopted",
        {
            "coin": coin,
            "side": order.get("side"),
            "oid": oid,
            "price": order.get("price", order.get("limit_px")),
            "size": order.get("size"),
        },
    )
    return True


def record_submitted_open_grid_order(
    open_orders: list[dict[str, Any]] | None,
    coin: str,
    order: dict[str, Any],
    oid: int | None,
    now: int,
) -> None:
    if open_orders is None or oid is None or oid <= 0:
        return
    plan = order.get("plan")
    if not isinstance(plan, dict):
        return
    open_orders.append(
        {
            "coin": coin,
            "side": "B" if bool(plan.get("is_buy")) else "A",
            "limitPx": str(plan.get("limit_px")),
            "sz": str(plan.get("size")),
            "oid": oid,
            "timestamp": now * 1000,
            "reduceOnly": bool(plan.get("reduce_only", False)),
        }
    )


def ensure_grid_order_min_notional(row: dict[str, Any], asset: dict[str, Any], order: dict[str, Any]) -> None:
    if bool(order.get("replace_never_cancel")):
        return
    plan = order.get("plan")
    if not isinstance(plan, dict):
        return
    price = decimal_or_none(order.get("price", order.get("limit_px"))) or decimal_or_none(plan.get("limit_px"))
    size = decimal_or_none(order.get("size")) or decimal_or_none(plan.get("size"))
    if price is None or price <= 0 or size is None or size <= 0:
        return
    min_notional = Decimal(str(row.get("min_order_value") or "10"))
    next_size = grid_size_for_min_notional(size, price, int(asset["szDecimals"]), min_notional)
    if next_size <= size:
        return
    order["size"] = decimal_to_plain(next_size)
    plan["size"] = next_size
    notional = next_size * Decimal(str(plan.get("limit_px", price)))
    plan["notional"] = notional
    plan["target_notional"] = notional
    plan["worst_notional"] = notional
    order["resized_min_notional_at"] = int(time.time())
    order["resized_min_notional_from"] = decimal_to_plain(size)


def bump_grid_order_size_one_step(asset: dict[str, Any], order: dict[str, Any]) -> None:
    if bool(order.get("replace_never_cancel")):
        return
    plan = order.get("plan")
    if not isinstance(plan, dict):
        return
    size = decimal_or_none(order.get("size")) or decimal_or_none(plan.get("size"))
    if size is None or size <= 0:
        return
    step = Decimal(1).scaleb(-int(asset["szDecimals"]))
    next_size = size + step
    order["size"] = decimal_to_plain(next_size)
    plan["size"] = next_size
    price = Decimal(str(plan.get("limit_px", order.get("price", order.get("limit_px", "0")))))
    notional = next_size * price
    plan["notional"] = notional
    plan["target_notional"] = notional
    plan["worst_notional"] = notional
    order["resized_min_retry_from"] = decimal_to_plain(size)


def refresh_grid_order_reduce_only(order: dict[str, Any], position_size: Decimal, policy: str) -> None:
    if bool(order.get("limit_chase_replacement")):
        set_grid_order_reduce_only(order, False)
        return
    reduce_only = grid_order_should_reduce_only(position_size, bool(order.get("is_buy")), policy)
    order["reduce_only"] = reduce_only
    plan = order.get("plan")
    if isinstance(plan, dict):
        plan["reduce_only"] = reduce_only


def set_grid_order_reduce_only(order: dict[str, Any], reduce_only: bool) -> None:
    order["reduce_only"] = reduce_only
    plan = order.get("plan")
    if isinstance(plan, dict):
        plan["reduce_only"] = reduce_only


def grid_reduce_only_canceled_restore_without_reduce_only(order: dict[str, Any]) -> bool:
    return str(order.get("status")) == "paused_reduce_capacity" and order.get("reduce_only_canceled_oid") is not None


def pause_refresh_reduce_only_replacement(entry: dict[str, Any], now: int) -> bool:
    if str(entry.get("status")) != "refresh_reduce_only" or not bool(entry.get("replacement_order")):
        return False
    entry["status"] = GRID_REPLACEMENT_PAUSE_STATUS
    entry["oid"] = None
    entry["replacement_order"] = True
    entry["replacement_pause_reason"] = "refresh_reduce_only"
    entry["refresh_reduce_only_paused_at"] = now
    entry.setdefault("paused_at", now)
    set_grid_order_reduce_only(entry, False)
    return True


def set_grid_order_tif(order: dict[str, Any], tif: str) -> None:
    plan = order.get("plan")
    if not isinstance(plan, dict):
        return
    plan["order_type"] = {"limit": {"tif": tif}}


def refresh_grid_order_tif(order: dict[str, Any]) -> None:
    permanent_replacement = bool(order.get("limit_chase_replacement"))
    set_grid_order_tif(order, "Gtc" if permanent_replacement else "Alo")


def set_grid_order_size_exact(order: dict[str, Any], size: Decimal) -> None:
    size_text = decimal_to_plain(size)
    order["size"] = size_text
    plan = order.get("plan")
    if not isinstance(plan, dict):
        return
    plan["size"] = size
    price = decimal_or_none(plan.get("limit_px")) or decimal_or_none(order.get("price")) or Decimal("0")
    notional = size * price
    plan["notional"] = notional
    plan["target_notional"] = notional
    plan["worst_notional"] = notional


def set_grid_order_price(order: dict[str, Any], price: Decimal) -> None:
    price_text = decimal_to_plain(price)
    order["limit_px"] = price_text
    order["price"] = price_text
    plan = order.get("plan")
    if not isinstance(plan, dict):
        return
    plan["limit_px"] = price
    plan["reference_price"] = price
    plan["min_value_price"] = price
    size = decimal_or_none(plan.get("size")) or decimal_or_none(order.get("size")) or Decimal("0")
    notional = size * price
    plan["notional"] = notional
    plan["target_notional"] = notional
    plan["worst_notional"] = notional


def p2_replacement_dynamic_gap(order: dict[str, Any] | None) -> Decimal | None:
    if not isinstance(order, dict):
        return None
    gap = decimal_or_none(order.get("p2_replacement_effective_gap_rate"))
    multiplier = decimal_or_none(order.get("p2_replacement_gap_multiplier"))
    if gap is None or gap <= 0 or multiplier is None or multiplier <= 1:
        return None
    return gap


def next_outward_grid_price(row: dict[str, Any], asset: dict[str, Any], order: dict[str, Any]) -> Decimal | None:
    price = decimal_or_none(order.get("price", order.get("limit_px")))
    if price is None or price <= 0:
        return None
    plan = order.get("plan")
    p2_gap = p2_replacement_dynamic_gap(order)
    if p2_gap is not None:
        gap = p2_gap
    elif row.get("grid_gap_formula_version") == GRID_GAP_FORMULA_VERSION:
        gap = decimal_or_none(row.get("gap_rate"))
    else:
        gap = decimal_or_none(plan.get("grid_gap")) if isinstance(plan, dict) else None
    if gap is None or gap <= 0:
        gap = Decimal(str(row["gap_rate"]))
    is_buy = bool(order.get("is_buy"))
    multiplier = Decimal("1") - gap if is_buy else Decimal("1") + gap
    return rounded_perp_price_outward(
        price * multiplier,
        int(row.get("sz_decimals") or asset["szDecimals"]),
        is_buy=is_buy,
    )


def paused_only_grid_price_blocker(
    row: dict[str, Any],
    order: dict[str, Any],
) -> dict[str, Any] | None:
    """Return the nearest paused-only spacing blocker for a fresh replacement."""
    if not bool(order.get("replacement_order")):
        return None
    side = str(order.get("side") or "")
    price = decimal_or_none(order.get("price", order.get("limit_px")))
    if not side or price is None or price <= 0:
        return None
    gap = p2_replacement_dynamic_gap(order) or Decimal(str(row["gap_rate"]))
    threshold = price * gap * GRID_ALO_SPACING_MULTIPLIER
    blockers = [
        entry
        for entry in grid_price_occupancy_entries(row, side)
        if entry is not order
        and (existing := decimal_or_none(entry.get("price", entry.get("limit_px")))) is not None
        and existing > 0
        and abs(existing - price) <= threshold
    ]
    if not blockers or any(str(entry.get("status") or "") not in GRID_PAUSED_STATUSES for entry in blockers):
        return None
    return min(
        blockers,
        key=lambda entry: abs(
            (decimal_or_none(entry.get("price", entry.get("limit_px"))) or Decimal("0")) - price
        ),
    )


def defer_fresh_replacement_behind_paused(
    row: dict[str, Any],
    asset: dict[str, Any],
    order: dict[str, Any],
    now: int,
    *,
    max_attempts: int = GRID_ALO_PRICE_ATTEMPT_LIMIT,
) -> bool:
    """Restore the paused blocker next and keep the fresh replacement as an outward paused marker."""
    blocker = paused_only_grid_price_blocker(row, order)
    if blocker is None:
        return False
    blocker_price = decimal_or_none(blocker.get("price", blocker.get("limit_px")))
    original_price = decimal_or_none(order.get("price", order.get("limit_px")))
    if blocker_price is None or blocker_price <= 0 or original_price is None or original_price <= 0:
        return False
    set_grid_order_price(order, blocker_price)
    for _attempt in range(max_attempts):
        candidate = next_outward_grid_price(row, asset, order)
        if candidate is None or candidate <= 0:
            set_grid_order_price(order, original_price)
            return False
        set_grid_order_price(order, candidate)
        if not active_price_too_close(
            row,
            str(order.get("side") or ""),
            candidate,
            exclude=order,
            spacing_multiplier=GRID_ALO_SPACING_MULTIPLIER,
        ):
            break
    else:
        set_grid_order_price(order, original_price)
        return False
    blocker["fresh_replacement_restore_target_at"] = now
    blocker["fresh_replacement_restore_target_price"] = decimal_to_plain(blocker_price)
    prioritize_grid_entry_for_restore(row.setdefault("levels", []), blocker)
    order["fresh_replacement_deferred_at"] = now
    order["fresh_replacement_deferred_behind_price"] = decimal_to_plain(blocker_price)
    preserve_replacement_order(
        row.setdefault("levels", []),
        order,
        now,
        "paused_occupancy_yield",
    )
    return True


def grid_order_target_gap(row: dict[str, Any], side: str, order: dict[str, Any] | None = None) -> Decimal:
    plan = order.get("plan") if isinstance(order, dict) else None
    gap = decimal_or_none(plan.get("grid_gap")) if isinstance(plan, dict) else None
    if gap is not None and gap > 0:
        return gap
    gap_key = "topup_buy_gap" if side == "buy" else "topup_sell_gap"
    gap = decimal_or_none(row.get(gap_key))
    if gap is not None and gap > 0:
        return gap
    return Decimal(str(row["gap_rate"]))


def grid_insert_price_between_active_gap(
    row: dict[str, Any],
    asset: dict[str, Any],
    order: dict[str, Any],
    *,
    target_gap: Decimal | None = None,
    respect_order_boundary: bool = True,
    boundary_price: Decimal | None = None,
) -> Decimal | None:
    side = str(order.get("side") or "")
    price = decimal_or_none(order.get("price", order.get("limit_px")))
    if not side or price is None or price <= 0:
        return None
    prices = {
        existing
        for entry in grid_price_occupancy_entries(row, side)
        if entry is not order
        if (existing := decimal_or_none(entry.get("price", entry.get("limit_px")))) is not None and existing > 0
    }
    if boundary_price is not None and boundary_price > 0:
        prices.add(boundary_price)
    prices = sorted(prices)
    if len(prices) < 2:
        return None
    gap_rate = target_gap if target_gap is not None and target_gap > 0 else grid_order_target_gap(row, side, order)
    sz_decimals = int(row.get("sz_decimals") or asset["szDecimals"])
    candidates: list[Decimal] = []
    for lower, upper in zip(prices, prices[1:]):
        midpoint = rounded_perp_price((lower + upper) / Decimal("2"), sz_decimals)
        if midpoint <= 0:
            continue
        if (upper - lower) <= midpoint * gap_rate * Decimal("1.95"):
            continue
        if respect_order_boundary:
            if side == "buy" and midpoint > price:
                continue
            if side == "sell" and midpoint < price:
                continue
        if active_price_too_close(row, side, midpoint, exclude=order, spacing_multiplier=GRID_ALO_SPACING_MULTIPLIER):
            continue
        candidates.append(midpoint)
    if not candidates:
        return None
    return max(candidates) if side == "buy" else min(candidates)


def move_grid_order_away_from_active(
    row: dict[str, Any],
    asset: dict[str, Any],
    order: dict[str, Any],
    *,
    max_attempts: int = GRID_ALO_PRICE_ATTEMPT_LIMIT,
) -> bool:
    side = str(order.get("side") or "")
    if not side:
        return False
    price = decimal_or_none(order.get("price", order.get("limit_px")))
    if price is not None and paused_only_grid_price_blocker(row, order) is not None:
        return True
    for _attempt in range(max_attempts):
        price = decimal_or_none(order.get("price", order.get("limit_px")))
        if price is None or price <= 0:
            return False
        if paused_only_grid_price_blocker(row, order) is not None:
            return True
        if not active_price_too_close(row, side, price, exclude=order, spacing_multiplier=GRID_ALO_SPACING_MULTIPLIER):
            return True
        next_price = grid_insert_price_between_active_gap(row, asset, order)
        if next_price is None or next_price <= 0 or next_price == price:
            next_price = next_outward_grid_price(row, asset, order)
        if next_price is None or next_price <= 0 or next_price == price:
            return False
        set_grid_order_price(order, next_price)
    return False


def advance_grid_order_away_from_active(row: dict[str, Any], asset: dict[str, Any], order: dict[str, Any]) -> bool:
    side = str(order.get("side") or "")
    price = decimal_or_none(order.get("price", order.get("limit_px")))
    if not side or price is None or price <= 0:
        return False
    if active_price_too_close(row, side, price, exclude=order, spacing_multiplier=GRID_ALO_SPACING_MULTIPLIER):
        next_price = grid_insert_price_between_active_gap(row, asset, order)
        if next_price is None or next_price <= 0 or next_price == price:
            next_price = next_outward_grid_price(row, asset, order)
    else:
        next_price = next_outward_grid_price(row, asset, order)
        if next_price is None or next_price <= 0 or next_price == price:
            next_price = grid_insert_price_between_active_gap(row, asset, order)
    if next_price is None or next_price <= 0 or next_price == price:
        return False
    set_grid_order_price(order, next_price)
    return move_grid_order_away_from_active(row, asset, order)


def ensure_grid_base_sizes(row: dict[str, Any]) -> bool:
    changed = False
    for side in ("buy", "sell"):
        base_key = f"base_{side}_size"
        legacy_key = f"{side}_size"
        if decimal_or_none(row.get(base_key)) is not None:
            continue
        legacy_size = decimal_or_none(row.get(legacy_key))
        if legacy_size is None or legacy_size <= 0:
            sizes = [
                decimal_or_none(entry.get("size"))
                for entry in row.get("levels") or []
                if isinstance(entry, dict) and str(entry.get("side") or "") == side
            ]
            sizes = [size for size in sizes if size is not None and size > 0]
            legacy_size = sizes[-1] if sizes else None
        if legacy_size is None or legacy_size <= 0:
            continue
        row[base_key] = decimal_to_plain(legacy_size)
        if decimal_or_none(row.get(legacy_key)) is None:
            row[legacy_key] = decimal_to_plain(legacy_size)
        changed = True
    return changed


def grid_order_entry(
    row: dict[str, Any],
    coin: str,
    asset: dict[str, Any],
    is_buy: bool,
    price: Decimal,
    reduce_only: bool,
    size: Decimal | None = None,
    gap: Decimal | None = None,
    preserve_size: bool = False,
) -> dict[str, Any]:
    ensure_grid_base_sizes(row)
    size_key = "base_buy_size" if is_buy else "base_sell_size"
    if size is None:
        size = Decimal(str(row.get(size_key) or row.get("buy_size" if is_buy else "sell_size") or "0"))
    if size <= 0:
        raise ValueError(f"grid row is missing {size_key}")
    min_notional = Decimal(str(row.get("min_order_value") or "10"))
    if not preserve_size:
        size = grid_size_for_min_notional(size, price, int(asset["szDecimals"]), min_notional)
    side = "buy" if is_buy else "sell"
    plan = build_grid_limit_order_plan(coin, is_buy, size, price, asset, reduce_only, side)
    plan["grid_gap"] = gap if gap is not None else Decimal(str(row["gap_rate"]))
    return {
        "side": side,
        "status": "pending",
        "oid": None,
        "is_buy": is_buy,
        "limit_px": decimal_to_plain(Decimal(str(plan["limit_px"]))),
        "price": decimal_to_plain(Decimal(str(plan["limit_px"]))),
        "size": decimal_to_plain(size),
        "mode": "grid-limit",
        "reduce_only": reduce_only,
        "plan": plan,
    }


def replacement_order_from_fill(
    row: dict[str, Any],
    coin: str,
    asset: dict[str, Any],
    submitted_limit_px: Decimal,
    filled_is_buy: bool,
    position_size: Decimal,
    position_value: Decimal,
    max_position_value: Decimal,
    policy: str,
    unified_leverage: Decimal | None = None,
) -> dict[str, Any] | None:
    base_gap = Decimal(str(row["gap_rate"]))
    sz_decimals = int(row.get("sz_decimals") or asset["szDecimals"])
    if submitted_limit_px <= 0:
        return None
    next_is_buy = not filled_is_buy
    position_value_abs = abs(position_value)
    gap_multiplier = Decimal("1")
    account_factor = Decimal("1")
    dynamic_gap_applied = (
        position_value_abs > Decimal("10")
        and grid_order_would_add_risk(position_size, next_is_buy)
    )
    if dynamic_gap_applied:
        gap_multiplier = p2_dynamic_gap_multiplier(
            position_value_abs, unified_leverage or Decimal("1")
        )
        if unified_leverage is not None:
            account_factor = max(Decimal("1"), Decimal("0.62") * unified_leverage)
    gap = base_gap * gap_multiplier
    if gap <= 0 or (next_is_buy and gap >= Decimal("1")):
        return None
    multiplier = Decimal("1") - gap if next_is_buy else Decimal("1") + gap
    next_px = rounded_perp_price_outward(submitted_limit_px * multiplier, sz_decimals, is_buy=next_is_buy)
    reduce_only = grid_order_should_reduce_only(position_size, next_is_buy, policy)
    order = grid_order_entry(row, coin, asset, next_is_buy, next_px, reduce_only, gap=gap)
    order["replacement_order"] = True
    order["p2_replacement_base_gap_rate"] = decimal_to_plain(base_gap)
    order["p2_replacement_effective_gap_rate"] = decimal_to_plain(gap)
    order["p2_replacement_gap_multiplier"] = decimal_to_plain(gap_multiplier)
    order["p2_replacement_position_value_at_creation"] = decimal_to_plain(position_value_abs)
    if dynamic_gap_applied:
        order["p2_replacement_account_leverage_multiplier"] = decimal_to_plain(account_factor)
        order["p2_replacement_account_leverage_source"] = (
            "account_snapshot" if unified_leverage is not None else "fallback_unavailable"
        )
        if unified_leverage is not None:
            order["p2_replacement_unified_leverage"] = decimal_to_plain(unified_leverage)
    return order


def panic_reversal_order_from_reduce(
    row: dict[str, Any],
    coin: str,
    asset: dict[str, Any],
    reduce_fill_price: Decimal,
    reduced_is_buy: bool,
    reduced_size: Decimal,
    position_size_after: Decimal,
    policy: str,
    anchor_source: str = "market_fill",
    *,
    position_value_after: Decimal | None = None,
) -> dict[str, Any] | None:
    """Build the first opposite ALO one dynamic gap from the panic fill."""
    base_gap = Decimal(str(row["gap_rate"]))
    if reduce_fill_price <= 0 or base_gap <= 0 or reduced_size <= 0:
        return None
    next_is_buy = not reduced_is_buy
    post_reduce_value = decimal_or_none(position_value_after)
    if post_reduce_value is None:
        post_reduce_value = Decimal("0")
    post_reduce_value = abs(post_reduce_value)
    gap_multiplier = Decimal("1")
    if (
        post_reduce_value > Decimal("10")
        and grid_order_would_add_risk(position_size_after, next_is_buy)
    ):
        gap_multiplier = Decimal(str(math.log(float(post_reduce_value))))
    gap = base_gap * gap_multiplier
    if gap <= 0 or (next_is_buy and gap >= Decimal("1")):
        return None
    sz_decimals = int(row.get("sz_decimals") or asset["szDecimals"])
    multiplier = Decimal("1") - gap if next_is_buy else Decimal("1") + gap
    next_px = rounded_perp_price_outward(reduce_fill_price * multiplier, sz_decimals, is_buy=next_is_buy)
    if next_px <= 0:
        return None
    reduce_only = grid_order_should_reduce_only(position_size_after, next_is_buy, policy)
    order = grid_order_entry(
        row,
        coin,
        asset,
        next_is_buy,
        next_px,
        reduce_only,
        size=reduced_size,
        gap=gap,
        preserve_size=True,
    )
    order["replacement_order"] = True
    order["panic_reversal_order"] = True
    order["replace_never_cancel"] = True
    order["grid_leg"] = 1
    order["birth_source"] = "panic"
    order["p2_replacement_base_gap_rate"] = decimal_to_plain(base_gap)
    order["p2_replacement_effective_gap_rate"] = decimal_to_plain(gap)
    order["p2_replacement_gap_multiplier"] = decimal_to_plain(gap_multiplier)
    order["p2_replacement_position_value_at_creation"] = decimal_to_plain(post_reduce_value)
    plan = order.get("plan")
    if isinstance(plan, dict):
        plan["label"] = "grid-panic-reversal"
        plan["panic_reversal_base_gap_rate"] = base_gap
        plan["panic_reversal_effective_gap_rate"] = gap
        plan["panic_reversal_gap_multiplier"] = gap_multiplier
        plan["panic_reversal_position_value_after_reduce"] = post_reduce_value
        plan["panic_reversal_anchor_price"] = reduce_fill_price
        plan["panic_reversal_anchor_source"] = anchor_source
        plan["order_type"] = {"limit": {"tif": "Alo"}}
    return order


def build_grid_limit_chase_market_order(
    exchange: Any,
    row: dict[str, Any],
    coin: str,
    asset: dict[str, Any],
    current_mid: Decimal,
    is_buy: bool,
    max_size: Decimal | None = None,
    target_size: Decimal | None = None,
    allow_dust_position_flip: bool = False,
) -> dict[str, Any] | None:
    if current_mid <= 0:
        return None
    size_key = "base_buy_size" if is_buy else "base_sell_size"
    size = decimal_or_none(row.get(size_key))
    if size is None or size <= 0:
        return None
    sz_decimals = int(row.get("sz_decimals") or asset["szDecimals"])
    step = Decimal(1).scaleb(-sz_decimals)
    base_size = (size / step).to_integral_value(rounding=ROUND_FLOOR) * step
    if base_size <= 0:
        return None
    row_min_notional = decimal_or_none(row.get("min_order_value")) or MIN_NOTIONAL
    exchange_min_notional = max(MIN_NOTIONAL, row_min_notional)
    min_notional = exchange_min_notional * GRID_LIMIT_CHASE_MIN_NOTIONAL_MULTIPLIER
    base_size = grid_size_for_min_notional(base_size, current_mid, sz_decimals, min_notional)
    size = base_size * Decimal("2")
    if target_size is not None and target_size > 0:
        size = max(size, target_size)
    if max_size is not None:
        size = min(size, max(Decimal("0"), max_size))
    size = (size / step).to_integral_value(rounding=ROUND_FLOOR) * step
    if size <= 0:
        return None
    # P4 is normally reduce-only and may be capped by the position itself. In
    # that case a small position can be below the buffered target while still
    # being valid for the exchange. Keep the buffer for normal sizing, but do
    # not strand a position between the real exchange floor and that buffer.
    # A position below the real exchange floor cannot be closed with a normal
    # reduce-only order. The narrowly-scoped dust path instead raises the IOC
    # to the smallest exchange-valid size, intentionally crossing zero by the
    # smallest size-precision increment; the actual fill remains the source of
    # the normal replacement order.
    dust_position_flip = False
    if size * current_mid < exchange_min_notional:
        if not allow_dust_position_flip:
            return None
        size = grid_size_for_min_notional(
            size, current_mid, sz_decimals, exchange_min_notional
        )
        dust_position_flip = True
    slippage = Decimal(str(row.get("slippage") or DEFAULT_SLIPPAGE))
    limit_px = Decimal(str(exchange._slippage_price(coin, is_buy, float(slippage), float(current_mid))))
    limit_px = rounded_perp_price(limit_px, sz_decimals)
    if limit_px <= 0:
        return None
    notional = size * limit_px
    return {
        "side": "buy" if is_buy else "sell",
        "is_buy": is_buy,
        "size": decimal_to_plain(size),
        "price": decimal_to_plain(limit_px),
        "limit_px": decimal_to_plain(limit_px),
        "reduce_only": not dust_position_flip,
        "limit_chase_order": True,
        "limit_chase_cross_zero": dust_position_flip,
        "plan": {
            "label": "grid-limit-chase",
            "coin": coin,
            "is_buy": is_buy,
            "size": size,
            "limit_px": limit_px,
            "order_type": {"limit": {"tif": "Ioc"}},
            "reduce_only": not dust_position_flip,
            "mode": "market",
            "notional": notional,
            "target_notional": notional,
            "worst_notional": notional,
            "reference_price": current_mid,
            "reference_notional": size * current_mid,
            "min_notional_buffer": min_notional,
            "min_notional_floor": exchange_min_notional,
            "limit_chase_target_size": target_size,
            "limit_chase_reduce_to_boundary": True,
            "limit_chase_cross_zero": dust_position_flip,
            "price_source": f"mid with {slippage} slippage protection",
        },
    }


def limit_chase_replacement_order_from_market(
    row: dict[str, Any],
    coin: str,
    asset: dict[str, Any],
    market_fill_price: Decimal,
    market_is_buy: bool,
    size: Decimal,
    anchor_source: str = "market_fill",
) -> dict[str, Any] | None:
    gap = Decimal(str(row["gap_rate"]))
    if market_fill_price <= 0 or gap <= 0 or size <= 0:
        return None
    replacement_is_buy = not market_is_buy
    chase_gap = gap * GRID_PANIC_REVERSAL_GAP_MULTIPLIER
    multiplier = Decimal("1") - chase_gap if replacement_is_buy else Decimal("1") + chase_gap
    sz_decimals = int(row.get("sz_decimals") or asset["szDecimals"])
    replacement_px = rounded_perp_price_outward(market_fill_price * multiplier, sz_decimals, is_buy=replacement_is_buy)
    if replacement_px <= 0:
        return None
    order = grid_order_entry(
        row,
        coin,
        asset,
        replacement_is_buy,
        replacement_px,
        False,
        size=size,
        gap=gap,
        preserve_size=True,
    )
    order["replacement_order"] = True
    order["limit_chase_replacement"] = True
    order["replace_never_cancel"] = True
    order["grid_leg"] = 1
    order["birth_source"] = "limit_chase"
    set_grid_order_reduce_only(order, False)
    plan = order.get("plan")
    if isinstance(plan, dict):
        plan["label"] = "grid-limit-chase-replacement"
        plan["limit_chase_gap_multiplier"] = GRID_PANIC_REVERSAL_GAP_MULTIPLIER
        plan["limit_chase_anchor_price"] = market_fill_price
        plan["limit_chase_anchor_source"] = anchor_source
        plan["order_type"] = {"limit": {"tif": "Gtc"}}
    return order


def preserve_replacement_order(
    levels: list[Any],
    order: dict[str, Any],
    now: int,
    reason: str | None = None,
    normalize_margin: bool = False,
) -> None:
    status = str(order.get("status") or "pending")
    order["replacement_order"] = True
    order["replacement_pause_reason"] = reason or status
    if normalize_margin and status == "paused_margin":
        order["status"] = GRID_REPLACEMENT_PAUSE_STATUS
    elif status not in GRID_PAUSED_STATUSES:
        order["status"] = GRID_REPLACEMENT_PAUSE_STATUS
    order["oid"] = None
    order.pop("replacement_pending", None)
    order.setdefault("paused_at", now)
    if order not in levels:
        levels.append(order)


def normalize_margin_paused_replacement(entry: dict[str, Any], now: int) -> bool:
    if not bool(entry.get("replacement_order")) or str(entry.get("status")) != "paused_margin":
        return False
    preserve_replacement_order([], entry, now, "paused_margin", normalize_margin=True)
    return True


def pause_skipped_account_margin_replacement(levels: list[Any], entry: dict[str, Any], now: int) -> bool:
    if str(entry.get("status")) != "skipped_account_margin" or not bool(entry.get("replacement_order")):
        return False
    preserve_replacement_order(levels, entry, now, "skipped_account_margin")
    return True


def active_grid_entries(row: dict[str, Any], side: str | None = None) -> list[dict[str, Any]]:
    entries = [
        entry
        for entry in row.get("levels") or []
        if isinstance(entry, dict)
        and entry.get("side")
        and str(entry.get("status", "active")) in {"active", GRID_PENDING_CANCEL_STATUS}
        and (side is None or str(entry.get("side")) == side)
    ]
    return entries


def grid_entry_timestamp_ms(entry: dict[str, Any]) -> int | None:
    timestamp = decimal_or_none(entry.get("timestamp"))
    if timestamp is not None and timestamp >= 0:
        return int(timestamp)
    submitted_at = decimal_or_none(entry.get("submitted_at"))
    if submitted_at is not None and submitted_at >= 0:
        return int(submitted_at * Decimal("1000"))
    return None


def oldest_active_non_reduce_only_grid_entry(
    rows: list[dict[str, Any]],
    network: str,
    account: str,
) -> tuple[dict[str, Any], dict[str, Any]] | None:
    account_key = account.lower()
    candidates: list[tuple[int, int, dict[str, Any], dict[str, Any]]] = []
    for candidate_row in rows:
        if not isinstance(candidate_row, dict) or candidate_row.get("type") != "grid":
            continue
        if str(candidate_row.get("status") or "") != "active":
            continue
        if str(candidate_row.get("network") or "mainnet") != network:
            continue
        if str(candidate_row.get("account") or "").lower() != account_key:
            continue
        for entry in candidate_row.get("levels") or []:
            if not isinstance(entry, dict) or str(entry.get("status") or "") != "active":
                continue
            if bool(entry.get("reduce_only")) or grid_order_is_never_cancel(entry):
                continue
            try:
                oid = int(entry["oid"])
            except (KeyError, TypeError, ValueError):
                continue
            timestamp = grid_entry_timestamp_ms(entry)
            if timestamp is None:
                continue
            candidates.append((timestamp, oid, candidate_row, entry))
    if not candidates:
        return None
    _timestamp, _oid, candidate_row, entry = min(candidates, key=lambda item: (item[0], item[1]))
    return candidate_row, entry


def claim_withdrawable_pause_entry(
    row: dict[str, Any],
    rows: list[dict[str, Any]],
    network: str,
    account: str,
    cache: dict[str, Any],
) -> dict[str, Any] | None:
    account_key = (network, account.lower())
    attempted = cache.setdefault("withdrawable_pause_attempted_accounts", set())
    if account_key in attempted:
        return None
    candidate = oldest_active_non_reduce_only_grid_entry(rows, network, account)
    if candidate is None:
        attempted.add(account_key)
        return None
    candidate_row, entry = candidate
    if candidate_row is not row:
        return None
    attempted.add(account_key)
    return entry


def grid_order_is_never_cancel(entry: dict[str, Any]) -> bool:
    return bool(entry.get("replace_never_cancel") or entry.get("p10_never_cancel"))


def grid_price_occupancy_entries(row: dict[str, Any], side: str | None = None) -> list[dict[str, Any]]:
    return [
        entry
        for entry in row.get("levels") or []
        if isinstance(entry, dict)
        and entry.get("side")
        and str(entry.get("status", "active")) in GRID_PRICE_OCCUPANCY_STATUSES
        and (side is None or str(entry.get("side")) == side)
    ]


def active_grid_oids(row: dict[str, Any], side: str | None = None) -> set[int]:
    oids: set[int] = set()
    for entry in active_grid_entries(row, side):
        try:
            oids.add(int(entry["oid"]))
        except (KeyError, TypeError, ValueError):
            continue
    return oids


def farthest_active_price(row: dict[str, Any], side: str, current_mid: Decimal) -> Decimal:
    entries = active_grid_entries(row, side)
    prices = [
        price
        for entry in entries
        if (price := decimal_or_none(entry.get("price", entry.get("limit_px")))) is not None and price > 0
    ]
    if not prices:
        return current_mid
    return min(prices) if side == "buy" else max(prices)


def nearest_active_price(row: dict[str, Any], side: str) -> Decimal | None:
    prices = [
        price
        for entry in active_grid_entries(row, side)
        if (price := decimal_or_none(entry.get("price", entry.get("limit_px")))) is not None and price > 0
    ]
    if not prices:
        return None
    return max(prices) if side == "buy" else min(prices)


def grid_panic_ratio_threshold(row: dict[str, Any]) -> Decimal:
    threshold = decimal_or_none(row.get("panic_ratio_threshold"))
    if threshold is None or threshold <= 0:
        return GRID_PANIC_RATIO_THRESHOLD
    if threshold in GRID_PANIC_RATIO_LEGACY_DEFAULT_THRESHOLDS:
        return GRID_PANIC_RATIO_THRESHOLD
    return threshold


def grid_panic_ratio(
    row: dict[str, Any],
    position_size: Decimal,
    current_mid: Decimal,
    liquidation_px: Decimal | None,
) -> Decimal | None:
    if position_size == 0 or current_mid <= 0 or liquidation_px is None or liquidation_px <= 0:
        return None
    reduce_side = reduce_side_for_position(position_size)
    if reduce_side is None:
        return None
    nearest_reduce_px = nearest_active_price(row, reduce_side)
    if position_size < 0:
        if liquidation_px <= current_mid:
            return None
        liquidation_distance = liquidation_px - current_mid
        if nearest_reduce_px is None:
            reduce_distance = current_mid * Decimal("0.10")
        else:
            if nearest_reduce_px >= current_mid:
                return None
            reduce_distance = current_mid - nearest_reduce_px
    else:
        if liquidation_px >= current_mid:
            return None
        liquidation_distance = current_mid - liquidation_px
        if nearest_reduce_px is None:
            reduce_distance = current_mid * Decimal("0.10")
        else:
            if nearest_reduce_px <= current_mid:
                return None
            reduce_distance = nearest_reduce_px - current_mid
    if liquidation_distance <= 0 or reduce_distance <= 0:
        return None
    return liquidation_distance / reduce_distance


def grid_entry_gap_rate(row: dict[str, Any], entry: dict[str, Any]) -> Decimal:
    plan = entry.get("plan")
    if isinstance(plan, dict):
        gap = decimal_or_none(plan.get("grid_gap"))
        if gap is not None and gap > 0:
            return gap
    gap = decimal_or_none(entry.get("grid_gap"))
    if gap is not None and gap > 0:
        return gap
    return Decimal(str(row["gap_rate"]))


def min_grid_spacing(row: dict[str, Any], entry: dict[str, Any], price: Decimal) -> Decimal:
    return price * grid_entry_gap_rate(row, entry) * Decimal("0.75")


def active_price_too_close(
    row: dict[str, Any],
    side: str,
    price: Decimal,
    exclude: dict[str, Any] | None = None,
    spacing_multiplier: Decimal = Decimal("0.75"),
) -> bool:
    gap = p2_replacement_dynamic_gap(exclude) or Decimal(str(row["gap_rate"]))
    threshold = price * gap * spacing_multiplier
    for entry in grid_price_occupancy_entries(row, side):
        if exclude is not None and entry is exclude:
            continue
        existing = decimal_or_none(entry.get("price", entry.get("limit_px")))
        if existing is None or existing <= 0:
            continue
        if abs(existing - price) <= threshold:
            return True
    return False


def dense_grid_entries(row: dict[str, Any]) -> list[dict[str, Any]]:
    dense: list[dict[str, Any]] = []
    for side in ("buy", "sell"):
        entries = [
            entry
            for entry in active_grid_entries(row, side)
            if not grid_order_is_never_cancel(entry)
            if (decimal_or_none(entry.get("price", entry.get("limit_px"))) or Decimal("0")) > 0
        ]
        reverse = side == "buy"
        entries.sort(key=lambda entry: decimal_or_none(entry.get("price", entry.get("limit_px"))) or Decimal("0"), reverse=reverse)
        kept_prices: list[Decimal] = []
        for entry in entries:
            price = decimal_or_none(entry.get("price", entry.get("limit_px"))) or Decimal("0")
            if any(abs(price - kept) < min_grid_spacing(row, entry, price) for kept in kept_prices):
                dense.append(entry)
                continue
            kept_prices.append(price)
    return dense


def regrid_dense_entries(
    exchange: Any,
    coin: str,
    row: dict[str, Any],
    asset: dict[str, Any],
    now: int,
    position_size: Decimal,
    position_value: Decimal,
    policy: str,
    account_margin_protected: bool,
    isolated_leverage_ready: set[str],
    margin_blocked_sides: set[tuple[str, str]] | None = None,
    current_mid: Decimal | None = None,
    cache: dict[str, Any] | None = None,
) -> int:
    if account_margin_protected:
        return 0
    regridded = 0
    for entry in dense_grid_entries(row):
        if str(entry.get("status", "active")) != "active":
            continue
        try:
            old_oid = int(entry["oid"])
        except (KeyError, TypeError, ValueError):
            continue
        old_snapshot = deepcopy(entry)
        old_price = decimal_or_none(entry.get("price", entry.get("limit_px")))
        if not advance_grid_order_away_from_active(row, asset, entry):
            entry.clear()
            entry.update(old_snapshot)
            entry["dense_regrid_deferred_at"] = now
            entry["dense_regrid_deferred_reason"] = "no_farther_price"
            continue
        new_price = decimal_or_none(entry.get("price", entry.get("limit_px")))
        if new_price is None or new_price <= 0 or new_price == old_price:
            entry.clear()
            entry.update(old_snapshot)
            entry["dense_regrid_deferred_at"] = now
            entry["dense_regrid_deferred_reason"] = "unchanged_price"
            continue
        try:
            cancelled = cancel_grid_entries(
                exchange,
                coin,
                [entry],
                now,
                "dense_regrid",
                row=row,
                current_mid=current_mid,
                cache=cache,
                raise_on_unconfirmed=True,
            )
        except RuntimeError as exc:
            entry.clear()
            entry.update(old_snapshot)
            if is_cancel_terminal_race_text(str(exc)):
                # The order disappeared between the open-order snapshot and
                # this cancel. Keep the original oid so the next missing-order
                # scan can distinguish a fill from a cancellation before any
                # replacement is submitted.
                entry["status"] = GRID_PENDING_CANCEL_STATUS
                entry["pending_cancel_reason"] = "dense_regrid"
                entry["pending_cancel_at"] = now
                entry["dense_regrid_pending"] = True
                entry["last_error"] = str(exc)
                continue
            raise
        if not cancelled:
            if str(entry.get("status")) != GRID_PENDING_CANCEL_STATUS:
                entry.clear()
                entry.update(old_snapshot)
                raise RuntimeError("Failed to cancel dense grid order before regrid: cancel was not confirmed")
            else:
                entry.clear()
                entry.update(old_snapshot)
                prepare_grid_cancel_entries(
                    row, [entry], now, "dense_regrid", current_mid, cache
                )
                entry["dense_regrid_pending"] = True
            continue
        entry["oid"] = None
        entry["dense_regrid_from_oid"] = old_oid
        if old_price is not None:
            entry["dense_regrid_from_price"] = decimal_to_plain(old_price)
        entry["dense_regrid_at"] = now
        submitted = submit_grid_order_entry(
            exchange,
            coin,
            entry,
            now,
            row,
            asset,
            position_size,
            position_value,
            policy,
            False,
            isolated_leverage_ready,
            retry_alo_reject=True,
            margin_blocked_sides=margin_blocked_sides,
            cache=cache,
        )
        if submitted:
            regridded += 1
    return regridded


def grid_entry_near_to_far_key(entry: dict[str, Any], side: str) -> Decimal:
    price = decimal_or_none(entry.get("price", entry.get("limit_px"))) or Decimal("0")
    return -price if side == "buy" else price


def grid_entries_near_first_per_side(entries: list[Any]) -> list[Any]:
    """Give each side's nearest order first, then continue near-to-far fairly."""
    grid_entries = [entry for entry in entries if isinstance(entry, dict)]
    by_side = {
        side: sorted(
            [entry for entry in grid_entries if str(entry.get("side") or "") == side],
            key=lambda entry: grid_entry_near_to_far_key(entry, side),
        )
        for side in ("buy", "sell")
    }
    ordered: list[Any] = []
    index = 0
    while index < max((len(side_entries) for side_entries in by_side.values()), default=0):
        for side in ("buy", "sell"):
            if index < len(by_side[side]):
                ordered.append(by_side[side][index])
        index += 1
    ordered_ids = {id(entry) for entry in ordered}
    ordered.extend(entry for entry in entries if id(entry) not in ordered_ids)
    return ordered


def grid_nearest_non_crossing_paused_entries(
    entries: list[Any],
    current_mid: Decimal,
    best_bid: Decimal | None = None,
    best_ask: Decimal | None = None,
) -> dict[str, dict[str, Any]]:
    """Lock each side to its nearest paused level so farther levels cannot leapfrog it."""
    nearest: dict[str, dict[str, Any]] = {}
    for side in ("buy", "sell"):
        candidates = [
            entry
            for entry in entries
            if isinstance(entry, dict)
            and str(entry.get("side") or "") == side
            and str(entry.get("status") or "") in GRID_PAUSED_STATUSES
            and not grid_recovery_price_would_cross_market(entry, current_mid, best_bid, best_ask)
        ]
        if candidates:
            nearest[side] = min(
                candidates,
                key=lambda entry: grid_entry_near_to_far_key(entry, side),
            )
    return nearest


def grid_level_side_cap_clear_key(entry: dict[str, Any]) -> tuple[int, int, Decimal]:
    status = str(entry.get("status") or "")
    replacement_order = bool(entry.get("replacement_order"))
    if replacement_order and status == "active":
        priority = 5
    elif replacement_order:
        priority = 4
    elif status == "active":
        priority = 3
    elif status in {"pending", "recovery_deferred"}:
        priority = 2
    elif status in GRID_PAUSED_STATUSES:
        priority = 1
    else:
        priority = 0
    price = decimal_or_none(entry.get("price", entry.get("limit_px"))) or Decimal("0")
    return priority, grid_level_updated_at(entry), price


def grid_side_cap_clear_candidates(row: dict[str, Any], max_per_side: int = GRID_MAX_LEVELS_PER_SIDE) -> list[dict[str, Any]]:
    levels = row.get("levels")
    if not isinstance(levels, list):
        return []
    capped_statuses = {"active", "pending", "recovery_deferred", *GRID_PAUSED_STATUSES}
    clear: list[dict[str, Any]] = []
    for side in ("buy", "sell"):
        side_entries = [
            entry
            for entry in levels
            if isinstance(entry, dict)
            and str(entry.get("side") or "") == side
            and str(entry.get("status") or "") in capped_statuses
            and not grid_order_is_never_cancel(entry)
        ]
        overflow = len(side_entries) - max_per_side
        if overflow <= 0:
            continue
        side_entries.sort(key=grid_level_side_cap_clear_key)
        clear.extend(side_entries[:overflow])
    return clear


def clear_grid_side_cap_entries(exchange: Any, coin: str, row: dict[str, Any], now: int) -> int:
    levels = row.get("levels")
    if not isinstance(levels, list):
        return 0
    to_clear = grid_side_cap_clear_candidates(row)
    if not to_clear:
        return 0
    active_to_cancel = [
        entry
        for entry in to_clear
        if str(entry.get("status") or "") == "active" and entry.get("oid") is not None
    ]
    if active_to_cancel:
        cancel_grid_entries(exchange, coin, active_to_cancel, now, "cleared_side_cap", row=row)
    clear_ids = {
        id(entry)
        for entry in to_clear
        if str(entry.get("status") or "") not in {"active", GRID_PENDING_CANCEL_STATUS}
    }
    row["levels"] = [entry for entry in levels if id(entry) not in clear_ids]
    row["side_cap_cleared_at"] = now
    row["side_cap_cleared_count"] = int(row.get("side_cap_cleared_count") or 0) + len(clear_ids)
    return len(clear_ids)


def grid_risk_density_multiplier(row: dict[str, Any], side: str, margin_gap_multiplier: Decimal) -> Decimal:
    multiplier = Decimal("1")
    avg_multiplier = decimal_or_none(row.get("avg_multiplier"))
    avg_favored_side = row.get("avg_favored_side")
    if avg_multiplier is not None and avg_multiplier > multiplier and avg_favored_side in {"buy", "sell"}:
        if side != str(avg_favored_side):
            multiplier = avg_multiplier
    if margin_gap_multiplier > multiplier:
        multiplier = margin_gap_multiplier
    return multiplier


def grid_risk_density_allowed(target_per_side: int, multiplier: Decimal) -> int:
    if target_per_side <= 0:
        return 0
    if multiplier <= 1:
        return target_per_side
    allowed = int((Decimal(target_per_side) / multiplier).to_integral_value(rounding=ROUND_FLOOR))
    return max(1, min(target_per_side, allowed))


def grid_near_far_add_risk_allowed(
    current_add_risk: int,
    prospective_add_risk: int,
    allowed_add_risk: int,
) -> bool:
    """Allow P2 near/far swaps that do not increase existing add-risk density."""
    return prospective_add_risk <= allowed_add_risk or prospective_add_risk <= current_add_risk


def grid_target_orders_per_side(row: dict[str, Any]) -> int:
    saved_target = int(row.get("target_orders_per_side") or GRID_TARGET_ORDERS_PER_SIDE)
    if saved_target in {5, 10}:
        return GRID_TARGET_ORDERS_PER_SIDE
    return saved_target


def grid_risk_density_pause_candidates(
    row: dict[str, Any],
    side: str,
    position_size: Decimal,
    target_per_side: int,
    margin_gap_multiplier: Decimal,
) -> tuple[list[dict[str, Any]], int, Decimal]:
    is_buy = side == "buy"
    if not grid_order_would_add_risk(position_size, is_buy):
        return [], target_per_side, Decimal("1")
    active_add_risk = [
        entry
        for entry in active_grid_entries(row, side)
        if grid_order_would_add_risk(position_size, bool(entry.get("is_buy")))
    ]
    multiplier = grid_risk_density_multiplier(row, side, margin_gap_multiplier)
    allowed = grid_risk_density_allowed(target_per_side, multiplier)
    if len(active_add_risk) <= allowed:
        return [], allowed, multiplier
    active_add_risk.sort(key=lambda entry: grid_entry_near_to_far_key(entry, side))
    to_pause = [
        entry
        for index, entry in enumerate(active_add_risk)
        if index >= allowed and not bool(entry.get("replacement_order"))
    ]
    return to_pause, allowed, multiplier


def grid_roe_add_risk_allowed(target_per_side: int, roe: Decimal | None) -> int:
    if target_per_side <= 0:
        return 0
    if roe is None or roe >= GRID_ROE_DENSITY_THRESHOLD:
        return target_per_side
    if roe <= GRID_ROE_STOP_THRESHOLD:
        return min(target_per_side, GRID_SURVIVAL_ACTIVE_ORDERS_PER_SIDE)
    span = GRID_ROE_DENSITY_THRESHOLD - GRID_ROE_STOP_THRESHOLD
    remaining = (roe - GRID_ROE_STOP_THRESHOLD) / span
    allowed = int((Decimal(target_per_side) * remaining).to_integral_value(rounding=ROUND_FLOOR))
    return max(1, min(target_per_side, allowed))


def grid_survival_slot_available(row: dict[str, Any], side: str) -> bool:
    return len(active_grid_entries(row, side)) < GRID_SURVIVAL_ACTIVE_ORDERS_PER_SIDE


def grid_order_allowed_by_max_or_survival(
    row: dict[str, Any],
    entry: dict[str, Any],
    side: str,
    position_size: Decimal,
    projected_position_value: Decimal,
    order_notional: Decimal,
    max_position_value: Decimal,
    policy: str,
    min_position_value: Decimal,
) -> bool:
    allowed = grid_order_allowed_by_max(
        position_size,
        projected_position_value,
        bool(entry.get("is_buy")),
        order_notional,
        max_position_value,
        policy,
        min_position_value,
        position_value_is_signed=policy == "limit",
    )
    if allowed:
        entry.pop("limit_survival_slot", None)
        return True
    if not grid_survival_slot_available(row, side):
        return False
    entry["limit_survival_slot"] = True
    return True


def grid_roe_for_position_value(position_value: Decimal, roe: Decimal | None) -> Decimal | None:
    if abs(position_value) <= GRID_ROE_MIN_POSITION_VALUE:
        return None
    return roe


def grid_roe_pause_candidates(
    row: dict[str, Any],
    side: str,
    position_size: Decimal,
    target_per_side: int,
    roe: Decimal | None,
) -> tuple[list[dict[str, Any]], int]:
    if roe is None or roe >= GRID_ROE_DENSITY_THRESHOLD:
        return [], target_per_side
    is_buy = side == "buy"
    if not grid_order_would_add_risk(position_size, is_buy):
        return [], target_per_side
    active_add_risk = [
        entry
        for entry in active_grid_entries(row, side)
        if grid_order_would_add_risk(position_size, bool(entry.get("is_buy")))
        and not grid_order_is_never_cancel(entry)
    ]
    allowed = grid_roe_add_risk_allowed(target_per_side, roe)
    if len(active_add_risk) <= allowed:
        return [], allowed
    active_add_risk.sort(key=lambda entry: grid_entry_near_to_far_key(entry, side))
    to_pause = active_add_risk[allowed:]
    return to_pause, allowed


def grid_bypassed_replacement_margin_pause_candidates(
    row: dict[str, Any],
    position_size: Decimal,
    account_margin_protected: bool,
    now: int,
) -> list[dict[str, Any]]:
    candidates: list[dict[str, Any]] = []
    for side in ("buy", "sell"):
        active_add_risk = [
            entry
            for entry in active_grid_entries(row, side)
            if grid_order_would_add_risk(position_size, bool(entry.get("is_buy")))
        ]
        active_add_risk.sort(key=lambda entry: grid_entry_near_to_far_key(entry, side))
        keep_count = GRID_SURVIVAL_ACTIVE_ORDERS_PER_SIDE
        keep_ids = {id(entry) for entry in active_add_risk[:keep_count]}
        for entry in active_add_risk:
            bypassed_at = int(entry.get("immediate_control_bypass_at") or 0)
            if not bypassed_at or bypassed_at >= now:
                continue
            if not account_margin_protected or id(entry) in keep_ids:
                entry.pop("immediate_control_bypass_at", None)
                continue
            if not grid_order_is_never_cancel(entry):
                candidates.append(entry)
    return candidates


def grid_active_cap_pause_candidates(
    row: dict[str, Any],
    side: str,
    max_active_per_side: int = GRID_MAX_ACTIVE_ORDERS_PER_SIDE,
) -> tuple[list[dict[str, Any]], int]:
    active = active_grid_entries(row, side)
    if len(active) <= max_active_per_side:
        return [], max_active_per_side
    keep_ids = grid_active_cap_keep_ids(active, side, max_active_per_side)
    return [entry for entry in active if id(entry) not in keep_ids], max_active_per_side


def grid_active_cap_keep_ids(entries: list[dict[str, Any]], side: str, max_active_per_side: int) -> set[int]:
    if len(entries) <= max_active_per_side:
        return {id(entry) for entry in entries}
    protected = [entry for entry in entries if grid_order_is_never_cancel(entry)]
    replacements = [
        entry
        for entry in entries
        if bool(entry.get("replacement_order")) and not grid_order_is_never_cancel(entry)
    ]
    regular = [
        entry
        for entry in entries
        if not bool(entry.get("replacement_order")) and not grid_order_is_never_cancel(entry)
    ]
    replacements.sort(key=lambda entry: grid_entry_near_to_far_key(entry, side))
    regular.sort(key=lambda entry: grid_entry_near_to_far_key(entry, side))
    keep_ids = {id(entry) for entry in protected}
    remaining_capacity = max(0, max_active_per_side - len(protected))
    if len(replacements) >= remaining_capacity:
        keep_ids.update(id(entry) for entry in replacements[:remaining_capacity])
        return keep_ids
    regular_keep_count = remaining_capacity - len(replacements)
    keep_ids.update(id(entry) for entry in replacements)
    keep_ids.update(id(entry) for entry in regular[:regular_keep_count])
    return keep_ids


def grid_entry_notional(entry: dict[str, Any]) -> Decimal:
    return Decimal(str(entry.get("size"))) * Decimal(str(entry.get("price", entry.get("limit_px"))))


def grid_entries_fit_within_max(
    entries: list[dict[str, Any]],
    side: str,
    position_size: Decimal,
    position_value: Decimal,
    max_position_value: Decimal,
    policy: str,
    min_position_value: Decimal,
    position_value_is_signed: bool = False,
) -> Decimal | None:
    projected_position_value = (
        position_value
        if policy != "limit" or position_value_is_signed
        else signed_position_value(position_size, position_value)
    )
    ordered = sorted(
        entries,
        key=lambda entry: decimal_or_none(entry.get("price", entry.get("limit_px"))) or Decimal("0"),
        reverse=side == "buy",
    )
    for entry in ordered:
        order_notional = grid_entry_notional(entry)
        if not grid_order_allowed_by_max(
            position_size,
            projected_position_value,
            bool(entry.get("is_buy")),
            order_notional,
            max_position_value,
            policy,
            min_position_value,
            position_value_is_signed=policy == "limit",
        ):
            return None
        if policy == "limit":
            projected_position_value += order_notional if bool(entry.get("is_buy")) else -order_notional
        elif grid_order_would_add_risk(position_size, bool(entry.get("is_buy"))):
            projected_position_value += order_notional
        else:
            projected_position_value = max(Decimal("0"), projected_position_value - order_notional)
    return projected_position_value


def grid_replacement_rebalance_keep_ids(
    row: dict[str, Any],
    side: str,
    position_size: Decimal,
    position_value: Decimal,
    max_position_value: Decimal,
    policy: str,
    min_position_value: Decimal = Decimal("0"),
) -> set[int]:
    active = [
        entry
        for entry in active_grid_entries(row, side)
        if bool(entry.get("replacement_order"))
    ]
    paused = [
        entry
        for entry in row.get("levels") or []
        if isinstance(entry, dict)
        and str(entry.get("side") or "") == side
        and str(entry.get("status")) == GRID_REPLACEMENT_PAUSE_STATUS
        and bool(entry.get("replacement_order"))
    ]
    if not active or not paused:
        return set()
    regular_active = [
        entry
        for entry in active_grid_entries(row, side)
        if not bool(entry.get("replacement_order"))
    ]
    regular_projected_position_value = grid_entries_fit_within_max(
        regular_active,
        side,
        position_size,
        position_value,
        max_position_value,
        policy,
        min_position_value,
    )
    if regular_projected_position_value is None:
        return set()
    combined = active + paused
    combined.sort(key=lambda entry: grid_entry_near_to_far_key(entry, side))
    keep_count = min(len(active), len(combined))
    while keep_count > 0:
        keep_entries = combined[:keep_count]
        if (
            grid_entries_fit_within_max(
                keep_entries,
                side,
                position_size,
                regular_projected_position_value,
                max_position_value,
                policy,
                min_position_value,
                position_value_is_signed=policy == "limit",
            )
            is not None
        ):
            return {id(entry) for entry in keep_entries}
        keep_count -= 1
    return set()


def grid_replacement_rebalance_pair(
    row: dict[str, Any],
    side: str,
    position_size: Decimal,
    position_value: Decimal,
    max_position_value: Decimal,
    policy: str,
    min_position_value: Decimal = Decimal("0"),
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    keep_ids = grid_replacement_rebalance_keep_ids(
        row,
        side,
        position_size,
        position_value,
        max_position_value,
        policy,
        min_position_value,
    )
    if not keep_ids:
        return None, None
    active = [
        entry
        for entry in active_grid_entries(row, side)
        if bool(entry.get("replacement_order"))
    ]
    paused = [
        entry
        for entry in row.get("levels") or []
        if isinstance(entry, dict)
        and str(entry.get("side") or "") == side
        and str(entry.get("status")) == GRID_REPLACEMENT_PAUSE_STATUS
        and bool(entry.get("replacement_order"))
    ]
    if not active or not paused:
        return None, None
    active_ids = {id(entry) for entry in active}
    combined = active + paused
    combined.sort(key=lambda entry: grid_entry_near_to_far_key(entry, side))
    restore_entry = next(
        (
            entry
            for entry in combined
            if id(entry) in keep_ids and str(entry.get("status")) == GRID_REPLACEMENT_PAUSE_STATUS
        ),
        None,
    )
    pause_entry = next(
        (
            entry
            for entry in reversed(combined)
            if id(entry) in active_ids
            and id(entry) not in keep_ids
            and not grid_order_is_never_cancel(entry)
        ),
        None,
    )
    return pause_entry, restore_entry


def grid_near_far_rebalance_pair(
    row: dict[str, Any],
    side: str,
    position_size: Decimal,
    position_value: Decimal,
    max_position_value: Decimal,
    policy: str,
    min_position_value: Decimal = Decimal("0"),
    paused_candidates: list[dict[str, Any]] | None = None,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    active = active_grid_entries(row, side)
    paused = paused_candidates if paused_candidates is not None else [
        entry
        for entry in row.get("levels") or []
        if isinstance(entry, dict)
        and str(entry.get("side") or "") == side
        and str(entry.get("status") or "") in GRID_PAUSED_STATUSES
    ]
    if not active or not paused:
        return None, None

    combined = active + paused
    combined.sort(key=lambda entry: grid_entry_near_to_far_key(entry, side))
    keep_count = min(len(active), len(combined))
    keep_ids: set[int] = set()
    while keep_count > 0:
        keep_entries = combined[:keep_count]
        if (
            grid_entries_fit_within_max(
                keep_entries,
                side,
                position_size,
                position_value,
                max_position_value,
                policy,
                min_position_value,
            )
            is not None
        ):
            keep_ids = {id(entry) for entry in keep_entries}
            break
        keep_count -= 1
    if not keep_ids:
        return None, None

    active_ids = {id(entry) for entry in active}
    paused_ids = {id(entry) for entry in paused}
    pause_entry = next(
        (
            entry
            for entry in reversed(combined)
            if id(entry) in active_ids
            and id(entry) not in keep_ids
            and not grid_order_is_never_cancel(entry)
        ),
        None,
    )
    if pause_entry is None:
        return None, None
    pause_key = grid_entry_near_to_far_key(pause_entry, side)
    for restore_entry in combined:
        if id(restore_entry) not in paused_ids:
            continue
        restore_key = grid_entry_near_to_far_key(restore_entry, side)
        if restore_key >= pause_key:
            break
        prospective_active = [
            entry for entry in active if id(entry) != id(pause_entry)
        ] + [restore_entry]
        if (
            grid_entries_fit_within_max(
                prospective_active,
                side,
                position_size,
                position_value,
                max_position_value,
                policy,
                min_position_value,
            )
            is not None
        ):
            return pause_entry, restore_entry
    return None, None


def grid_risk_density_restore_allowed(
    row: dict[str, Any],
    entry: dict[str, Any],
    side: str,
    position_size: Decimal,
    target_per_side: int,
    margin_gap_multiplier: Decimal,
) -> bool:
    if not grid_order_would_add_risk(position_size, bool(entry.get("is_buy"))):
        return True
    active_add_risk = [
        active
        for active in active_grid_entries(row, side)
        if grid_order_would_add_risk(position_size, bool(active.get("is_buy")))
    ]
    if len(active_add_risk) >= grid_risk_density_allowed(
        target_per_side,
        grid_risk_density_multiplier(row, side, margin_gap_multiplier),
    ):
        return False
    if entry.get("near_far_rebalance_target_at") is not None:
        return True
    paused_add_risk = [
        paused
        for paused in row.get("levels") or []
        if isinstance(paused, dict)
        and str(paused.get("side") or "") == side
        and str(paused.get("status")) == GRID_RISK_DENSITY_PAUSE_STATUS
        and not bool(paused.get("replacement_order"))
        and grid_order_would_add_risk(position_size, bool(paused.get("is_buy")))
    ]
    combined = active_add_risk + paused_add_risk
    multiplier = grid_risk_density_multiplier(row, side, margin_gap_multiplier)
    allowed = grid_risk_density_allowed(target_per_side, multiplier)
    if len(combined) <= allowed:
        return True
    combined.sort(key=lambda item: grid_entry_near_to_far_key(item, side))
    keep_ids = {id(item) for item in combined[:allowed]}
    return id(entry) in keep_ids


def grid_roe_restore_allowed(
    row: dict[str, Any],
    entry: dict[str, Any],
    side: str,
    position_size: Decimal,
    target_per_side: int,
    roe: Decimal | None,
) -> bool:
    if not grid_order_would_add_risk(position_size, bool(entry.get("is_buy"))):
        return True
    allowed = grid_roe_add_risk_allowed(target_per_side, roe)
    if allowed <= 0:
        return False
    active_add_risk = [
        active
        for active in active_grid_entries(row, side)
        if grid_order_would_add_risk(position_size, bool(active.get("is_buy")))
    ]
    if len(active_add_risk) >= allowed:
        return False
    if entry.get("near_far_rebalance_target_at") is not None:
        return True
    paused_add_risk = [
        paused
        for paused in row.get("levels") or []
        if isinstance(paused, dict)
        and str(paused.get("side") or "") == side
        and str(paused.get("status")) == GRID_ROE_PAUSE_STATUS
        and grid_order_would_add_risk(position_size, bool(paused.get("is_buy")))
    ]
    combined = active_add_risk + paused_add_risk
    if len(combined) <= allowed:
        return True
    combined.sort(key=lambda item: grid_entry_near_to_far_key(item, side))
    keep_ids = {id(item) for item in combined[:allowed]}
    return id(entry) in keep_ids


def grid_latest_replacement_roe_allowed(
    row: dict[str, Any],
    entry: dict[str, Any],
    side: str,
    position_size: Decimal,
    target_per_side: int,
    roe: Decimal | None,
) -> bool:
    """Do not apply the normal target-side density cap to fresh replacements."""
    if roe is None or roe >= GRID_ROE_DENSITY_THRESHOLD:
        return True
    return grid_roe_restore_allowed(row, entry, side, position_size, target_per_side, roe)


def grid_active_cap_restore_allowed(
    row: dict[str, Any],
    entry: dict[str, Any],
    side: str,
    max_active_per_side: int = GRID_MAX_ACTIVE_ORDERS_PER_SIDE,
) -> bool:
    active = active_grid_entries(row, side)
    if len(active) >= max_active_per_side:
        return False
    if entry.get("near_far_rebalance_target_at") is not None:
        return True
    paused = [
        paused_entry
        for paused_entry in row.get("levels") or []
        if isinstance(paused_entry, dict)
        and str(paused_entry.get("side") or "") == side
        and str(paused_entry.get("status")) == GRID_ACTIVE_CAP_PAUSE_STATUS
    ]
    keep_ids = grid_active_cap_keep_ids(active + paused, side, max_active_per_side)
    return id(entry) in keep_ids


def replacement_active_cap_submit_allowed(
    row: dict[str, Any],
    side: str,
    threshold: int = GRID_REPLACEMENT_ACTIVE_CAP_SUBMIT_THRESHOLD,
) -> bool:
    """Keep replacement orders pending while a side is badly over the active cap."""
    return len(active_grid_entries(row, side)) <= threshold


def pending_cancel_overflow_candidates(
    row: dict[str, Any],
    open_oids: set[int],
    threshold: int = GRID_REPLACEMENT_ACTIVE_CAP_SUBMIT_THRESHOLD,
) -> list[dict[str, Any]]:
    side_candidates: list[tuple[int, str, list[dict[str, Any]]]] = []
    for side in ("buy", "sell"):
        live_entries: list[dict[str, Any]] = []
        for entry in active_grid_entries(row, side):
            try:
                oid = int(entry["oid"])
            except (KeyError, TypeError, ValueError):
                continue
            if oid in open_oids:
                live_entries.append(entry)
        overflow = len(live_entries) - threshold
        if overflow <= 0:
            continue
        pending = [
            entry
            for entry in live_entries
            if str(entry.get("status")) == GRID_PENDING_CANCEL_STATUS
            and not grid_order_is_never_cancel(entry)
        ]
        pending.sort(
            key=lambda entry: decimal_or_none(entry.get("price", entry.get("limit_px"))) or Decimal("0"),
            reverse=side == "sell",
        )
        if pending:
            side_candidates.append((overflow, side, pending[:overflow]))
    side_candidates.sort(key=lambda item: (-item[0], item[1]))
    return [entry for _overflow, _side, entries in side_candidates for entry in entries]


def grid_missing_recovery_allowed(
    row: dict[str, Any],
    side: str,
    open_oids: set[int],
    max_active_per_side: int = GRID_MAX_ACTIVE_ORDERS_PER_SIDE,
) -> bool:
    live_active = 0
    for entry in active_grid_entries(row, side):
        try:
            oid = int(entry["oid"])
        except (KeyError, TypeError, ValueError):
            continue
        if oid in open_oids:
            live_active += 1
    return live_active < max_active_per_side


def next_depth_order(
    row: dict[str, Any],
    coin: str,
    asset: dict[str, Any],
    side: str,
    current_mid: Decimal,
    position_size: Decimal,
    position_value: Decimal,
    max_position_value: Decimal,
    policy: str,
    reference_px: Decimal | None = None,
    best_bid: Decimal | None = None,
    best_ask: Decimal | None = None,
) -> dict[str, Any] | None:
    gap_key = "topup_buy_gap" if side == "buy" else "topup_sell_gap"
    gap = Decimal(str(row.get(gap_key) or row["gap_rate"]))
    sz_decimals = int(row.get("sz_decimals") or asset["szDecimals"])
    is_buy = side == "buy"
    adds_risk = grid_order_would_add_risk(position_size, is_buy)
    gap_probe = {"side": side, "is_buy": is_buy, "price": decimal_to_plain(reference_px or current_mid)}
    boundary_needed = any(
        grid_price_would_cross_market(side, existing, current_mid, None, None)
        for entry in grid_price_occupancy_entries(row, side)
        if (existing := decimal_or_none(entry.get("price", entry.get("limit_px")))) is not None and existing > 0
    )
    next_px = grid_insert_price_between_active_gap(
        row,
        asset,
        gap_probe,
        target_gap=gap,
        respect_order_boundary=boundary_needed,
        boundary_price=current_mid if boundary_needed else None,
    )
    if next_px is not None and grid_price_would_cross_market(side, next_px, current_mid, best_bid, best_ask):
        next_px = None
    if next_px is None:
        base_px = farthest_active_price(row, side, reference_px or current_mid)
        multiplier = Decimal("1") - gap if is_buy else Decimal("1") + gap
        raw_next_px = base_px * multiplier
        if raw_next_px <= 0:
            return None
        next_px = rounded_perp_price_outward(raw_next_px, sz_decimals, is_buy=is_buy)
    if next_px <= 0 or grid_price_would_cross_market(side, next_px, current_mid, best_bid, best_ask):
        return None
    reduce_only = grid_order_should_reduce_only(position_size, is_buy, policy)
    base_size_key = "base_buy_size" if is_buy else "base_sell_size"
    topup_size_key = "topup_buy_size" if is_buy else "topup_sell_size"
    size_key = topup_size_key if adds_risk else base_size_key
    topup_size = Decimal(str(row.get(size_key) or row.get(base_size_key) or "0"))
    return grid_order_entry(row, coin, asset, is_buy, next_px, reduce_only, size=topup_size, gap=gap)


def submit_grid_order_entry(
    exchange: Any,
    coin: str,
    order: dict[str, Any],
    now: int,
    row: dict[str, Any],
    asset: dict[str, Any],
    position_size: Decimal,
    position_value: Decimal,
    policy: str,
    account_margin_protected: bool,
    isolated_leverage_ready: set[str],
    retry_alo_reject: bool = False,
    margin_blocked_sides: set[tuple[str, str]] | None = None,
    open_orders: list[dict[str, Any]] | None = None,
    cache: dict[str, Any] | None = None,
    consume_p1_budget: bool = False,
    bypass_margin_controls: bool = False,
) -> bool:
    preserve_panic_reversal_price = grid_order_is_never_cancel(order)
    restore_without_reduce_only = grid_reduce_only_canceled_restore_without_reduce_only(order)
    refresh_grid_order_reduce_only(order, position_size, policy)
    refresh_grid_order_tif(order)
    side = str(order.get("side") or "")
    margin_side_key = (coin, side)
    if (
        not bypass_margin_controls
        and side
        and margin_blocked_sides is not None
        and margin_side_key in margin_blocked_sides
    ):
        error_text = "same-run insufficient margin pause"
        order["status"] = "paused_margin"
        order["oid"] = None
        order["last_error"] = error_text
        order["paused_at"] = now
        pause_grid_margin_side_entries(row, side, now, error_text)
        return False
    if account_margin_protected and not bypass_margin_controls:
        if grid_order_would_add_risk(position_size, bool(order.get("is_buy"))):
            if grid_survival_slot_available(row, side):
                order["account_margin_survival_slot"] = True
            elif bool(order.get("replacement_order")):
                order["status"] = "paused_account_margin"
                order["oid"] = None
                order["paused_at"] = now
                return False
            else:
                # Account protection skips this price entirely. Once protection clears,
                # the regular top-up pass builds a fresh level from the live market.
                order["status"] = "skipped_account_margin"
                order["oid"] = None
                order["skipped_at"] = now
                return False
        elif not bool(order.get("limit_chase_replacement")):
            set_grid_order_reduce_only(order, True)
    elif restore_without_reduce_only:
        set_grid_order_reduce_only(order, False)
        order["reduce_only_canceled_restore_without_reduce_only_at"] = now
    protected_reduce_only_restore = (
        account_margin_protected
        and not bypass_margin_controls
        and not bool(order.get("limit_chase_replacement"))
        and grid_order_reduces_position(order, position_size)
    )
    if not grid_reduce_only_capacity_available(
        row,
        order,
        position_size,
        position_value,
        withdrawable_protected_restore=protected_reduce_only_restore,
    ):
        order["status"] = "paused_reduce_capacity"
        order["oid"] = None
        order["paused_at"] = now
        return False
    plan = order.get("plan")
    reduce_only = bool(plan.get("reduce_only", False)) if isinstance(plan, dict) else bool(order.get("reduce_only", False))
    if (
        position_size == 0
        and not reduce_only
        and asset_requires_isolated_margin(asset)
        and coin not in isolated_leverage_ready
    ):
        try:
            reserve_grid_exchange_actions(cache, consume_p1_budget=consume_p1_budget)
        except GridActionBudgetUnavailable as exc:
            pause_grid_order_for_action_limit(order, now, str(exc))
            return False
        leverage, leverage_result = update_isolated_opening_leverage(
            exchange,
            int(asset["maxLeverage"]),
            coin,
        )
        if leverage_result.get("status") != "ok":
            raise RuntimeError(
                f"Failed to set isolated opening leverage to {leverage}x for {coin}; order was not submitted."
            )
        isolated_leverage_ready.add(coin)
    if (
        retry_alo_reject
        and not preserve_panic_reversal_price
        and not move_grid_order_away_from_active(row, asset, order)
    ):
        order["status"] = "skipped_alo_price_search"
        order["oid"] = None
        order["skipped_at"] = now
        order["alo_price_attempts"] = GRID_ALO_PRICE_ATTEMPT_LIMIT
        return False
    if retry_alo_reject and not preserve_panic_reversal_price and defer_fresh_replacement_behind_paused(
        row,
        asset,
        order,
        now,
    ):
        return False
    ensure_grid_order_min_notional(row, asset, order)
    if adopt_matching_open_grid_order(open_orders, coin, order, now, row):
        return True

    def try_reduce_only_after_margin_reject(error_text: str) -> dict[str, Any] | None:
        if restore_without_reduce_only or bool(order.get("limit_chase_replacement")):
            return None
        if grid_order_would_add_risk(position_size, bool(order.get("is_buy"))):
            return None
        plan = order.get("plan")
        already_reduce_only = bool(order.get("reduce_only", False)) or (
            isinstance(plan, dict) and bool(plan.get("reduce_only", False))
        )
        if already_reduce_only:
            return None
        set_grid_order_reduce_only(order, True)
        order["margin_reduce_only_retry_at"] = now
        order["margin_reduce_only_retry_error"] = error_text
        if not grid_reduce_only_capacity_available(row, order, position_size, position_value):
            order["status"] = "paused_reduce_capacity"
            order["oid"] = None
            order["last_error"] = error_text
            order["paused_at"] = now
            return {"handled": True}
        try:
            if adopt_matching_open_grid_order(open_orders, coin, order, now, row):
                return {"adopted": True}
            retry_oid, retry_state, retry_status = submit_grid_child_order(
                exchange,
                coin,
                order,
                cache,
                consume_p1_budget=consume_p1_budget,
            )
            return {"submitted": True, "oid": retry_oid, "state": retry_state, "status": retry_status}
        except GridActionBudgetUnavailable as retry_exc:
            pause_grid_order_for_action_limit(order, now, str(retry_exc))
            return {"handled": True}
        except GridPostOnlyRejected as retry_exc:
            order["status"] = "skipped_post_only"
            order["oid"] = None
            order["last_error"] = str(retry_exc)
            order["skipped_at"] = now
            return {"handled": True}
        except RuntimeError as retry_exc:
            retry_error_text = str(retry_exc)
            if is_reduce_only_would_increase_text(retry_error_text):
                order["status"] = "skipped_reduce_only"
                order["oid"] = None
                order["last_error"] = retry_error_text
                order["skipped_at"] = now
                return {"handled": True}
            if is_insufficient_margin_text(retry_error_text):
                return {"error_text": retry_error_text}
            raise

    try:
        oid, state, status = submit_grid_child_order(
            exchange,
            coin,
            order,
            cache,
            consume_p1_budget=consume_p1_budget,
        )
    except GridActionBudgetUnavailable as exc:
        pause_grid_order_for_action_limit(order, now, str(exc))
        return False
    except GridPostOnlyRejected as exc:
        if not retry_alo_reject:
            order["status"] = "skipped_post_only"
            order["oid"] = None
            order["last_error"] = str(exc)
            order["skipped_at"] = now
            return False
        if preserve_panic_reversal_price:
            order["status"] = "skipped_post_only"
            order["oid"] = None
            order["last_error"] = str(exc)
            order["skipped_at"] = now
            order["panic_reversal_price_preserved"] = True
            return False
        order["last_error"] = str(exc)
        oid = None
        state = ""
        status = None
        alo_rejects = 1
        side = str(order.get("side") or "")
        if not advance_grid_order_away_from_active(row, asset, order):
            order["status"] = "skipped_post_only"
            order["oid"] = None
            order["skipped_at"] = now
            order["alo_rejects"] = alo_rejects
            return False
        if defer_fresh_replacement_behind_paused(row, asset, order, now):
            order["alo_rejects"] = alo_rejects
            return False
        set_grid_order_tif(order, "Gtc")
        for attempt in range(1, GRID_ALO_PRICE_ATTEMPT_LIMIT):
            if defer_fresh_replacement_behind_paused(row, asset, order, now):
                order["alo_rejects"] = alo_rejects
                return False
            price = decimal_or_none(order.get("price", order.get("limit_px")))
            if price is None or price <= 0:
                order["status"] = "skipped_alo_price_search"
                order["oid"] = None
                order["skipped_at"] = now
                order["alo_price_attempts"] = attempt
                return False
            if active_price_too_close(
                row,
                side,
                price,
                exclude=order,
                spacing_multiplier=GRID_ALO_SPACING_MULTIPLIER,
            ):
                next_price = grid_insert_price_between_active_gap(row, asset, order) or next_outward_grid_price(row, asset, order)
                if next_price is None or next_price <= 0 or next_price == price:
                    order["status"] = "skipped_alo_price_search"
                    order["oid"] = None
                    order["skipped_at"] = now
                    order["alo_price_attempts"] = attempt + 1
                    return False
                set_grid_order_price(order, next_price)
                continue
            ensure_grid_order_min_notional(row, asset, order)
            if adopt_matching_open_grid_order(open_orders, coin, order, now, row):
                return True
            try:
                oid, state, status = submit_grid_child_order(
                    exchange,
                    coin,
                    order,
                    cache,
                    consume_p1_budget=consume_p1_budget,
                )
                break
            except GridActionBudgetUnavailable as retry_exc:
                pause_grid_order_for_action_limit(order, now, str(retry_exc))
                return False
            except GridPostOnlyRejected as retry_exc:
                alo_rejects += 1
                order["last_error"] = str(retry_exc)
                if not advance_grid_order_away_from_active(row, asset, order):
                    order["status"] = "skipped_post_only"
                    order["oid"] = None
                    order["skipped_at"] = now
                    order["alo_rejects"] = alo_rejects
                    return False
                continue
            except RuntimeError as exc:
                error_text = str(exc)
                if is_reduce_only_would_increase_text(error_text):
                    order["status"] = "skipped_reduce_only"
                    order["oid"] = None
                    order["last_error"] = error_text
                    order["skipped_at"] = now
                    return False
                if is_insufficient_margin_text(error_text):
                    retry_result = try_reduce_only_after_margin_reject(error_text)
                    if retry_result is not None:
                        if retry_result.get("submitted"):
                            oid = retry_result["oid"]
                            state = retry_result["state"]
                            status = retry_result["status"]
                            break
                        if retry_result.get("adopted"):
                            return True
                        if retry_result.get("handled"):
                            return False
                        error_text = str(retry_result.get("error_text") or error_text)
                    order["status"] = "paused_margin"
                    order["oid"] = None
                    order["last_error"] = error_text
                    order["paused_at"] = now
                    if side and grid_order_would_add_risk(position_size, bool(order.get("is_buy"))):
                        if margin_blocked_sides is not None:
                            margin_blocked_sides.add(margin_side_key)
                        pause_grid_margin_side(row, side, now, position_value)
                        pause_grid_margin_side_entries(row, side, now, error_text)
                    return False
                if is_cumulative_action_limit_text(error_text):
                    raise RuntimeError(error_text)
                if skip_grid_exchange_reject(order, error_text, now):
                    return False
                if is_min_order_value_error_text(error_text) and grid_order_is_never_cancel(order):
                    order["status"] = GRID_REPLACEMENT_PAUSE_STATUS
                    order["oid"] = None
                    order["last_error"] = error_text
                    order["paused_at"] = now
                    return False
                if not is_min_order_value_error_text(error_text) or order.get("resized_min_retry_at"):
                    raise
                bump_grid_order_size_one_step(asset, order)
                order["resized_min_retry_at"] = now
                try:
                    oid, state, status = submit_grid_child_order(
                        exchange,
                        coin,
                        order,
                        cache,
                        consume_p1_budget=consume_p1_budget,
                    )
                except GridActionBudgetUnavailable as retry_exc:
                    pause_grid_order_for_action_limit(order, now, str(retry_exc))
                    return False
                break
        else:
            order["status"] = "skipped_post_only"
            order["oid"] = None
            order["skipped_at"] = now
            order["alo_rejects"] = alo_rejects
            order["alo_price_attempts"] = GRID_ALO_PRICE_ATTEMPT_LIMIT
            return False
    except RuntimeError as exc:
        error_text = str(exc)
        if is_reduce_only_would_increase_text(error_text):
            order["status"] = "skipped_reduce_only"
            order["oid"] = None
            order["last_error"] = error_text
            order["skipped_at"] = now
            return False
        if is_insufficient_margin_text(error_text):
            retry_result = try_reduce_only_after_margin_reject(error_text)
            if retry_result is not None:
                if retry_result.get("submitted"):
                    oid = retry_result["oid"]
                    state = retry_result["state"]
                    status = retry_result["status"]
                    order["oid"] = oid
                    order["status"] = state
                    order["submitted_at"] = now
                    order["last_submit_status"] = status
                    if state == "active":
                        record_submitted_open_grid_order(open_orders, coin, order, oid, now)
                    if state == "filled":
                        order["filled_at"] = now
                        order["replacement_pending"] = True
                    return True
                if retry_result.get("adopted"):
                    return True
                if retry_result.get("handled"):
                    return False
                error_text = str(retry_result.get("error_text") or error_text)
            order["status"] = "paused_margin"
            order["oid"] = None
            order["last_error"] = error_text
            order["paused_at"] = now
            if side and grid_order_would_add_risk(position_size, bool(order.get("is_buy"))):
                if margin_blocked_sides is not None:
                    margin_blocked_sides.add(margin_side_key)
                pause_grid_margin_side(row, side, now, position_value)
                pause_grid_margin_side_entries(row, side, now, error_text)
            return False
        if is_cumulative_action_limit_text(error_text):
            raise RuntimeError(error_text)
        if skip_grid_exchange_reject(order, error_text, now):
            return False
        if is_min_order_value_error_text(error_text) and grid_order_is_never_cancel(order):
            order["status"] = GRID_REPLACEMENT_PAUSE_STATUS
            order["oid"] = None
            order["last_error"] = error_text
            order["paused_at"] = now
            return False
        if not is_min_order_value_error_text(error_text) or order.get("resized_min_retry_at"):
            raise
        bump_grid_order_size_one_step(asset, order)
        order["resized_min_retry_at"] = now
        try:
            oid, state, status = submit_grid_child_order(
                exchange,
                coin,
                order,
                cache,
                consume_p1_budget=consume_p1_budget,
            )
        except GridActionBudgetUnavailable as retry_exc:
            pause_grid_order_for_action_limit(order, now, str(retry_exc))
            return False
        except GridPostOnlyRejected as exc:
            order["status"] = "skipped_post_only"
            order["oid"] = None
            order["last_error"] = str(exc)
            order["skipped_at"] = now
            return False
    order["oid"] = oid
    order["status"] = state
    order["submitted_at"] = now
    order["last_submit_status"] = status
    if state == "active":
        record_submitted_open_grid_order(open_orders, coin, order, oid, now)
    if retry_alo_reject and "alo_rejects" in locals() and alo_rejects:
        order["alo_rejects"] = alo_rejects
    if state == "filled":
        order["filled_at"] = now
        order["replacement_pending"] = True
    return True


def build_grid_panic_reduce_order(
    exchange: Any,
    row: dict[str, Any],
    coin: str,
    asset: dict[str, Any],
    current_mid: Decimal,
    position_size: Decimal,
) -> dict[str, Any] | None:
    """Build a reduce-only IOC for max(50% of position, $20 at mid), capped at full size."""
    if position_size == 0 or current_mid <= 0:
        return None
    is_buy = position_size < 0
    side = "buy" if is_buy else "sell"
    max_size = abs(position_size)
    if max_size <= 0:
        return None
    sz_decimals = int(row.get("sz_decimals") or asset["szDecimals"])
    step = Decimal(1).scaleb(-sz_decimals)
    full_position_size = (max_size / step).to_integral_value(rounding=ROUND_FLOOR) * step
    if full_position_size <= 0:
        return None
    slippage = Decimal(str(row.get("slippage") or DEFAULT_SLIPPAGE))
    limit_px = Decimal(str(exchange._slippage_price(coin, is_buy, float(slippage), float(current_mid))))
    limit_px = rounded_perp_price(limit_px, sz_decimals)
    if limit_px <= 0:
        return None
    half_position_size = (
        (max_size * Decimal("0.5") / step).to_integral_value(rounding=ROUND_CEILING) * step
    )
    twenty_usdc_size = (
        (GRID_PANIC_REDUCE_TARGET_NOTIONAL / current_mid / step)
        .to_integral_value(rounding=ROUND_CEILING)
        * step
    )
    position_fraction_target = max(half_position_size, twenty_usdc_size)
    position_fraction_cap = full_position_size
    size = min(position_fraction_cap, position_fraction_target)
    if size <= 0 or size * limit_px < MIN_NOTIONAL:
        return None
    notional = size * limit_px
    return {
        "side": side,
        "is_buy": is_buy,
        "size": decimal_to_plain(size),
        "price": decimal_to_plain(limit_px),
        "limit_px": decimal_to_plain(limit_px),
        "reduce_only": True,
        "plan": {
            "label": "grid-panic-reduce",
            "coin": coin,
            "is_buy": is_buy,
            "size": size,
            "limit_px": limit_px,
            "order_type": {"limit": {"tif": "Ioc"}},
            "reduce_only": True,
            "mode": "market",
            "notional": notional,
            "target_notional": notional,
            "worst_notional": notional,
            "reference_price": current_mid,
            "price_source": f"mid with {slippage} slippage protection",
            "minimum_notional_target": GRID_PANIC_REDUCE_TARGET_NOTIONAL,
            "size_for_twenty_usdc_at_mid": twenty_usdc_size,
            "position_fraction_target": position_fraction_target,
            "position_fraction_cap": position_fraction_cap,
        },
    }


def submit_grid_panic_reduce(
    exchange: Any,
    coin: str,
    order: dict[str, Any],
    now: int,
    row: dict[str, Any],
    cache: dict[str, Any] | None = None,
    cloid: Cloid | None = None,
    audit_source: str = "panic",
) -> bool:
    plan = order.get("plan")
    if not isinstance(plan, dict):
        return False
    def submit_once() -> Any:
        reserve_grid_exchange_actions(cache)
        args = (
            coin,
            bool(plan["is_buy"]),
            float(plan["size"]),
            float(plan["limit_px"]),
            plan["order_type"],
        )
        if cloid is not None:
            return exchange.order(*args, reduce_only=True, cloid=cloid)
        return exchange.order(*args, reduce_only=True)

    def record_wait(wait_count: int, error_text: str) -> None:
        row["panic_reduce_action_limit_wait_seconds"] = GRID_EMERGENCY_ACTION_LIMIT_WAIT_SECONDS
        row["panic_reduce_action_limit_wait_at"] = now
        row["panic_reduce_action_limit_wait_count"] = wait_count
        row["panic_reduce_action_limit_wait_error"] = error_text

    result = submit_with_cumulative_action_limit_wait(
        submit_once,
        cache=cache,
        on_wait=record_wait,
    )
    audit_grid_action(
        "panic_reduce_submit" if audit_source == "panic" else "p0_chain_reduce_submit",
        coin=coin,
        side=order.get("side"),
        price=order.get("price"),
        size=order.get("size"),
        panic_ratio=order.get("panic_ratio"),
        panic_ratio_threshold=order.get("panic_ratio_threshold"),
        reduce_only=True,
        economic_chain_id=(
            order.get("economic_chain_id")
            or (str(cloid) if cloid is not None else None)
        ),
        birth_source=audit_source,
        grid_id=row.get("id"),
        result=result,
    )
    log_event(
        "grid_panic_reduce_order" if audit_source == "panic" else "grid_p0_chain_reduce_order",
        {"coin": coin, "side": order.get("side"), "result": result},
    )
    if result.get("status") != "ok":
        row["panic_reduce_error"] = str(result)
        row["panic_reduce_error_at"] = now
        return False
    statuses = result.get("response", {}).get("data", {}).get("statuses", [])
    for status in statuses:
        if not isinstance(status, dict):
            continue
        if status.get("error"):
            row["panic_reduce_error"] = str(status["error"])
            row["panic_reduce_error_at"] = now
            return False
        if isinstance(status.get("filled"), dict):
            filled = status["filled"]
            order["oid"] = int(filled.get("oid", 0))
            order["status"] = "filled"
            order["filled_at"] = now
            order["last_submit_status"] = status
            filled_size = decimal_or_none(filled.get("totalSz", filled.get("sz")))
            if filled_size is not None and filled_size > 0:
                order["filled_size"] = decimal_to_plain(filled_size)
            filled_avg_px = decimal_or_none(filled.get("avgPx"))
            if filled_avg_px is not None and filled_avg_px > 0:
                order["filled_avg_px"] = decimal_to_plain(filled_avg_px)
            return True
        if isinstance(status.get("resting"), dict):
            row["panic_reduce_error"] = f"panic IOC unexpectedly rested: {status}"
            row["panic_reduce_error_at"] = now
            return False
    row["panic_reduce_error"] = f"panic reduce response did not include an order id: {result}"
    row["panic_reduce_error_at"] = now
    return False


def apply_panic_reversal_submit_status(order: dict[str, Any], status: Any, now: int) -> bool:
    order["last_submit_status"] = status
    if not isinstance(status, dict):
        order["status"] = GRID_REPLACEMENT_PAUSE_STATUS
        order["oid"] = None
        order["last_error"] = f"panic reversal response was invalid: {status}"
        order["paused_at"] = now
        return False
    if status.get("error"):
        order["status"] = GRID_REPLACEMENT_PAUSE_STATUS
        order["oid"] = None
        order["last_error"] = str(status["error"])
        order["paused_at"] = now
        return False
    resting = status.get("resting")
    if isinstance(resting, dict):
        order["oid"] = int(resting.get("oid", 0))
        order["status"] = "active"
        order["submitted_at"] = now
        return True
    filled = status.get("filled")
    if isinstance(filled, dict):
        order["oid"] = int(filled.get("oid", 0))
        order["status"] = "filled"
        order["filled_at"] = now
        order["replacement_pending"] = True
        return True
    order["status"] = GRID_REPLACEMENT_PAUSE_STATUS
    order["oid"] = None
    order["last_error"] = f"panic reversal response did not include an order id: {status}"
    order["paused_at"] = now
    return False


def cancel_unbacked_panic_reversal(
    exchange: Any,
    coin: str,
    order: dict[str, Any],
    now: int,
    cache: dict[str, Any] | None,
) -> bool:
    if str(order.get("status")) != "active" or not order.get("oid"):
        return True
    order.pop("replace_never_cancel", None)
    try:
        cancelled = cancel_grid_entries(
            exchange,
            coin,
            [order],
            now,
            "cancelled_panic_unbacked",
            cache=cache,
            raise_on_unconfirmed=True,
            preserve_active_floor=False,
        )
    except (GridActionBudgetUnavailable, RuntimeError) as exc:
        order["status"] = GRID_PENDING_CANCEL_STATUS
        order["panic_reversal_unbacked"] = True
        order["panic_reversal_cancel_error"] = str(exc)
        order["pending_cancel_at"] = now
        return False
    return cancelled == 1


def resize_active_panic_reversal(
    exchange: Any,
    coin: str,
    order: dict[str, Any],
    size: Decimal,
    now: int,
    cache: dict[str, Any] | None,
) -> bool:
    plan = order.get("plan")
    if not isinstance(plan, dict) or str(order.get("status")) != "active" or not order.get("oid"):
        set_grid_order_size_exact(order, size)
        return False
    reserve_grid_exchange_actions(cache)
    result = exchange.modify_order(
        int(order["oid"]),
        coin,
        bool(plan["is_buy"]),
        float(size),
        float(plan["limit_px"]),
        {"limit": {"tif": "Gtc"}},
        reduce_only=bool(plan.get("reduce_only", False)),
    )
    audit_grid_action(
        "panic_reversal_resize",
        coin=coin,
        oid=order.get("oid"),
        size=decimal_to_plain(size),
        result=result,
    )
    statuses = result.get("response", {}).get("data", {}).get("statuses", []) if isinstance(result, dict) else []
    status = statuses[0] if result.get("status") == "ok" and statuses else None
    if status is not None and not (isinstance(status, dict) and status.get("error")):
        set_grid_order_size_exact(order, size)
        order["panic_reversal_resized_at"] = now
        return apply_panic_reversal_submit_status(order, status, now)
    order["panic_reversal_resize_error"] = str(result)
    old_oid = order.get("oid")
    if cancel_unbacked_panic_reversal(exchange, coin, order, now, cache):
        order["replace_never_cancel"] = True
        order["status"] = GRID_REPLACEMENT_PAUSE_STATUS
        order["oid"] = None
        order["paused_at"] = now
        order["panic_reversal_resubmit_after_resize_oid"] = old_oid
        set_grid_order_size_exact(order, size)
    return False


def submit_grid_panic_pair(
    exchange: Any,
    coin: str,
    panic_order: dict[str, Any],
    reversal_order: dict[str, Any],
    now: int,
    row: dict[str, Any],
    cache: dict[str, Any] | None = None,
    open_orders: list[dict[str, Any]] | None = None,
) -> tuple[bool, bool]:
    panic_plan = panic_order.get("plan")
    reversal_plan = reversal_order.get("plan")
    if not isinstance(panic_plan, dict) or not isinstance(reversal_plan, dict):
        return False, False
    set_grid_order_tif(reversal_order, "Gtc")
    reserve_grid_exchange_actions(cache, 2)
    requests = [order_plan_request(panic_plan), order_plan_request(reversal_plan)]
    result = exchange.bulk_orders(requests, grouping="na")
    audit_grid_action(
        "panic_pair_submit",
        coin=coin,
        panic_price=panic_order.get("price"),
        panic_side=panic_order.get("side"),
        reversal_price=reversal_order.get("price"),
        size=panic_order.get("size"),
        panic_ratio=panic_order.get("panic_ratio"),
        panic_ratio_threshold=panic_order.get("panic_ratio_threshold"),
        result=result,
    )
    log_event("grid_panic_pair_orders", {"coin": coin, "requests": requests, "result": result})
    if result.get("status") != "ok":
        row["panic_reduce_error"] = str(result)
        row["panic_reduce_error_at"] = now
        return False, False
    statuses = result.get("response", {}).get("data", {}).get("statuses", [])
    if not isinstance(statuses, list) or len(statuses) != 2:
        row["panic_reduce_error"] = f"panic pair response statuses mismatch: {result}"
        row["panic_reduce_error_at"] = now
        return False, False

    reversal_submitted = apply_panic_reversal_submit_status(reversal_order, statuses[1], now)
    panic_status = statuses[0]
    if not isinstance(panic_status, dict) or panic_status.get("error") or not isinstance(panic_status.get("filled"), dict):
        row["panic_reduce_error"] = str(
            panic_status.get("error") if isinstance(panic_status, dict) and panic_status.get("error") else panic_status
        )
        row["panic_reduce_error_at"] = now
        if reversal_submitted and str(reversal_order.get("status")) == "active":
            cancelled = cancel_unbacked_panic_reversal(exchange, coin, reversal_order, now, cache)
            return False, not cancelled
        if reversal_submitted and str(reversal_order.get("status")) == "filled":
            reversal_order["panic_reversal_panic_retry_at"] = now
            if submit_grid_panic_reduce(exchange, coin, panic_order, now, row, cache):
                reversal_order["panic_reversal_panic_retry_succeeded"] = True
                return True, True
            reversal_order.pop("replace_never_cancel", None)
            reversal_order["panic_reversal_unbacked_filled"] = True
            return False, True
        return False, False

    filled = panic_status["filled"]
    panic_order["oid"] = int(filled.get("oid", 0))
    panic_order["status"] = "filled"
    panic_order["filled_at"] = now
    panic_order["last_submit_status"] = panic_status
    filled_size = decimal_or_none(filled.get("totalSz", filled.get("sz"))) or decimal_or_none(panic_order.get("size"))
    if filled_size is None or filled_size <= 0:
        row["panic_reduce_error"] = f"panic pair fill did not include a positive size: {panic_status}"
        row["panic_reduce_error_at"] = now
        return False, reversal_submitted
    panic_order["filled_size"] = decimal_to_plain(filled_size)
    requested_size = decimal_or_none(reversal_order.get("size"))
    if requested_size != filled_size:
        if reversal_submitted and str(reversal_order.get("status")) == "active":
            reversal_submitted = resize_active_panic_reversal(
                exchange,
                coin,
                reversal_order,
                filled_size,
                now,
                cache,
            )
        elif reversal_submitted and str(reversal_order.get("status")) == "filled":
            reversal_order["panic_reversal_partial_fill_mismatch"] = {
                "panic_filled_size": decimal_to_plain(filled_size),
                "reversal_size": decimal_to_plain(requested_size or Decimal("0")),
            }
        else:
            set_grid_order_size_exact(reversal_order, filled_size)
    if reversal_submitted and str(reversal_order.get("status")) == "active":
        record_submitted_open_grid_order(
            open_orders,
            coin,
            reversal_order,
            int(reversal_order.get("oid") or 0),
            now,
        )
    return True, True


def prepare_grid_cancel_entries(
    row: dict[str, Any] | None,
    entries: list[dict[str, Any]],
    now: int,
    note: str,
    current_mid: Decimal | None,
    cache: dict[str, Any] | None,
) -> tuple[list[dict[str, Any]], int]:
    if row is None or current_mid is None:
        return entries, 0
    rate = pending_cancel_rate(action_limit_deficit(cache))
    if rate is None:
        return entries, 0
    immediate: list[dict[str, Any]] = []
    deferred = 0
    for entry in entries:
        if not isinstance(entry, dict) or str(entry.get("status")) == GRID_PENDING_CANCEL_STATUS:
            continue
        if not grid_order_far_from_mid(entry, current_mid, rate):
            immediate.append(entry)
            continue
        entry["status"] = GRID_PENDING_CANCEL_STATUS
        entry["pending_cancel_reason"] = note
        entry["pending_cancel_at"] = now
        entry["pending_cancel_mid"] = decimal_to_plain(current_mid)
        entry["pending_cancel_rate"] = decimal_to_plain(rate)
        audit_grid_action(
            "pending_cancel_defer",
            coin=row.get("coin"),
            side=entry.get("side"),
            oid=entry.get("oid"),
            price=entry.get("price", entry.get("limit_px")),
            reason=note,
            deficit=action_limit_deficit(cache),
            pending_rate=decimal_to_plain(rate),
            phase=cache.get("grid_action_phase") if isinstance(cache, dict) else None,
        )
        deferred += 1
    return immediate, deferred


def preserve_grid_active_floor(
    row: dict[str, Any] | None,
    entries: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Never let worker maintenance cancel the last active order on a side."""
    if row is None:
        return entries
    allowed_ids: set[int] = {
        id(entry)
        for entry in entries
        if str(entry.get("side") or "") not in {"buy", "sell"}
    }
    for side in ("buy", "sell"):
        active = active_grid_entries(row, side)
        candidates = [
            entry
            for entry in entries
            if str(entry.get("side") or "") == side and id(entry) in {id(item) for item in active}
        ]
        allowed_count = max(0, len(active) - GRID_SURVIVAL_ACTIVE_ORDERS_PER_SIDE)
        if len(candidates) <= allowed_count:
            allowed_ids.update(id(entry) for entry in candidates)
            continue
        # When a bulk rule targets the whole side, retain the nearest candidate.
        candidates.sort(key=lambda entry: grid_entry_near_to_far_key(entry, side))
        allowed_ids.update(id(entry) for entry in candidates[len(candidates) - allowed_count :])
    return [entry for entry in entries if id(entry) in allowed_ids]


def cancel_grid_entries(
    exchange: Any,
    coin: str,
    entries: list[dict[str, Any]],
    now: int,
    note: str,
    row: dict[str, Any] | None = None,
    current_mid: Decimal | None = None,
    cache: dict[str, Any] | None = None,
    raise_on_unconfirmed: bool = False,
    consume_p1_budget: bool = False,
    preserve_active_floor: bool = True,
) -> int:
    entries = [entry for entry in entries if not grid_order_is_never_cancel(entry)]
    if preserve_active_floor:
        entries = preserve_grid_active_floor(row, entries)
    entries, deferred = prepare_grid_cancel_entries(row, entries, now, note, current_mid, cache)
    if deferred and isinstance(cache, dict):
        cache["pending_cancel_changed"] = True
    requests = []
    for entry in entries:
        try:
            requests.append({"coin": coin, "oid": int(entry["oid"])})
        except (KeyError, TypeError, ValueError):
            continue
    if not requests:
        return 0
    reserve_grid_exchange_actions(
        cache,
        len(requests),
        consume_p1_budget=consume_p1_budget,
    )
    result = exchange.bulk_cancel(requests)
    audit_grid_action(
        "grid_cancel",
        coin=coin,
        note=note,
        requests=requests,
        result=result,
        deficit=action_limit_deficit(cache),
        phase=cache.get("grid_action_phase") if isinstance(cache, dict) else None,
    )
    log_event("grid_cancel_entries", {"note": note, "requests": requests, "result": result})
    if result.get("status") != "ok":
        raise RuntimeError(f"Failed to cancel grid orders: {result}")
    cancelled, cancel_errors = successful_cancel_oids(result, requests)
    if cancel_errors:
        log_event("grid_cancel_entry_errors", {"note": note, "errors": cancel_errors})
        if raise_on_unconfirmed:
            raise RuntimeError("; ".join(cancel_errors))
    for entry in entries:
        try:
            oid = int(entry["oid"])
        except (KeyError, TypeError, ValueError):
            continue
        if oid in cancelled:
            entry["status"] = note
            entry["cancelled_at"] = now
            entry.pop("pending_cancel_reason", None)
            entry.pop("pending_cancel_at", None)
            entry.pop("pending_cancel_mid", None)
            entry.pop("pending_cancel_rate", None)
    return len(cancelled)


def cancel_grid_entries_with_p1_budget(
    exchange: Any,
    coin: str,
    entries: list[dict[str, Any]],
    now: int,
    note: str,
    cache: dict[str, Any] | None,
    row: dict[str, Any] | None = None,
    current_mid: Decimal | None = None,
) -> int:
    if isinstance(cache, dict) and cache.get("grid_action_phase") not in (
        None,
        GRID_ACTION_PHASE_P1_CANCELS,
        GRID_ACTION_PHASE_P1_WITHDRAWABLE,
    ):
        return 0
    entries = [entry for entry in entries if not grid_order_is_never_cancel(entry)]
    entries, deferred = prepare_grid_cancel_entries(row, entries, now, note, current_mid, cache)
    if deferred and isinstance(cache, dict):
        cache["pending_cancel_changed"] = True
    budget_tracked = p1_budget_tracked(cache)
    if budget_tracked:
        if not action_limit_p1_enabled(cache):
            return 0
        remaining = action_limit_p1_budget_remaining(cache) or 0
        if remaining <= 0:
            return 0
        entries = entries[:remaining]
    cancelled = cancel_grid_entries(
        exchange,
        coin,
        entries,
        now,
        note,
        row=row,
        current_mid=current_mid,
        cache=cache,
        consume_p1_budget=budget_tracked,
    )
    return cancelled


def grid_fill_time(entry: dict[str, Any]) -> int:
    fill = entry.get("fill")
    if isinstance(fill, dict):
        try:
            return int(fill.get("time") or 0)
        except (TypeError, ValueError):
            pass
    try:
        return int(entry.get("filled_at") or 0) * 1000
    except (TypeError, ValueError):
        return 0


def grid_fill_adds_risk(entry: dict[str, Any], position_size: Decimal) -> bool:
    fill = entry.get("fill")
    if isinstance(fill, dict):
        direction = str(fill.get("dir") or "").lower()
        if "open" in direction:
            return True
        if "close" in direction:
            return False
    return grid_order_would_add_risk(position_size, bool(entry.get("is_buy")))


def grid_entry_oid_key(entry: dict[str, Any]) -> str:
    fill = entry.get("fill")
    if isinstance(fill, dict) and fill.get("oid") is not None:
        return str(fill.get("oid"))
    for key in ("confirmed_filled_oid", "oid"):
        if entry.get(key) is not None:
            return str(entry.get(key))
    return ""


def recent_grid_filled_entries(row: dict[str, Any]) -> list[dict[str, Any]]:
    entries = [
        entry
        for entry in row.get("levels") or []
        if isinstance(entry, dict)
        and entry.get("side")
        and str(entry.get("status")) == "filled"
        and grid_entry_oid_key(entry)
    ]
    return sorted(entries, key=grid_fill_time)


def nearest_add_risk_grid_entry(row: dict[str, Any], side: str, position_size: Decimal) -> dict[str, Any] | None:
    entries = [
        entry
        for entry in active_grid_entries(row, side)
        if grid_order_would_add_risk(position_size, bool(entry.get("is_buy")))
        and not grid_order_is_never_cancel(entry)
    ]
    if not entries:
        return None
    return sorted(
        entries,
        key=lambda entry: decimal_or_none(entry.get("price", entry.get("limit_px"))) or Decimal("0"),
        reverse=side == "buy",
    )[0]


def append_add_risk_brake_history(row: dict[str, Any], event: dict[str, Any]) -> None:
    history = row.setdefault("add_risk_brakes", [])
    if not isinstance(history, list):
        history = []
        row["add_risk_brakes"] = history
    history.append(event)
    del history[:-GRID_LEVEL_HISTORY_MAX]


def prune_add_risk_brake_state(row: dict[str, Any], now: int) -> bool:
    changed = False
    if "add_risk_streak" in row:
        row.pop("add_risk_streak", None)
        changed = True

    try:
        last_at = int(row.get("last_add_risk_brake_at") or 0)
    except (TypeError, ValueError):
        last_at = 0
    if last_at and now - last_at > GRID_ADD_RISK_BRAKE_PAIR_RETENTION_SECONDS:
        row.pop("last_add_risk_brake_pair", None)
        row.pop("last_add_risk_brake_at", None)
        changed = True

    history = row.get("add_risk_brakes")
    if history is None:
        return changed
    if not isinstance(history, list):
        row.pop("add_risk_brakes", None)
        return True

    cutoff = now - GRID_ADD_RISK_BRAKE_HISTORY_RETENTION_SECONDS
    kept: list[dict[str, Any]] = []
    for event in history:
        if not isinstance(event, dict):
            changed = True
            continue
        try:
            event_at = int(event.get("at") or 0)
        except (TypeError, ValueError):
            event_at = 0
        if event_at >= cutoff:
            kept.append(event)
        else:
            changed = True
    kept = kept[-GRID_LEVEL_HISTORY_MAX:]
    if len(kept) != len(history):
        changed = True
    if kept:
        row["add_risk_brakes"] = kept
    else:
        row.pop("add_risk_brakes", None)
    return changed


def apply_grid_add_risk_brake(
    exchange: Any,
    coin: str,
    row: dict[str, Any],
    newly_filled: list[dict[str, Any]],
    position_size: Decimal,
    now: int,
) -> int:
    recent_filled = recent_grid_filled_entries(row)
    if len(recent_filled) < GRID_ADD_RISK_BRAKE_STREAK:
        return 0

    latest_pair = recent_filled[-GRID_ADD_RISK_BRAKE_STREAK:]
    latest_keys = [grid_entry_oid_key(entry) for entry in latest_pair]
    new_keys = {
        grid_entry_oid_key(entry)
        for entry in newly_filled
        if isinstance(entry, dict) and grid_entry_oid_key(entry)
    }
    if not any(key in new_keys for key in latest_keys):
        return 0

    pair_key = ":".join(latest_keys)
    if pair_key == str(row.get("last_add_risk_brake_pair") or ""):
        return 0

    sides = [str(entry.get("side") or "") for entry in latest_pair]
    adds_risk = [grid_fill_adds_risk(entry, position_size) for entry in latest_pair]
    if len(set(sides)) != 1 or sides[0] not in {"buy", "sell"} or not all(adds_risk):
        return 0

    side = sides[0]
    target = nearest_add_risk_grid_entry(row, side, position_size)
    event = {
        "at": now,
        "side": side,
        "trigger_oids": latest_keys,
        "threshold": GRID_ADD_RISK_BRAKE_STREAK,
        "mode": "latest_pair",
    }
    cancelled = 0
    if target is None:
        event["status"] = "skipped_no_active_add_risk_order"
    else:
        try:
            cancelled = cancel_grid_entries(exchange, coin, [target], now, "brake_near_add_risk", row=row)
        except RuntimeError as exc:
            target["brake_cancel_failed_at"] = now
            target["brake_cancel_error"] = str(exc)
            event.update(
                {
                    "status": "cancel_failed",
                    "cancelled_oid": target.get("oid"),
                    "cancelled_price": target.get("price", target.get("limit_px")),
                    "error": str(exc),
                }
            )
            row["last_add_risk_brake_pair"] = pair_key
            row["last_add_risk_brake_at"] = now
            append_add_risk_brake_history(row, event)
            return 0
        event.update(
            {
                "status": "cancelled" if cancelled else "cancel_failed",
                "cancelled_oid": target.get("oid"),
                "cancelled_price": target.get("price", target.get("limit_px")),
            }
        )
    row["last_add_risk_brake_pair"] = pair_key
    row["last_add_risk_brake_at"] = now
    append_add_risk_brake_history(row, event)
    return cancelled


def trim_excess_grid_entries(exchange: Any, coin: str, row: dict[str, Any], target_per_side: int, now: int) -> int:
    trimmed = 0
    for side in ("buy", "sell"):
        entries = active_grid_entries(row, side)
        unique_entries: list[dict[str, Any]] = []
        entries_by_oid: dict[int, list[dict[str, Any]]] = {}
        for entry in entries:
            try:
                oid = int(entry["oid"])
            except (KeyError, TypeError, ValueError):
                entry["status"] = "invalid_active_oid"
                entry["cancelled_at"] = now
                trimmed += 1
                continue
            if oid not in entries_by_oid:
                unique_entries.append(entry)
                entries_by_oid[oid] = []
            entries_by_oid[oid].append(entry)

        for oid_entries in entries_by_oid.values():
            for duplicate in oid_entries[1:]:
                duplicate["status"] = "duplicate_active_oid"
                duplicate["cancelled_at"] = now
                trimmed += 1

    return trimmed


def prioritize_grid_entry_for_restore(levels: list[dict[str, Any]], entry: dict[str, Any]) -> bool:
    for index, candidate in enumerate(levels):
        if id(candidate) != id(entry):
            continue
        if index == 0:
            return False
        levels.insert(0, levels.pop(index))
        return True
    return False


def paused_replacement_restore_entries_near_first(
    levels: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Scan restorable replacements near-to-far without changing side fairness."""
    ordered = list(levels)
    for side in ("buy", "sell"):
        indexes = [
            index
            for index, entry in enumerate(ordered)
            if isinstance(entry, dict)
            and str(entry.get("side") or "") == side
            and bool(entry.get("replacement_order"))
            and str(entry.get("status") or "") in GRID_PAUSED_STATUSES
        ]
        side_entries = sorted(
            (ordered[index] for index in indexes),
            key=lambda entry: grid_entry_near_to_far_key(entry, side),
        )
        for index, entry in zip(indexes, side_entries):
            ordered[index] = entry
    return ordered


def reduce_side_for_position(position_size: Decimal) -> str | None:
    if position_size > 0:
        return "sell"
    if position_size < 0:
        return "buy"
    return None


def grid_effectively_at_limit(
    row: dict[str, Any],
    asset: dict[str, Any],
    side: str,
    reference_px: Decimal,
    position_size: Decimal,
    position_value: Decimal,
    max_position_value: Decimal,
    policy: str,
) -> bool:
    gap_key = "topup_buy_gap" if side == "buy" else "topup_sell_gap"
    gap = Decimal(str(row.get(gap_key) or row["gap_rate"]))
    is_buy = side == "buy"
    sz_decimals = int(row.get("sz_decimals") or asset["szDecimals"])
    price = rounded_perp_price_outward(
        reference_px * (Decimal("1") - gap if is_buy else Decimal("1") + gap),
        sz_decimals,
        is_buy=is_buy,
    )
    if price <= 0:
        return position_value >= max_position_value
    size_key = "topup_buy_size" if is_buy else "topup_sell_size"
    size = Decimal(str(row.get(size_key) or row.get("base_buy_size" if is_buy else "base_sell_size") or "0"))
    if size <= 0:
        return position_value >= max_position_value
    min_notional = Decimal(str(row.get("min_order_value") or "10"))
    size = grid_size_for_min_notional(size, price, sz_decimals, min_notional)
    order_notional = size * price
    min_position_value = Decimal(str(row.get("min_position_value") or "0"))
    return not grid_order_allowed_by_max(
        position_size,
        position_value,
        is_buy,
        order_notional,
        max_position_value,
        policy,
        min_position_value,
    )


def near_grid_orders_if_stale(
    row: dict[str, Any],
    coin: str,
    asset: dict[str, Any],
    side: str,
    reference_px: Decimal,
    position_size: Decimal,
    policy: str,
) -> list[dict[str, Any]]:
    gap = Decimal(str(row["gap_rate"]))
    sz_decimals = int(row.get("sz_decimals") or asset["szDecimals"])
    is_buy = side == "buy"
    if grid_order_would_add_risk(position_size, is_buy):
        return []

    nearest_px = nearest_active_price(row, side)
    if nearest_px is None:
        return []
    stale_threshold = (
        Decimal("1") - gap * GRID_NEAR_REGRID_STALE_GAP_MULTIPLE
        if is_buy
        else Decimal("1") + gap * GRID_NEAR_REGRID_STALE_GAP_MULTIPLE
    )
    if is_buy and nearest_px >= reference_px * stale_threshold:
        return []
    if not is_buy and nearest_px <= reference_px * stale_threshold:
        return []

    reduce_only = grid_order_should_reduce_only(position_size, is_buy, policy)
    entries: list[dict[str, Any]] = []
    for gap_multiple in (GRID_NEAR_REGRID_TARGET_GAP_MULTIPLE,):
        multiplier = Decimal("1") - gap * gap_multiple if is_buy else Decimal("1") + gap * gap_multiple
        target_px = rounded_perp_price_outward(reference_px * multiplier, sz_decimals, is_buy=is_buy)
        if target_px > 0:
            entries.append(grid_order_entry(row, coin, asset, is_buy, target_px, reduce_only))
    return entries




def prune_done_rows(rows: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], bool]:
    cutoff = int(time.time()) - DONE_RETENTION_DAYS * 24 * 60 * 60
    kept: list[dict[str, Any]] = []
    recent_done: list[dict[str, Any]] = []

    for row in rows:
        if row.get("status") != "done":
            kept.append(row)
            continue
        done_at = int(row.get("done_at") or row.get("updated_at") or 0)
        if done_at >= cutoff:
            recent_done.append(row)

    if len(recent_done) > DONE_RETENTION_MAX:
        recent_done = sorted(
            recent_done,
            key=lambda item: int(item.get("done_at") or item.get("updated_at") or 0),
        )[-DONE_RETENTION_MAX:]

    pruned = kept + recent_done
    return pruned, len(pruned) != len(rows)


def prune_cancelled_grid_rows(rows: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], bool]:
    pruned = [
        row
        for row in rows
        if not (
            isinstance(row, dict)
            and row.get("type") == "grid"
            and row.get("status") == "cancelled"
        )
    ]
    return pruned, len(pruned) != len(rows)


def grid_level_updated_at(entry: dict[str, Any]) -> int:
    for key in (
        "near_far_rebalance_target_at",
        "submitted_at",
        "recovered_at",
        "filled_at",
        "cancelled_at",
        "skipped_at",
        "paused_at",
        "resized_min_notional_at",
        "resized_min_retry_at",
    ):
        value = entry.get(key)
        if value is None:
            continue
        try:
            return int(value)
        except (TypeError, ValueError):
            continue
    return 0


def grid_paused_dedupe_key(entry: dict[str, Any]) -> tuple[str, str, str, bool]:
    return (
        str(entry.get("side")),
        str(entry.get("price", entry.get("limit_px", ""))),
        str(entry.get("size", "")),
        bool(entry.get("reduce_only", False)),
    )


def replacement_pause_keep_score(entry: dict[str, Any]) -> tuple[int, int]:
    status = str(entry.get("status", ""))
    status_priority = {
        GRID_REPLACEMENT_PAUSE_STATUS: 4,
        "paused_margin": 3,
        "skipped_account_margin": 3,
        "paused_limit": 2,
        GRID_ACTIVE_CAP_PAUSE_STATUS: 2,
        "refresh_reduce_only": 2,
        GRID_ACTION_LIMIT_PAUSE_STATUS: 1,
        "paused_action_rate_limit": 1,
    }.get(status, 0)
    return status_priority, grid_level_updated_at(entry)


def dedupe_paused_replacement_orders(entries: list[dict[str, Any]]) -> list[dict[str, Any]]:
    kept_by_key: dict[tuple[str, str, str, bool], dict[str, Any]] = {}
    for entry in entries:
        if grid_order_is_never_cancel(entry):
            continue
        key = grid_paused_dedupe_key(entry)
        current = kept_by_key.get(key)
        if current is None or replacement_pause_keep_score(entry) > replacement_pause_keep_score(current):
            kept_by_key[key] = entry
    return [
        entry
        for entry in entries
        if grid_order_is_never_cancel(entry)
        or kept_by_key.get(grid_paused_dedupe_key(entry)) is entry
    ]


def prune_grid_levels(row: dict[str, Any]) -> bool:
    if row.get("type") != "grid":
        return False
    levels = row.get("levels")
    if not isinstance(levels, list):
        return False
    if int(row.get("grid_lifecycle_version") or 0) >= GRID_LIFECYCLE_VERSION:
        kept = [
            entry
            for entry in levels
            if not isinstance(entry, dict)
            or is_reconciled_history(entry)
            or (
                str(entry.get("status") or "") not in {
                    "cancelled",
                    "discarded",
                    "filled_replaced",
                    "skipped_account_margin",
                    "skipped_post_only",
                    "skipped_exchange_reject",
                }
                and not (
                    str(entry.get("status") or "") == "filled"
                    and not bool(entry.get("replacement_pending"))
                )
            )
        ]
        if len(kept) == len(levels):
            return False
        row["levels"] = kept
        row["history_pruned_at"] = int(time.time())
        return True

    live_statuses = {
        "active",
        "pending",
        "recovery_deferred",
        GRID_PENDING_CANCEL_STATUS,
    }
    live_levels: list[dict[str, Any]] = []
    paused_levels: list[dict[str, Any]] = []
    history_levels: list[dict[str, Any]] = []
    passthrough: list[Any] = []

    for entry in levels:
        if not isinstance(entry, dict) or not entry.get("side"):
            passthrough.append(entry)
            continue
        if is_reconciled_history(entry):
            passthrough.append(entry)
            continue
        status = str(entry.get("status", "active"))
        if status == "cancelled":
            continue
        if status in live_statuses:
            live_levels.append(entry)
        elif status in GRID_PAUSED_STATUSES:
            paused_levels.append(entry)
        else:
            history_levels.append(entry)

    target_per_side = int(row.get("target_orders_per_side") or GRID_TARGET_ORDERS_PER_SIDE)
    active_counts = {
        side: len(active_grid_oids(row, side))
        for side in ("buy", "sell")
    }
    kept_paused: list[dict[str, Any]] = dedupe_paused_replacement_orders(
        [entry for entry in paused_levels if bool(entry.get("replacement_order"))]
    )
    for side in ("buy", "sell"):
        keep_count = max(0, target_per_side - active_counts[side])
        if keep_count == 0:
            continue
        side_paused = sorted(
            (
                entry
                for entry in paused_levels
                if str(entry.get("side")) == side and not bool(entry.get("replacement_order"))
            ),
            key=grid_level_updated_at,
            reverse=True,
        )
        seen: set[tuple[str, str, str, bool]] = set()
        side_kept = 0
        for entry in side_paused:
            key = grid_paused_dedupe_key(entry)
            if key in seen:
                continue
            seen.add(key)
            kept_paused.append(entry)
            side_kept += 1
            if side_kept >= keep_count:
                break

    history_levels = sorted(history_levels, key=grid_level_updated_at)[-GRID_LEVEL_HISTORY_MAX:]
    pruned_levels = passthrough + live_levels + kept_paused + history_levels
    if len(pruned_levels) == len(levels):
        return False
    row["levels"] = pruned_levels
    row["history_pruned_at"] = int(time.time())
    return True


def prune_grid_level_history(rows: list[dict[str, Any]]) -> bool:
    changed = False
    for row in rows:
        changed = prune_grid_levels(row) or changed
    return changed


def save_worker_progress(rows: list[dict[str, Any]], changed: bool) -> bool:
    if changed:
        save_server_batch(rows)
    return False


def reconcile_cached_grid_open_orders(
    rows: list[dict[str, Any]],
    active_grid_indexes: list[int],
    grid_cache: dict[str, Any],
) -> None:
    """Keep the worker-level open-order snapshot consistent with our own actions.

    The exchange snapshot is intentionally fetched once per worker run. Orders
    that this worker cancelled are removed here, while newly submitted orders
    are already appended by ``record_submitted_open_grid_order``.
    """
    current_tracked_oids: set[int] = set()
    for index in active_grid_indexes:
        current_tracked_oids.update(grid_batch_open_oids(rows[index]))
    previous_tracked_oids = grid_cache.setdefault("tracked_grid_open_oids", current_tracked_oids.copy())
    removed_oids = previous_tracked_oids - current_tracked_oids
    if removed_oids:
        for open_orders in grid_cache.get("open_orders", {}).values():
            if isinstance(open_orders, list):
                retained: list[dict[str, Any]] = []
                for order in open_orders:
                    if not isinstance(order, dict):
                        continue
                    try:
                        oid = int(order.get("oid", -1))
                    except (TypeError, ValueError):
                        oid = -1
                    if oid not in removed_oids:
                        retained.append(order)
                open_orders[:] = retained
    grid_cache["tracked_grid_open_oids"] = current_tracked_oids


def submit_grid_limit_chase_market(
    exchange: Any,
    coin: str,
    order: dict[str, Any],
    now: int,
    row: dict[str, Any],
    cache: dict[str, Any] | None = None,
) -> bool:
    plan = order.get("plan")
    if not isinstance(plan, dict):
        return False
    def submit_once() -> Any:
        reserve_grid_exchange_actions(cache)
        return exchange.order(
            coin,
            bool(plan["is_buy"]),
            float(plan["size"]),
            float(plan["limit_px"]),
            plan["order_type"],
            reduce_only=bool(plan.get("reduce_only")),
        )

    def record_wait(wait_count: int, error_text: str) -> None:
        row["limit_chase_market_action_limit_wait_seconds"] = GRID_EMERGENCY_ACTION_LIMIT_WAIT_SECONDS
        row["limit_chase_market_action_limit_wait_at"] = now
        row["limit_chase_market_action_limit_wait_count"] = wait_count
        row["limit_chase_market_action_limit_wait_error"] = error_text

    result = submit_with_cumulative_action_limit_wait(
        submit_once,
        cache=cache,
        on_wait=record_wait,
    )
    audit_grid_action(
        "limit_chase_market_submit",
        coin=coin,
        side=order.get("side"),
        price=order.get("price"),
        size=order.get("size"),
        reduce_only=bool(plan.get("reduce_only")),
        result=result,
    )
    if not isinstance(result, dict) or result.get("status") != "ok":
        row["limit_chase_error"] = str(result)
        row["limit_chase_error_at"] = now
        return False
    statuses = result.get("response", {}).get("data", {}).get("statuses", [])
    for status in statuses:
        if not isinstance(status, dict):
            continue
        if status.get("error"):
            row["limit_chase_error"] = str(status["error"])
            row["limit_chase_error_at"] = now
            return False
        filled = status.get("filled")
        if not isinstance(filled, dict):
            continue
        order["oid"] = int(filled.get("oid", 0))
        order["status"] = "filled"
        order["filled_at"] = now
        order["last_submit_status"] = status
        filled_size = decimal_or_none(filled.get("totalSz", filled.get("sz")))
        if filled_size is not None and filled_size > 0:
            order["filled_size"] = decimal_to_plain(filled_size)
        filled_avg_px = decimal_or_none(filled.get("avgPx"))
        if filled_avg_px is not None and filled_avg_px > 0:
            order["filled_avg_px"] = decimal_to_plain(filled_avg_px)
        row.pop("limit_chase_error", None)
        row.pop("limit_chase_error_at", None)
        return True
    row["limit_chase_error"] = f"limit chase market response did not include a fill: {result}"
    row["limit_chase_error_at"] = now
    return False


def run_grid_limit_chase_p3(cache: dict[str, Any]) -> bool:
    candidates = cache.get("limit_chase_candidates")
    if (
        not cache.get("limit_chase_p1_completed")
        or not isinstance(candidates, list)
        or not candidates
    ):
        return False
    candidate = random.choice(candidates)
    row = candidate.get("row") if isinstance(candidate, dict) else None
    if not isinstance(row, dict) or not grid_row_recoverable_from_error(row):
        return False
    cache["api_stat_context"] = str(row.get("coin") or "-")

    network = str(row.get("network") or "mainnet")
    timeout = float(row.get("timeout") or 20)
    raw_coin = batch_row_raw_coin(row)
    dex = str(row.get("dex") or "")
    client_key = (network, timeout, dex)
    client_cache = cache.setdefault("clients", {})
    if client_key not in client_cache:
        client_cache[client_key] = build_worker_clients(cache, network, timeout, raw_coin)
    info, exchange, account, _signer, _role = client_cache[client_key]
    clear_info_cache(info)
    coin, asset = resolve_perp_asset(info, raw_coin)
    mids = info.all_mids(dex)
    current_mid = Decimal(str(mids[coin]))

    user_state = info.user_state(account, dex=dex)
    cache.setdefault("user_states", {})[(network, account, dex)] = user_state
    current_position = find_current_position_from_state(user_state, coin)
    if current_position is None:
        position_size = Decimal("0")
        position_value = Decimal("0")
    else:
        position_size = Decimal(str(current_position.get("szi", "0")))
        position_value = decimal_or_none(current_position.get("positionValue"))
        if position_value is None:
            position_value = abs(position_size * current_mid)
        else:
            position_value = abs(position_value)

    spot_states = cache.setdefault("spot_user_states", {})
    spot_states.pop((network, account), None)
    spot_withdrawable_state = account_spot_withdrawable(info, account, network, cache)
    withdrawable = spot_withdrawable_state[0] if spot_withdrawable_state is not None else None
    row["limit_chase_checked_at"] = int(time.time())
    row["limit_chase_startup_position_value"] = candidate.get("startup_position_value")
    row["limit_chase_position_value"] = decimal_to_plain(
        signed_position_value(position_size, position_value)
    )
    row["limit_chase_withdrawable"] = decimal_to_plain(withdrawable) if withdrawable is not None else None

    is_buy = grid_limit_chase_direction(row, position_size, position_value)
    if is_buy is None:
        row["limit_chase_status"] = "skipped_back_within_limit"
        return True
    reduction_mode = (
        (is_buy and position_size < 0)
        or (not is_buy and position_size > 0)
    )
    if not reduction_mode:
        return False
    sz_decimals = int(row.get("sz_decimals") or asset["szDecimals"])
    reduction_target = grid_limit_chase_reduction_target_size(
        row,
        position_size,
        position_value,
        current_mid,
        is_buy,
        sz_decimals,
    )
    market_order = build_grid_limit_chase_market_order(
        exchange,
        row,
        coin,
        asset,
        current_mid,
        is_buy,
        max_size=abs(position_size),
        target_size=reduction_target,
    )
    if market_order is None:
        row["limit_chase_status"] = "skipped_invalid_market_order"
        return True
    isolated_leverage_ready: set[str] = set()

    now = int(row["limit_chase_checked_at"])
    if not submit_grid_limit_chase_market(exchange, coin, market_order, now, row, cache):
        row["limit_chase_status"] = "failed_market"
        return True

    filled_size = decimal_or_none(market_order.get("filled_size")) or decimal_or_none(market_order.get("size"))
    filled_avg_px = decimal_or_none(market_order.get("filled_avg_px"))
    replacement_anchor_price = filled_avg_px or current_mid
    replacement_anchor_source = "market_fill" if filled_avg_px is not None else "mid_fallback"
    row["limit_chase_fill_price"] = decimal_to_plain(replacement_anchor_price)
    row["limit_chase_replacement_anchor_source"] = replacement_anchor_source
    replacement = limit_chase_replacement_order_from_market(
        row,
        coin,
        asset,
        replacement_anchor_price,
        is_buy,
        filled_size or Decimal("0"),
        replacement_anchor_source,
    )
    if replacement is None:
        row["limit_chase_status"] = "market_filled_replacement_invalid"
        return True

    levels = row.setdefault("levels", [])
    open_orders = cache.setdefault("open_orders", {}).setdefault((network, account, dex), [])
    def submit_replacement_once() -> bool:
        return submit_grid_order_entry(
            exchange,
            coin,
            replacement,
            now,
            row,
            asset,
            position_size,
            position_value,
            "limit",
            False,
            isolated_leverage_ready,
            True,
            margin_blocked_sides=None,
            open_orders=open_orders,
            cache=cache,
            bypass_margin_controls=True,
        )

    def record_replacement_wait(wait_count: int, error_text: str) -> None:
        replacement["limit_chase_replacement_action_limit_wait_seconds"] = (
            GRID_EMERGENCY_ACTION_LIMIT_WAIT_SECONDS
        )
        replacement["limit_chase_replacement_action_limit_wait_at"] = now
        replacement["limit_chase_replacement_action_limit_wait_count"] = wait_count
        replacement["limit_chase_replacement_action_limit_wait_error"] = error_text

    try:
        replacement_submitted = submit_with_cumulative_action_limit_wait(
            submit_replacement_once,
            cache=cache,
            on_wait=record_replacement_wait,
        )
    except Exception as exc:
        replacement["last_error"] = str(exc)
        replacement["limit_chase_replacement_error_at"] = now
        replacement_submitted = False
    if not replacement_submitted:
        preserve_replacement_order(levels, replacement, now, "limit_chase_submit_failed")
    elif replacement not in levels:
        levels.append(replacement)

    row["limit_chase_status"] = "submitted" if replacement_submitted else "market_filled_replacement_paused"
    row["limit_chase_side"] = market_order["side"]
    row["limit_chase_size"] = market_order["size"]
    row["limit_chase_price"] = market_order["price"]
    row["limit_chase_replacement_price"] = replacement["price"]
    row["limit_chase_at"] = now
    row["updated_at"] = now
    row["note"] = f"{row.get('note') or 'grid maintained'}; limit_chase={row['limit_chase_status']}"
    return True


def migrate_legacy_grid_position_limit_mode(row: dict[str, Any]) -> bool:
    """Canonicalize legacy abs/long/short bounds as an equivalent signed limit."""
    policy = grid_limit_policy_from_row(row)
    if policy == "limit":
        return False
    minimum = Decimal(str(row.get("min_position_value") or "0"))
    maximum = Decimal(str(row.get("max_position_value") or "0"))
    lower_bound, upper_bound = grid_position_bounds(policy, minimum, maximum)
    row["position_limit_mode"] = "limit"
    row["min_position_value"] = decimal_to_plain(lower_bound)
    row["max_position_value"] = decimal_to_plain(upper_bound)
    row.pop("max_position_mode", None)
    return True


def migrate_grid_lifecycle(row: dict[str, Any], now: int) -> bool:
    """Move a saved grid into the finite-chain lifecycle without reviving old controls."""
    changed = migrate_legacy_grid_position_limit_mode(row)
    if int(row.get("grid_lifecycle_version") or 0) >= GRID_LIFECYCLE_VERSION:
        return changed
    levels = row.setdefault("levels", [])
    migrated_levels: list[Any] = []
    for entry in levels:
        if not isinstance(entry, dict) or not entry.get("side"):
            migrated_levels.append(entry)
            continue
        status = str(entry.get("status") or "active")
        entry.pop("replace_never_cancel", None)
        entry.pop("panic_reversal_order", None)
        entry.pop("limit_chase_replacement", None)
        if status.startswith("paused_") or status in GRID_PAUSED_STATUSES:
            entry["legacy_pause_status"] = status
            entry["status"] = GRID_LEGACY_PAUSE_STATUS
            entry["oid"] = None
            entry["grid_leg"] = 1
            entry["legacy_pause_migrated_at"] = now
            migrated_levels.append(entry)
            changed = True
            continue
        if status in {"active", "pending", "recovery_deferred", GRID_PENDING_CANCEL_STATUS}:
            entry["status"] = "active"
            entry["grid_leg"] = 0
            migrated_levels.append(entry)
            changed = True
            continue
        if status == "filled" and not bool(entry.get("replacement_pending")):
            # Persisted filled rows are history, not fresh chain debt.  Only an
            # explicit replacement_pending marker may carry a fill into P2.
            changed = True
            continue
        if bool(entry.get("replacement_pending")):
            entry.setdefault("grid_leg", 0)
            changed = True
        migrated_levels.append(entry)
    row["levels"] = migrated_levels
    row["grid_lifecycle_version"] = GRID_LIFECYCLE_VERSION
    row["grid_lifecycle_migrated_at"] = now
    row.pop("target_orders_per_side", None)
    row.pop("margin_pauses", None)
    initialize_lifecycle_iterations(row)
    return True


def lifecycle_leg(entry: dict[str, Any]) -> int:
    try:
        return 1 if int(entry.get("grid_leg") or 0) == 1 else 0
    except (TypeError, ValueError):
        return 0


def lifecycle_iteration(entry: dict[str, Any]) -> int:
    try:
        return max(0, int(entry.get("iteration") or 0))
    except (TypeError, ValueError):
        return 0


def initialize_lifecycle_iterations(row: dict[str, Any]) -> bool:
    """Persist iteration=0 for pre-counter grid entries."""
    changed = False
    for entry in row.get("levels") or []:
        if not isinstance(entry, dict) or not entry.get("side"):
            continue
        iteration = lifecycle_iteration(entry)
        if entry.get("iteration") != iteration:
            entry["iteration"] = iteration
            changed = True
    return changed


def lifecycle_active_price_too_close(
    row: dict[str, Any],
    side: str,
    price: Decimal,
    *,
    exclude: dict[str, Any] | None = None,
) -> bool:
    gap = p2_replacement_dynamic_gap(exclude) or Decimal(str(row["gap_rate"]))
    threshold = price * gap * GRID_ALO_SPACING_MULTIPLIER
    for entry in row.get("levels") or []:
        if not isinstance(entry, dict) or entry is exclude:
            continue
        if str(entry.get("status") or "") not in {"active", "pending"}:
            continue
        if str(entry.get("side") or "") != side:
            continue
        existing = decimal_or_none(entry.get("price", entry.get("limit_px")))
        if existing is not None and existing > 0 and abs(existing - price) <= threshold:
            return True
    return False


def lifecycle_was_confirmed_resting(entry: dict[str, Any]) -> bool:
    """A fully filled limit order that previously rested filled at its saved limit."""
    submit_status = entry.get("last_submit_status")
    resting = submit_status.get("resting") if isinstance(submit_status, dict) else None
    if not isinstance(resting, dict):
        return False
    resting_oid = resting.get("oid")
    entry_oid = entry.get("oid")
    if resting_oid is None or entry_oid is None:
        return True
    try:
        return int(resting_oid) == int(entry_oid)
    except (TypeError, ValueError):
        return False


def lifecycle_fill_price_size(entry: dict[str, Any]) -> tuple[Decimal | None, Decimal | None]:
    fill = entry.get("fill")
    if isinstance(fill, dict):
        price = decimal_or_none(fill.get("avgPx", fill.get("px")))
        size = decimal_or_none(fill.get("totalSz", fill.get("sz")))
    else:
        price = None
        size = None
    price = price or decimal_or_none(entry.get("filled_avg_px"))
    # Once an order is confirmed resting, a later full fill executes at that
    # resting limit.  This fallback is deliberately unavailable to an IOC or
    # a GTC that crossed immediately, whose avgPx must come from fill details.
    if price is None and lifecycle_was_confirmed_resting(entry):
        price = decimal_or_none(entry.get("price", entry.get("limit_px")))
    size = size or decimal_or_none(entry.get("filled_size")) or decimal_or_none(entry.get("size"))
    return price, size


def lifecycle_p8_fill_size_for_chain(
    entry: dict[str, Any], chain_id: str, total_filled_size: Decimal | None = None
) -> Decimal | None:
    """Return the fill quantity allocated to one chain inside a P8 bundle."""
    if total_filled_size is None:
        total_filled_size = lifecycle_fill_price_size(entry)[1]
    allocations = entry.get("p8_chain_allocations")
    if not isinstance(allocations, list) or not allocations or total_filled_size is None:
        return total_filled_size
    total_weight = Decimal("0")
    chain_weight = Decimal("0")
    for item in allocations:
        if not isinstance(item, dict):
            continue
        size = decimal_or_none(item.get("size")) or Decimal("0")
        total_weight += size
        if str(item.get("economic_chain_id") or "").strip() == chain_id:
            chain_weight += size
    if total_weight <= 0 or chain_weight <= 0:
        return Decimal("0")
    return total_filled_size * chain_weight / total_weight


def lifecycle_replacement_from_fill(
    row: dict[str, Any],
    coin: str,
    asset: dict[str, Any],
    source: dict[str, Any],
    position_size: Decimal,
    position_value: Decimal,
    net_size_after_fill: Decimal | None = None,
    unified_leverage: Decimal | None = None,
) -> dict[str, Any] | None:
    fill_price, fill_size = lifecycle_fill_price_size(source)
    base_gap = Decimal(str(row["gap_rate"]))
    if fill_price is None or fill_price <= 0 or fill_size is None or fill_size <= 0 or base_gap <= 0:
        return None
    source_is_buy = (
        bool(source.get("is_buy"))
        if source.get("is_buy") is not None
        else str(source.get("side") or "").lower() == "buy"
    )
    is_buy = not source_is_buy
    position_value_abs = abs(position_value)
    gap_multiplier = Decimal("1")
    account_factor = Decimal("1")
    dynamic_gap_applied = (
        position_value_abs > Decimal("10")
        and grid_order_would_add_risk(position_size, is_buy)
    )
    if dynamic_gap_applied:
        if unified_leverage is not None:
            account_factor = max(Decimal("1"), Decimal("0.62") * unified_leverage)
        gap_multiplier = p2_dynamic_gap_multiplier(
            position_value_abs, unified_leverage or Decimal("1")
        )
    gap = base_gap * gap_multiplier
    if gap <= 0 or (is_buy and gap >= Decimal("1")):
        return None
    multiplier = Decimal("1") - gap if is_buy else Decimal("1") + gap
    price = rounded_perp_price_outward(
        fill_price * multiplier,
        int(row.get("sz_decimals") or asset["szDecimals"]),
        is_buy=is_buy,
    )
    if price <= 0:
        return None
    order = grid_order_entry(
        row,
        coin,
        asset,
        is_buy,
        price,
        False,
        size=fill_size,
        gap=gap,
        preserve_size=True,
    )
    order["replacement_order"] = True
    order["grid_leg"] = (
        (0 if abs(net_size_after_fill) <= Decimal("0.000000000001") else 1)
        if net_size_after_fill is not None
        else 1 - lifecycle_leg(source)
    )
    order["source_grid_leg"] = lifecycle_leg(source)
    order["source_oid"] = source.get("oid")
    source_fill = source.get("fill")
    source_fill_time_ms = (
        int(source_fill.get("time") or 0)
        if isinstance(source_fill, dict)
        else 0
    )
    if source_fill_time_ms > 0:
        order["chain_profit_required_through_ms"] = source_fill_time_ms
    order["grid_id"] = row.get("id")
    order["economic_chain_id"] = economic_chain_id(row, source)
    order["iteration"] = lifecycle_iteration(source)
    order["replacement_anchor_price"] = decimal_to_plain(fill_price)
    order["replacement_anchor_source"] = "market_fill" if isinstance(source.get("fill"), dict) else "saved_fill"
    order["preserve_fill_size"] = True
    order["p2_replacement_base_gap_rate"] = decimal_to_plain(base_gap)
    order["p2_replacement_effective_gap_rate"] = decimal_to_plain(gap)
    order["p2_replacement_gap_multiplier"] = decimal_to_plain(gap_multiplier)
    order["p2_replacement_position_value_at_creation"] = decimal_to_plain(position_value_abs)
    if dynamic_gap_applied:
        order["p2_replacement_account_leverage_multiplier"] = decimal_to_plain(account_factor)
        order["p2_replacement_account_leverage_source"] = (
            "account_snapshot" if unified_leverage is not None else "fallback_unavailable"
        )
        if unified_leverage is not None:
            order["p2_replacement_unified_leverage"] = decimal_to_plain(unified_leverage)
    original_notional = fill_size * price
    if original_notional < MIN_NOTIONAL:
        expanded_size = grid_size_for_min_notional(
            fill_size,
            price,
            int(row.get("sz_decimals") or asset["szDecimals"]),
            MIN_NOTIONAL,
        )
        if expanded_size <= 0:
            return None
        order["size"] = decimal_to_plain(expanded_size)
        plan = order.get("plan")
        if isinstance(plan, dict):
            plan["size"] = expanded_size
            expanded_notional = expanded_size * price
            plan["notional"] = expanded_notional
            plan["target_notional"] = expanded_notional
            plan["worst_notional"] = expanded_notional
        order["replacement_expanded_min_notional_from"] = decimal_to_plain(fill_size)
        order["replacement_expanded_min_notional_at"] = decimal_to_plain(original_notional)
        order["replacement_min_notional"] = decimal_to_plain(MIN_NOTIONAL)
    return order


def lifecycle_unified_account_leverage(
    ctx: dict[str, Any], cache: dict[str, Any]
) -> Decimal | None:
    """Read account-wide leverage once per account for this worker run."""
    network = str(ctx.get("network") or "mainnet")
    account = str(ctx.get("account") or "")
    cache_key = (network, account.lower())
    values = cache.setdefault("p2_unified_account_leverage", {})
    if cache_key in values:
        return decimal_or_none(values[cache_key])

    if cache.get("p2_shared_leverage"):
        from simple_hyper.p2_leverage_cache import read_snapshot

        leverage = read_snapshot(SERVER_BATCH_PATH.parent, network, account)
        values[cache_key] = decimal_to_plain(leverage) if leverage is not None else None
        if leverage is None:
            audit_grid_action("grid_p2_unified_leverage_unavailable",
                              network=network, error_type="missing_or_stale_shared_snapshot")
        return leverage

    info = ctx.get("info")
    if info is None or not account:
        values[cache_key] = None
        return None

    try:
        collateral_tokens: set[int] = set()
        dex_names = all_dex_names(info)
        states = cache.setdefault("user_states", {})
        user_states_by_dex: dict[str, dict[str, Any]] = {}
        for dex in dex_names:
            state_key = (network, account, dex)
            state = states.get(state_key)
            if state is None:
                state = info.user_state(ctx["account"], dex=dex)
                states[state_key] = state
            if not isinstance(state, dict):
                values[cache_key] = None
                return None
            user_states_by_dex[dex] = state
            meta = info.meta(dex=dex)
            collateral_tokens.add(int(meta.get("collateralToken", 0)))

        spot_states = cache.setdefault("spot_user_states", {})
        spot_key = (network, account)
        if spot_key in spot_states:
            spot_state = spot_states[spot_key]
        else:
            spot_state = info.spot_user_state(ctx["account"])
            spot_states[spot_key] = spot_state
        if not isinstance(spot_state, dict):
            values[cache_key] = None
            return None
        leverage = unified_account_leverage_from_snapshots(
            spot_state, user_states_by_dex, collateral_tokens
        )
        values[cache_key] = decimal_to_plain(leverage) if leverage is not None else None
        return leverage
    except Exception as exc:
        values[cache_key] = None
        audit_grid_action(
            "grid_p2_unified_leverage_unavailable",
            network=network,
            error_type=type(exc).__name__,
        )
        return None


def lifecycle_limit_return_force_non_reduce_only(
    row: dict[str, Any],
    order: dict[str, Any],
    position_size: Decimal,
    position_value: Decimal,
) -> bool:
    """Let a limit-policy order cross zero when it moves inventory back into range."""
    if grid_limit_policy_from_row(row) != "limit":
        return False
    minimum = Decimal(str(row.get("min_position_value") or "0"))
    maximum = Decimal(str(row.get("max_position_value") or "0"))
    lower, upper = grid_position_bounds("limit", minimum, maximum)
    current = signed_position_value(position_size, position_value)
    is_buy = bool(order.get("is_buy"))
    return (current < lower and is_buy) or (current > upper and not is_buy)


def lifecycle_mark_deferred_or_discarded(
    order: dict[str, Any],
    now: int,
    error_text: str,
    cache: dict[str, Any] | None = None,
    current_mid: Decimal | None = None,
) -> str:
    """Preserve chains in P3 unless net fills are flat and mid PnL is nonnegative."""
    order["oid"] = None
    order["last_error"] = error_text
    preserve_restore = bool(order.get("p9_restore")) or bool(order.get("p10_restore"))
    chain_net_size = lifecycle_chain_net_size(order, cache) if not preserve_restore else None
    chain_profit = (
        lifecycle_chain_profit_for_exit(order, cache, current_mid=current_mid)
        if not preserve_restore
        else None
    )
    chain_flat = (
        chain_net_size is not None
        and abs(chain_net_size) <= Decimal("0.000000000001")
    )
    can_exit_chain = chain_flat and chain_profit is not None and chain_profit >= 0
    if preserve_restore or not can_exit_chain:
        if not preserve_restore:
            if not chain_flat:
                net_text = "未确认" if chain_net_size is None else decimal_to_plain(chain_net_size)
                queue_reason = f"链净成交数量为 {net_text}，不等于 0；保留 P3"
            elif chain_profit is None:
                queue_reason = "按中间价的链盈亏未确认；保留 P3"
            else:
                queue_reason = f"链盈亏 {decimal_to_plain(chain_profit)} USDC，小于 0；保留 P3"
            order["last_error"] = f"{error_text}; {queue_reason}"
        else:
            queue_reason = f"恢复下单遇到保证金不足：{error_text}" if is_insufficient_margin_text(error_text) else f"恢复下单未成功：{error_text}"
        if is_insufficient_margin_text(error_text):
            order["status"] = GRID_MARGIN_STATUS
            order["margin_at"] = now
            order.pop("chain_debt_at", None)
            lifecycle_record_p3_queue_reason(order, queue_reason)
            return GRID_MARGIN_STATUS
        order["status"] = GRID_CHAIN_DEBT_STATUS
        order["chain_debt_at"] = now
        order.pop("margin_at", None)
        lifecycle_record_p3_queue_reason(order, queue_reason)
        return GRID_CHAIN_DEBT_STATUS
    order["status"] = "discarded"
    order["discarded_at"] = now
    return "discarded"


def lifecycle_chain_accounting_for_order(
    order: dict[str, Any], cache: dict[str, Any] | None
) -> dict[str, Any] | None:
    """Load confirmed fill/accounting inputs for one economic chain."""
    chain_id = str(order.get("economic_chain_id") or "").strip()
    if not chain_id or cache is None:
        return None
    target = chain_id if cache.get("p2_parallel_context") else None
    if ("lifecycle_economic_chain_accounting" not in cache
            or cache.get("accounting_target_chain") != target):
        cache["accounting_target_chain"] = target
        metrics_map: dict[str, dict[str, Any]] | None = None
        fill_oids_by_chain: dict[str, set[str]] | None = None
        if ECONOMIC_LEDGER_DB_PATH.is_file():
            try:
                from grid_economic_ledger import (
                    chain_summaries,
                    p5_debt_transfer_adjustments_from_rows,
                )

                connection = sqlite3.connect(
                    f"file:{ECONOMIC_LEDGER_DB_PATH}?mode=ro", uri=True
                )
                connection.row_factory = sqlite3.Row
                try:
                    connection.execute("BEGIN")
                    fill_oids_by_chain = {}
                    summaries = chain_summaries(connection, target_chain=target, fill_oids=fill_oids_by_chain)
                    metrics_map = {
                        str(summary["economic_chain_id"]): {
                            "net_size": decimal_or_none(summary.get("net_size")) or Decimal("0"),
                            "cash_flow": decimal_or_none(summary.get("cash_flow")) or Decimal("0"),
                            "fees": decimal_or_none(summary.get("fees")) or Decimal("0"),
                            "debt_transfer_net": decimal_or_none(
                                summary.get("p5_debt_transfer_net")
                            ) or Decimal("0"),
                            "last_fill_ms": int(summary.get("last_fill_ms") or 0),
                            "p5_debt_transfer_ids": set(
                                summary.get("p5_debt_transfer_ids") or []
                            ),
                        }
                        for summary in summaries
                    }
                    from simple_hyper.p0_pool import chain_allocations, amount as pool_amount
                    pool_allocations = chain_allocations(
                        ECONOMIC_LEDGER_DB_PATH.parent / "p0-pool.sqlite3"
                    )
                    for pool_chain_id, qty, side, price, fee, total, _oid, time_ms in pool_allocations:
                        if target is not None and pool_chain_id != target:
                            continue
                        fill_oids_by_chain.setdefault(pool_chain_id, set()).add(str(_oid))
                        # Pool executions are deliberately not mapped to a chain in
                        # the ordinary fill ledger. Only claimed quantities count.
                        summary = metrics_map.setdefault(pool_chain_id, {
                            "net_size": Decimal("0"), "cash_flow": Decimal("0"),
                            "fees": Decimal("0"), "debt_transfer_net": Decimal("0"),
                            "last_fill_ms": 0, "p5_debt_transfer_ids": set(),
                        })
                        signed = pool_amount(qty) * (1 if side == "buy" else -1)
                        summary["net_size"] += signed
                        summary["cash_flow"] -= signed * pool_amount(price)
                        summary["fees"] += pool_amount(fee) * pool_amount(qty) / pool_amount(total)
                        summary["last_fill_ms"] = max(summary["last_fill_ms"], int(time_ms))
                    database_transfer_ids = {
                        transfer_id
                        for summary in metrics_map.values()
                        for transfer_id in summary.get("p5_debt_transfer_ids", set())
                    }
                    state_adjustments, _state_ids_by_chain, _state_transfer_ids = (
                        p5_debt_transfer_adjustments_from_rows(
                            cache.get("grid_rows") or [],
                            excluded_transfer_ids=database_transfer_ids,
                        )
                    )
                    for transfer_chain_id, adjustment in state_adjustments.items():
                        if target is not None and transfer_chain_id != target:
                            continue
                        summary = metrics_map.setdefault(
                            transfer_chain_id,
                            {
                                "net_size": Decimal("0"),
                                "cash_flow": Decimal("0"),
                                "fees": Decimal("0"),
                                "debt_transfer_net": Decimal("0"),
                                "last_fill_ms": 0,
                                "p5_debt_transfer_ids": set(),
                            },
                        )
                        summary["debt_transfer_net"] += adjustment
                finally:
                    connection.close()
            except Exception as exc:
                metrics_map = None
                fill_oids_by_chain = None
                log_event(
                    "grid_chain_accounting_read_error",
                    {"type": type(exc).__name__, "message": str(exc)},
                )
        cache["lifecycle_economic_chain_accounting"] = metrics_map
        cache["lifecycle_economic_chain_fill_oids"] = fill_oids_by_chain

    metrics_map = cache.get("lifecycle_economic_chain_accounting")
    if not isinstance(metrics_map, dict):
        return None
    source_oid = order.get("source_oid")
    if source_oid is not None:
        fill_oids_by_chain = cache.get("lifecycle_economic_chain_fill_oids")
        if (
            not isinstance(fill_oids_by_chain, dict)
            or str(source_oid) not in fill_oids_by_chain.get(chain_id, set())
        ):
            return None
    summary = metrics_map.get(chain_id)
    if summary is None:
        return None
    try:
        required_fill_ms = int(order.get("chain_profit_required_through_ms") or 0)
        ledger_fill_ms = int(summary.get("last_fill_ms") or 0)
    except (TypeError, ValueError):
        return None
    if required_fill_ms and ledger_fill_ms < required_fill_ms:
        return None
    return summary


def lifecycle_chain_net_size(
    order: dict[str, Any], cache: dict[str, Any] | None
) -> Decimal | None:
    summary = lifecycle_chain_accounting_for_order(order, cache)
    if summary is None:
        return None
    return decimal_or_none(summary.get("net_size"))


def lifecycle_chain_net_size_before_order(
    order: dict[str, Any], cache: dict[str, Any] | None
) -> Decimal | None:
    """Return chain inventory before this order's own recorded fill, if any."""
    summary = lifecycle_chain_accounting_for_order(order, cache)
    if summary is None:
        return None
    net_size = decimal_or_none(summary.get("net_size"))
    if net_size is None:
        return None
    oid = order.get("oid")
    chain_id = str(order.get("economic_chain_id") or "").strip()
    fill_oids_by_chain = cache.get("lifecycle_economic_chain_fill_oids") if cache else None
    if (
        oid is not None
        and isinstance(fill_oids_by_chain, dict)
        and str(oid) in fill_oids_by_chain.get(chain_id, set())
    ):
        _fill_price, fill_size = lifecycle_fill_price_size(order)
        fill_size = lifecycle_p8_fill_size_for_chain(order, chain_id, fill_size)
        if fill_size is None:
            return None
        is_buy = bool(order.get("is_buy")) or str(order.get("side") or "").lower() == "buy"
        net_size -= fill_size if is_buy else -fill_size
    return net_size


def lifecycle_chain_profit_for_exit(
    order: dict[str, Any],
    cache: dict[str, Any] | None,
    *,
    current_mid: Decimal | None,
) -> Decimal | None:
    """Value a chain as if its current signed inventory closed at the mid."""
    summary = lifecycle_chain_accounting_for_order(order, cache)
    mid = decimal_or_none(current_mid)
    if summary is None or mid is None or mid <= 0:
        return None
    net_size = decimal_or_none(summary.get("net_size")) or Decimal("0")
    cash_flow = decimal_or_none(summary.get("cash_flow")) or Decimal("0")
    fees = decimal_or_none(summary.get("fees")) or Decimal("0")
    transfer_net = decimal_or_none(summary.get("debt_transfer_net")) or Decimal("0")
    return net_size * mid + cash_flow - fees + transfer_net


def lifecycle_p3_reduce_only_capacity_fallback(
    row: dict[str, Any],
    order: dict[str, Any],
    position_size: Decimal,
    now: int,
    coin: str,
    cache: dict[str, Any],
) -> bool:
    """Allow a P3 order to cross zero when its reduce-only capacity is short."""
    if (
        cache.get("grid_action_phase") != GRID_LIFECYCLE_PHASE_P3
        or bool(order.get("zero_target_reduce_only"))
        or not bool(order.get("reduce_only", False))
    ):
        return False
    requested_size = decimal_or_none(order.get("size")) or Decimal("0")
    available_size, reserved_size = grid_reduce_only_available_size(
        row, order, position_size
    )
    if requested_size <= 0 or requested_size <= available_size:
        return False
    set_grid_order_reduce_only(order, False)
    order["p3_reduce_only_capacity_fallback_at"] = now
    order["p3_reduce_only_capacity_position_size"] = decimal_to_plain(position_size)
    order["p3_reduce_only_capacity_requested_size"] = decimal_to_plain(requested_size)
    order["p3_reduce_only_capacity_reserved_size"] = decimal_to_plain(reserved_size)
    order["p3_reduce_only_capacity_available_size"] = decimal_to_plain(available_size)
    audit_grid_action(
        "grid_p3_reduce_only_capacity_fallback",
        coin=coin,
        grid_id=row.get("id"),
        economic_chain_id=economic_chain_id(row, order),
        p3_queue_seq=order.get("p3_queue_seq"),
        position_size=decimal_to_plain(position_size),
        requested_size=decimal_to_plain(requested_size),
        reserved_reduce_only_size=decimal_to_plain(reserved_size),
        available_reduce_only_size=decimal_to_plain(available_size),
    )
    return True


def lifecycle_submit_order(
    exchange: Any,
    coin: str,
    order: dict[str, Any],
    now: int,
    row: dict[str, Any],
    asset: dict[str, Any],
    position_size: Decimal,
    current_mid: Decimal,
    best_bid: Decimal | None,
    best_ask: Decimal | None,
    isolated_leverage_ready: set[str],
    open_orders: list[dict[str, Any]] | None,
    cache: dict[str, Any],
    *,
    search_outward: bool,
    force_gtc: bool = False,
    force_non_reduce_only: bool = False,
    allow_non_reduce_only_fallback: bool = False,
) -> str:
    """Submit one finite-chain order; chain debt defers, completed legs may end."""
    if cache.get("grid_action_phase") == GRID_LIFECYCLE_PHASE_P3 and asset.get("isDelisted") is True:
        return GRID_CHAIN_DEBT_STATUS
    order["grid_id"] = row.get("id")
    economic_chain_id(row, order)
    order["audit_phase"] = cache.get("grid_action_phase")
    order["audit_deficit"] = raw_action_limit_deficit(cache)

    def defer(error_text: str) -> str:
        if is_min_order_value_error_text(error_text):
            order["oid"] = None
            order["status"] = GRID_CHAIN_DEBT_STATUS
            order["last_error"] = error_text
            order["chain_debt_at"] = now
            order.pop("margin_at", None)
            lifecycle_record_p3_queue_reason(
                order, f"最低下单金额拒绝；size 已按最小单位逐步重试：{error_text}"
            )
            lifecycle_assign_p3_queue_seq(
                order, cache, reason=f"最低下单金额拒绝，独立保留 P3：{error_text}"
            )
            audit_grid_action(
                "grid_minimum_notional_step_retry_deferred",
                coin=coin,
                grid_id=row.get("id"),
                economic_chain_id=economic_chain_id(row, order),
                source_oid=order.get("source_oid"),
                p3_queue_seq=order.get("p3_queue_seq"),
                size=decimal_to_plain(order.get("size")),
                price=decimal_to_plain(order.get("price", order.get("limit_px"))),
                last_error=error_text,
            )
            return GRID_CHAIN_DEBT_STATUS
        result = lifecycle_mark_deferred_or_discarded(
            order, now, error_text, cache, current_mid=current_mid
        )
        lifecycle_assign_p3_queue_seq(
            order, cache, reason=f"P3 恢复下单未成功：{error_text}"
        )
        return result

    order.pop("replace_never_cancel", None)
    order["iteration"] = lifecycle_iteration(order)
    zero_target_reduce = bool(order.get("zero_target_reduce_only"))
    if zero_target_reduce:
        if force_non_reduce_only or not grid_order_reduces_position(order, position_size):
            return defer("zero-target P4 debt no longer reduces the confirmed position")
        reduce_only = True
    else:
        reduce_only = False if force_non_reduce_only else grid_order_reduces_position(order, position_size)
    set_grid_order_reduce_only(order, reduce_only)
    set_grid_order_tif(order, "Gtc" if force_gtc else "Alo")
    plan = order.get("plan")
    if not isinstance(plan, dict):
        return defer("grid order is missing its saved plan")
    if position_size == 0 and not reduce_only and asset_requires_isolated_margin(asset) and coin not in isolated_leverage_ready:
        try:
            reserve_grid_exchange_actions(cache)
            leverage, leverage_result = update_isolated_opening_leverage(exchange, int(asset["maxLeverage"]), coin)
        except Exception as exc:
            return defer(str(exc))
        if leverage_result.get("status") != "ok":
            error_text = f"Failed to set isolated opening leverage to {leverage}x: {leverage_result}"
            return defer(error_text)
        isolated_leverage_ready.add(coin)
    if not bool(order.get("preserve_fill_size")):
        ensure_grid_order_min_notional(row, asset, order)
    if adopt_matching_open_grid_order(open_orders, coin, order, now, row):
        return "submitted"
    lifecycle_p3_reduce_only_capacity_fallback(
        row, order, position_size, now, coin, cache
    )
    reduce_only = bool(order.get("reduce_only", False))

    if zero_target_reduce and cache.get("grid_action_phase") == GRID_LIFECYCLE_PHASE_P3:
        available_size = lifecycle_zero_target_available_size(
            {"open_orders": open_orders, "coin": coin, "current_mid": current_mid},
            position_size,
            decimal_or_none(row.get("gap_rate")) or Decimal("0"),
        )
        if (decimal_or_none(order.get("size")) or Decimal("0")) > available_size:
            return GRID_ZERO_TARGET_CAPACITY_DEFERRED_RESULT

    def retry_without_reduce_only(error_text: str) -> str | None:
        if not (
            allow_non_reduce_only_fallback
            and not zero_target_reduce
            and reduce_only
            and is_reduce_only_would_increase_text(error_text)
        ):
            return None
        order["p3_non_reduce_only_fallback_at"] = now
        order["p3_non_reduce_only_fallback_error"] = error_text
        return lifecycle_submit_order(
            exchange,
            coin,
            order,
            now,
            row,
            asset,
            position_size,
            current_mid,
            best_bid,
            best_ask,
            isolated_leverage_ready,
            open_orders,
            cache,
            search_outward=search_outward,
            force_gtc=force_gtc,
            force_non_reduce_only=True,
            allow_non_reduce_only_fallback=False,
        )

    min_notional_step_retry_attempted = False

    def submit_with_min_notional_step_retry() -> tuple[int | None, str, dict[str, Any] | None]:
        nonlocal min_notional_step_retry_attempted
        try:
            return submit_grid_child_order(
                exchange,
                coin,
                order,
                cache,
                increment_iteration=not force_gtc,
            )
        except RuntimeError as exc:
            error_text = str(exc)
            if (
                min_notional_step_retry_attempted
                or not is_min_order_value_error_text(error_text)
            ):
                raise
            old_size = decimal_or_none(order.get("size")) or Decimal("0")
            step = Decimal(1).scaleb(-int(asset["szDecimals"]))
            bump_grid_order_size_one_step(asset, order)
            new_size = decimal_or_none(order.get("size")) or Decimal("0")
            if new_size <= old_size:
                raise
            min_notional_step_retry_attempted = True
            retry_count = int(order.get("minimum_notional_step_retry_count") or 0) + 1
            order["minimum_notional_step_retry_count"] = retry_count
            order["minimum_notional_step_retry_at"] = now
            audit_grid_action(
                "grid_minimum_notional_size_step_retry",
                coin=coin,
                grid_id=row.get("id"),
                economic_chain_id=economic_chain_id(row, order),
                source_oid=order.get("source_oid"),
                p3_queue_seq=order.get("p3_queue_seq"),
                from_size=decimal_to_plain(old_size),
                to_size=decimal_to_plain(new_size),
                step=decimal_to_plain(step),
                price=decimal_to_plain(order.get("price", order.get("limit_px"))),
                retry_count=retry_count,
                rejection=error_text,
            )
            return submit_grid_child_order(
                exchange,
                coin,
                order,
                cache,
                increment_iteration=False,
            )

    is_p2_replacement_search = (
        search_outward
        and not force_gtc
        and cache.get("grid_action_phase") == GRID_LIFECYCLE_PHASE_P2
        and bool(order.get("replacement_order"))
    )
    p2_outward_moves = 0
    max_submit_attempts = (
        GRID_P2_REPLACEMENT_ALO_OUTWARD_MOVE_LIMIT + 1
        if is_p2_replacement_search
        else GRID_ALO_PRICE_ATTEMPT_LIMIT
    )
    for attempt in range(max_submit_attempts):
        deadline = cache.get("p2_submit_deadline")
        if deadline is not None and time.monotonic() >= deadline:
            return defer("P2 realtime submission time budget reached")
        price = decimal_or_none(order.get("price", order.get("limit_px")))
        side = str(order.get("side") or "")
        if price is None or price <= 0 or side not in {"buy", "sell"}:
            return defer("invalid lifecycle order price")
        if search_outward:
            while (
                grid_price_would_cross_market(side, price, current_mid, best_bid, best_ask)
                or lifecycle_active_price_too_close(row, side, price, exclude=order)
            ):
                if (
                    is_p2_replacement_search
                    and p2_outward_moves >= GRID_P2_REPLACEMENT_ALO_OUTWARD_MOVE_LIMIT
                ):
                    return defer("P2 replacement ALO outward move limit reached")
                next_price = next_outward_grid_price(row, asset, order)
                if next_price is None or next_price <= 0 or next_price == price:
                    return defer("unable to move lifecycle order outward")
                set_grid_order_price(order, next_price)
                price = next_price
                if is_p2_replacement_search:
                    p2_outward_moves += 1
        if str(order.get("birth_source") or "") == "p8_partial_debt":
            size = decimal_or_none(order.get("size")) or Decimal("0")
            if size <= 0 or size * price <= MIN_NOTIONAL:
                order["status"] = GRID_P8_REACCUMULATE_STATUS
                order["p8_reaccumulate_at"] = now
                order["p8_reaccumulate_price"] = decimal_to_plain(price)
                order["p8_reaccumulate_value"] = decimal_to_plain(size * price)
                return GRID_P8_REACCUMULATE_STATUS
        if cache.get("grid_action_phase") == GRID_LIFECYCLE_PHASE_P3 and not reduce_only:
            p8_context = {
                "coin": coin, "asset": asset,
                "position_leverage": row.get("lifecycle_leverage"),
                "position_leverage_mode": row.get("lifecycle_leverage_mode"),
                "withdrawable": row.get("account_usdc_withdrawable"),
                "open_orders": open_orders,
            }
            if lifecycle_p8_submission_would_exceed_cap(row, order, p8_context):
                order["p8_budget_deferred_at"] = now
                order["last_error"] = "P8 单边非减仓挂单预算不足，保留在 P3 队列"
                audit_grid_action(
                    "grid_p3_p8_budget_deferred", coin=coin, grid_id=row.get("id"),
                    economic_chain_id=economic_chain_id(row, order),
                    p3_queue_seq=order.get("p3_queue_seq"), side=order.get("side"),
                    price=decimal_to_plain(order.get("price", order.get("limit_px"))),
                    size=decimal_to_plain(order.get("size")),
                )
                return GRID_P8_BUDGET_DEFERRED_RESULT
        p3_p9_projection = None
        if cache.get("grid_action_phase") == GRID_LIFECYCLE_PHASE_P3:
            account_key = lifecycle_row_account_key(
                row,
                str(row.get("network") or "mainnet"),
                str(row.get("account") or ""),
            )
            projected_by_account = cache.setdefault(
                "lifecycle_p3_projected_withdrawable_by_account", {}
            )
            p3_withdrawable = decimal_or_none(projected_by_account.get(account_key))
            p3_p9_projection = lifecycle_p3_p7_projection(
                cache.get("grid_rows") or [row],
                str(row.get("network") or "mainnet"),
                account_key[1],
                row,
                order,
                current_mid,
                p3_withdrawable,
            )
            if p3_p9_projection is not None and p3_p9_projection["self_cancel"]:
                order["p3_p9_deferred_at"] = now
                order["p3_p9_candidate_score"] = decimal_to_plain(
                    p3_p9_projection["candidate_score"]
                )
                order["p3_p9_candidate_margin"] = decimal_to_plain(
                    p3_p9_projection["candidate_margin"]
                )
                order["p3_p9_projected_withdrawable"] = decimal_to_plain(
                    p3_p9_projection["projected_withdrawable"]
                )
                competing_score = p3_p9_projection.get("competing_score")
                order["p3_p9_competing_score"] = (
                    decimal_to_plain(competing_score)
                    if competing_score is not None
                    else None
                )
                audit_grid_action(
                    "grid_p3_p9_self_cancel_deferred",
                    coin=coin,
                    grid_id=row.get("id"),
                    economic_chain_id=economic_chain_id(row, order),
                    p3_queue_seq=order.get("p3_queue_seq"),
                    price=decimal_to_plain(price),
                    size=decimal_to_plain(order.get("size")),
                    current_mid=decimal_to_plain(current_mid),
                    current_withdrawable=decimal_to_plain(p3_withdrawable),
                    projected_withdrawable=decimal_to_plain(
                        p3_p9_projection["projected_withdrawable"]
                    ),
                    candidate_score=decimal_to_plain(
                        p3_p9_projection["candidate_score"]
                    ),
                    candidate_margin=decimal_to_plain(
                        p3_p9_projection["candidate_margin"]
                    ),
                    candidate_deviation_rate=decimal_to_plain(
                        p3_p9_projection["candidate_deviation_rate"]
                    ),
                    competing_score=(
                        decimal_to_plain(competing_score)
                        if competing_score is not None
                        else None
                    ),
                )
                return GRID_P3_P7_DEFERRED_STATUS
        try:
            oid, state, submit_status = submit_with_min_notional_step_retry()
        except GridPostOnlyRejected as exc:
            if force_gtc or not search_outward:
                return defer(str(exc))
            if (
                is_p2_replacement_search
                and p2_outward_moves >= GRID_P2_REPLACEMENT_ALO_OUTWARD_MOVE_LIMIT
            ):
                return defer(str(exc))
            next_price = next_outward_grid_price(row, asset, order)
            if next_price is None or next_price <= 0 or next_price == price:
                return defer(str(exc))
            set_grid_order_price(order, next_price)
            if is_p2_replacement_search:
                p2_outward_moves += 1
            order["alo_rejects"] = int(order.get("alo_rejects") or 0) + 1
            continue
        except GridActionBudgetUnavailable as exc:
            return defer(str(exc))
        except P2SubmissionUncertain:
            raise
        except RuntimeError as exc:
            if isinstance((cache.get("p2_submission_source") or {}).get("p2_replacement_intent"), dict):
                raise P2SubmissionUncertain("P2 submission requires reconciliation") from exc
            fallback_result = retry_without_reduce_only(str(exc))
            if fallback_result is not None:
                return fallback_result
            return defer(str(exc))
        except Exception as exc:
            if isinstance((cache.get("p2_submission_source") or {}).get("p2_replacement_intent"), dict):
                raise P2SubmissionUncertain("P2 submission requires reconciliation") from exc
            fallback_result = retry_without_reduce_only(str(exc))
            if fallback_result is not None:
                return fallback_result
            return defer(str(exc))
        order["oid"] = oid
        order["status"] = state
        order["submitted_at"] = now
        if order.get("p8_restore_budget_pending") or order.get("p8_cancelled_at"):
            order["p8_restore_budget_pending"] = False
        order["last_submit_status"] = submit_status
        if state == "active":
            record_submitted_open_grid_order(open_orders, coin, order, oid, now)
            if (
                cache.get("grid_action_phase") == GRID_LIFECYCLE_PHASE_P3
                and not bool(order.get("reduce_only"))
            ):
                # P3 restores several orders against one account-wide budget.
                # Refresh the withdrawable snapshot after each accepted
                # risk-increasing order so later checks see its reserved margin.
                network = str(row.get("network") or "mainnet")
                account = str(row.get("account") or "")
                cache.setdefault("spot_user_states", {}).pop((network, account), None)
                client_key = (
                    network, float(row.get("timeout") or 20), str(row.get("dex") or "")
                )
                info_client = (cache.get("clients") or {}).get(client_key)
                if info_client:
                    clear_info_cache(info_client[0])
        elif state == "filled":
            order["filled_at"] = now
            order["replacement_pending"] = True
            filled = submit_status.get("filled") if isinstance(submit_status, dict) else None
            if isinstance(filled, dict):
                order["fill"] = {
                    "oid": oid,
                    "px": filled.get("avgPx", order.get("price")),
                    "sz": filled.get("totalSz", filled.get("sz", order.get("size"))),
                    "time": now * 1000,
                }
        if p3_p9_projection is not None:
            projected_by_account[account_key] = p3_p9_projection[
                "projected_withdrawable"
            ]
        return "submitted"
    return defer("ALO outward search exhausted")


def lifecycle_resolve_perp_asset(
    row: dict[str, Any],
    cache: dict[str, Any],
    info: Any,
    network: str,
    dex: str,
) -> tuple[str, dict[str, Any]]:
    """Resolve immutable market metadata once per Grid for the worker run."""
    raw_coin = batch_row_raw_coin(row)
    key = (network, dex, raw_coin)
    assets = cache.setdefault("perp_assets", {})
    if key not in assets:
        assets[key] = resolve_perp_asset(info, raw_coin)
    return assets[key]


def lifecycle_context(row: dict[str, Any], cache: dict[str, Any]) -> dict[str, Any]:
    phase = str(cache.get("grid_action_phase") or GRID_LIFECYCLE_PHASE_P0)
    network = str(row.get("network") or "mainnet")
    timeout = float(row.get("timeout") or 20)
    raw_coin = batch_row_raw_coin(row)
    dex = str(row.get("dex") or "")
    client_key = (network, timeout, dex)
    clients = cache.setdefault("clients", {})
    if client_key not in clients:
        clients[client_key] = build_worker_clients(cache, network, timeout, raw_coin)
    info, exchange, account, _signer, _role = clients[client_key]
    coin, asset = lifecycle_resolve_perp_asset(row, cache, info, network, dex)
    trading_info = info
    if phase == GRID_LIFECYCLE_PHASE_P2 and cache.get("p2_parallel_context"):
        from simple_hyper.p2_context import prefetch_context

        info, read_timings = prefetch_context(info, account, dex)
        cache["p2_context_read_ms"] = read_timings
    now = int(time.time()) if phase == GRID_LIFECYCLE_PHASE_P11 else int(cache.setdefault("now", int(time.time())))
    precheck_action_limit(info, account, cache, network, now)
    needs_mid = phase in {
        GRID_LIFECYCLE_PHASE_P0,
        GRID_LIFECYCLE_PHASE_P2,
        GRID_LIFECYCLE_PHASE_P3,
        GRID_LIFECYCLE_PHASE_P4,
        GRID_LIFECYCLE_PHASE_P5,
        GRID_LIFECYCLE_PHASE_P8,
        GRID_LIFECYCLE_PHASE_P11,
    }
    # P0/P4 submit IOC actions from the fresh mid, then fixed-price GTC
    # children without outward ALO search. P2 needs the book only after it has
    # confirmed a fill and is actually about to place a replacement. P3 is the
    # only phase that always needs a book up front.
    needs_book = phase == GRID_LIFECYCLE_PHASE_P3
    needs_position = phase in {
        GRID_LIFECYCLE_PHASE_P0,
        GRID_LIFECYCLE_PHASE_P2,
        GRID_LIFECYCLE_PHASE_P3,
        GRID_LIFECYCLE_PHASE_P4,
        GRID_LIFECYCLE_PHASE_P11,
    }
    needs_withdrawable = phase not in {GRID_LIFECYCLE_PHASE_P4, GRID_LIFECYCLE_PHASE_P11}
    needs_open_orders = phase in {
        GRID_LIFECYCLE_PHASE_P0,
        GRID_LIFECYCLE_PHASE_P2,
        GRID_LIFECYCLE_PHASE_P3,
        GRID_LIFECYCLE_PHASE_P4,
        GRID_LIFECYCLE_PHASE_P5,
        GRID_LIFECYCLE_PHASE_P7,
        GRID_LIFECYCLE_PHASE_P8,
        GRID_LIFECYCLE_PHASE_P11,
    }
    mids: dict[str, Any] = {}
    current_mid: Decimal | None = None
    if needs_mid:
        mids_key = (network, dex)
        mids_cache = cache.setdefault("mids", {})
        if mids_key not in mids_cache:
            mids_cache[mids_key] = info.all_mids(dex)
        mids = mids_cache[mids_key]
        current_mid = Decimal(str(mids[coin]))

    best_bid: Decimal | None = None
    best_ask: Decimal | None = None
    if needs_book:
        books_key = (network, coin)
        books = cache.setdefault("books", {})
        if books_key not in books:
            books[books_key] = best_bid_ask(info, coin)
        best_bid, best_ask = books[books_key]

    position: dict[str, Any] | None = None
    position_size = Decimal("0")
    position_value = Decimal("0")
    liquidation_px: Decimal | None = None
    if needs_position:
        state_key = (network, account, dex)
        states = cache.setdefault("user_states", {})
        if state_key not in states:
            states[state_key] = info.user_state(account, dex=dex)
        position = find_current_position_from_state(states[state_key], coin)
        if position is not None:
            position_size = Decimal(str(position.get("szi") or "0"))
            position_value = decimal_or_none(position.get("positionValue")) or abs(
                position_size * (current_mid or Decimal("0"))
            )
            position_value = abs(position_value)
            liquidation_px = decimal_or_none(position.get("liquidationPx"))

    withdrawable: Decimal | None = None
    if needs_withdrawable:
        withdrawable_state = account_spot_withdrawable(info, account, network, cache)
        withdrawable = withdrawable_state[0] if withdrawable_state is not None else None

    open_orders: list[dict[str, Any]] = []
    open_oids: set[int] = set()
    if needs_open_orders:
        open_key = (network, account, dex)
        open_cache = cache.setdefault("open_orders", {})
        if open_key not in open_cache:
            open_cache[open_key] = collect_frontend_open_orders(info, account, dex)
        open_orders = open_cache[open_key]
        open_oids = open_order_oids(info, account, dex, coin, open_orders)

    now_ms = now * 1000
    fills_by_oid: dict[int, dict[str, Any]] = {}
    if "p2_event_fills" in cache:
        fills_by_oid = cache["p2_event_fills"]
    position_leverage = decimal_or_none(
        (position.get("leverage") or {}).get("value")
    ) if isinstance(position, dict) else None
    position_leverage_mode = (
        str((position.get("leverage") or {}).get("type") or "").strip().lower()
        if isinstance(position, dict)
        else ""
    )
    if not needs_position:
        position_leverage = decimal_or_none(row.get("lifecycle_leverage"))
        position_leverage_mode = str(row.get("lifecycle_leverage_mode") or "").strip().lower()
    max_leverage = decimal_or_none(asset.get("maxLeverage"))
    lifecycle_leverage = (
        position_leverage
        if position_leverage is not None and position_leverage > 0
        else max_leverage
    )
    if needs_withdrawable:
        row["account_usdc_withdrawable"] = (
            decimal_to_plain(withdrawable) if withdrawable is not None else None
        )
    if needs_position:
        row["position_size"] = decimal_to_plain(position_size)
        row["position_value"] = decimal_to_plain(position_value)
    row["lifecycle_max_leverage"] = decimal_to_plain(asset.get("maxLeverage"))
    row["lifecycle_leverage"] = (
        decimal_to_plain(lifecycle_leverage) if lifecycle_leverage is not None else None
    )
    row["lifecycle_leverage_mode"] = position_leverage_mode or None
    row["raw_deficit"] = raw_action_limit_deficit(cache)
    return {
        "cache": cache,
        "network": network,
        "dex": dex,
        "info": trading_info,
        "exchange": exchange,
        "account": account,
        "coin": coin,
        "asset": asset,
        "now": now,
        "now_ms": now_ms,
        "mids": mids,
        "current_mid": current_mid,
        "best_bid": best_bid,
        "best_ask": best_ask,
        "position_size": position_size,
        "position_value": position_value,
        "position_leverage": position_leverage,
        "position_leverage_mode": position_leverage_mode,
        "liquidation_px": liquidation_px,
        "withdrawable": withdrawable,
        "open_orders": open_orders,
        "open_oids": open_oids,
        "fills_by_oid": fills_by_oid,
    }


def lifecycle_ensure_context_book(ctx: dict[str, Any], cache: dict[str, Any]) -> None:
    """Load one fresh book only when an action needs outward price protection."""
    if ctx.get("best_bid") is not None or ctx.get("best_ask") is not None:
        return
    network = str(ctx.get("network") or "mainnet")
    coin = str(ctx.get("coin") or "")
    if not coin:
        return
    books_key = (network, coin)
    books = cache.setdefault("books", {})
    if books_key not in books:
        books[books_key] = best_bid_ask(ctx["info"], coin)
    ctx["best_bid"], ctx["best_ask"] = books[books_key]


def lifecycle_row_account_key(row: dict[str, Any], network: str, account: str) -> tuple[str, str]:
    return network, str(row.get("account") or account).lower()


def lifecycle_terminal_candidate(
    rows: list[dict[str, Any]],
    network: str,
    account: str,
    cache: dict[str, Any] | None = None,
) -> tuple[dict[str, Any], dict[str, Any]] | None:
    account_key = account.lower()
    candidates: list[tuple[int, int, dict[str, Any], dict[str, Any]]] = []
    for candidate_row in rows:
        if not isinstance(candidate_row, dict) or candidate_row.get("type") != "grid":
            continue
        if str(candidate_row.get("network") or "mainnet") != network:
            continue
        if str(candidate_row.get("account") or account).lower() != account_key:
            continue
        for entry in candidate_row.get("levels") or []:
            if not isinstance(entry, dict) or str(entry.get("status") or "") != "active":
                continue
            chain_net_size = lifecycle_chain_net_size(entry, cache)
            if (
                chain_net_size is None
                or abs(chain_net_size) > Decimal("0.000000000001")
                or entry.get("oid") is None
                or bool(entry.get("reduce_only"))
                or grid_order_is_never_cancel(entry)
                or isinstance(entry.get("p8_chain_allocations"), list)
            ):
                continue
            timestamp = grid_entry_timestamp_ms(entry) or 0
            try:
                oid = int(entry.get("oid") or 0)
            except (TypeError, ValueError):
                oid = 0
            candidates.append((timestamp, oid, candidate_row, entry))
    if not candidates:
        return None
    _timestamp, _oid, candidate_row, entry = min(candidates, key=lambda item: item[:2])
    return candidate_row, entry


def lifecycle_p1_position_size(ctx: dict[str, Any]) -> Decimal | None:
    """Only query the selected candidate's DEX. A failed read isn't a flat position."""
    state = ctx["info"].user_state(ctx["account"], dex=ctx["dex"])
    if not isinstance(state, dict) or not isinstance(state.get("assetPositions"), list):
        return None
    for item in state["assetPositions"]:
        position = item.get("position") if isinstance(item, dict) else None
        if not isinstance(position, dict) or not position.get("coin"):
            return None
        coin = str(position["coin"])
        if ctx["dex"] and ":" not in coin:
            coin = f"{ctx['dex']}:{coin}"
        if position_matches_coin(coin, ctx["coin"]):
            try:
                size = decimal_or_none(position.get("szi"))
            except InvalidOperation:
                return None
            return size if size is not None and size.is_finite() else None
    return Decimal("0")


def lifecycle_cancel_terminal_entry(
    exchange: Any,
    coin: str,
    row: dict[str, Any],
    entry: dict[str, Any],
    now: int,
    cache: dict[str, Any],
    position_size: Decimal,
) -> bool:
    try:
        oid = int(entry["oid"])
    except (KeyError, TypeError, ValueError):
        return False
    reserve_grid_exchange_actions(cache)
    request = {"coin": coin, "oid": oid}
    result = exchange.bulk_cancel([request])
    audit_grid_action("grid_leg_terminal_cancel", coin=coin, oid=oid, grid_leg=0, result=result)
    if not isinstance(result, dict) or result.get("status") != "ok":
        entry["last_error"] = str(result)
        entry["terminal_cancel_attempted_at"] = now
        return False
    cancelled, errors = successful_cancel_oids(result, [request])
    if oid not in cancelled:
        entry["last_error"] = "; ".join(errors) or str(result)
        entry["terminal_cancel_attempted_at"] = now
        return False

    # Only confirmed cancellations block P3. The cache lasts one worker round.
    cache["lifecycle_p1_cancelled"] = True
    # P1 cancels a non-reduce-only leg to release margin, but that does not
    # complete its economic chain. Preserve the order as P3 debt so it can be
    # restored when the P3 budget allows, instead of silently dropping it.
    chain_id = economic_chain_id(row, entry)
    confirmed_at = max(int(now), int(time.time()))
    cancel_history = entry.get("p1_cancel_history")
    if not isinstance(cancel_history, list):
        cancel_history = []
        entry["p1_cancel_history"] = cancel_history
    if not any(
        isinstance(item, dict) and str(item.get("oid")) == str(oid)
        for item in cancel_history
    ):
        cancel_history.append({"oid": oid, "cancelled_at": confirmed_at})
    entry["p1_cancelled_oid"] = oid
    entry["p1_cancelled_at"] = confirmed_at
    entry["oid"] = None
    entry["status"] = GRID_CHAIN_DEBT_STATUS
    entry["chain_debt_at"] = int(now)
    entry["last_error"] = "P1 cancelled to release margin; queued for P3 restore"
    entry.pop("submitted_at", None)
    entry.pop("cancelled_at", None)
    entry.pop("pending_cancel_at", None)
    entry.pop("pending_cancel_reason", None)
    entry.pop("terminal_cancel_attempted_at", None)
    entry.pop("p3_queue_seq", None)
    lifecycle_assign_p3_queue_seq_by_position(
        entry, cache, position_size, row,
        reason="P1 撤单释放保证金，原单排队恢复",
    )
    audit_grid_action(
        "grid_p1_terminal_cancel_requeued",
        coin=coin,
        position_size=decimal_to_plain(position_size),
        withdrawable=row.get("account_usdc_withdrawable"),
        grid_id=row.get("id"),
        economic_chain_id=chain_id,
        cancelled_oid=oid,
        side=entry.get("side"),
        price=entry.get("price", entry.get("limit_px")),
        size=entry.get("size"),
        p3_queue_seq=entry.get("p3_queue_seq"),
    )
    return True


def lifecycle_p9_order_score(
    row: dict[str, Any],
    entry: dict[str, Any],
) -> tuple[Decimal, Decimal, Decimal] | None:
    """Return margin-times-deviation score, margin and deviation for one order."""
    mid = decimal_or_none(row.get("lifecycle_mid"))
    price = decimal_or_none(entry.get("price", entry.get("limit_px")))
    size = decimal_or_none(entry.get("size"))
    leverage = (
        decimal_or_none(row.get("lifecycle_leverage"))
        or decimal_or_none(row.get("lifecycle_max_leverage"))
    )
    if (
        mid is None
        or mid <= 0
        or price is None
        or price <= 0
        or size is None
        or size <= 0
        or leverage is None
        or leverage <= 0
    ):
        return None
    estimated_margin = price * size / leverage
    deviation_rate = abs(mid - price) / mid
    return estimated_margin * deviation_rate, estimated_margin, deviation_rate


def lifecycle_p3_p7_projection(
    rows: list[dict[str, Any]],
    network: str,
    account: str,
    row: dict[str, Any],
    entry: dict[str, Any],
    current_mid: Decimal,
    withdrawable: Decimal | None,
) -> dict[str, Decimal | bool | None] | None:
    """Predict whether a newly restored P3 order would be P7's immediate victim."""
    if (
        withdrawable is None
        or withdrawable <= 0
        or bool(entry.get("reduce_only"))
    ):
        return None
    protected = grid_order_is_never_cancel(entry)
    scoring_row = dict(row)
    scoring_row["lifecycle_mid"] = decimal_to_plain(current_mid)
    score_parts = lifecycle_p9_order_score(scoring_row, entry)
    if score_parts is None:
        return None
    candidate_score, candidate_margin, candidate_deviation_rate = score_parts
    projected_withdrawable = withdrawable - candidate_margin
    if projected_withdrawable >= GRID_P7_WITHDRAWABLE_THRESHOLD:
        return {
            "self_cancel": False,
            "candidate_score": candidate_score,
            "candidate_margin": candidate_margin,
            "candidate_deviation_rate": candidate_deviation_rate,
            "projected_withdrawable": projected_withdrawable,
            "competing_score": None,
        }
    competing = lifecycle_p7_candidate(rows, network, account)
    competing_score = competing[2] if competing is not None else None
    competing_key = (
        (competing[2], competing[3], competing[4])
        if competing is not None
        else None
    )
    candidate_key = (
        candidate_score,
        candidate_margin,
        candidate_deviation_rate,
    )
    return {
        # P7 keeps the existing older order on an exact score tie because its
        # final tie-breaker prefers the smaller OID.  Defer only when the new
        # P3 order would rank strictly worse, or when no other candidate exists.
        "self_cancel": (
            not protected
            and (competing_key is None or candidate_key > competing_key)
        ),
        "candidate_score": candidate_score,
        "candidate_margin": candidate_margin,
        "candidate_deviation_rate": candidate_deviation_rate,
        "projected_withdrawable": projected_withdrawable,
        "competing_score": competing_score,
    }


def lifecycle_p7_candidate(
    rows: list[dict[str, Any]],
    network: str,
    account: str,
) -> tuple[dict[str, Any], dict[str, Any], Decimal, Decimal, Decimal] | None:
    """Choose the account-wide active non-reduce-only order with the highest P7 score."""
    account_key = account.lower()
    candidates: list[
        tuple[Decimal, Decimal, Decimal, int, dict[str, Any], dict[str, Any]]
    ] = []
    for candidate_row in rows:
        if not isinstance(candidate_row, dict) or not grid_row_recoverable_from_error(candidate_row):
            continue
        if str(candidate_row.get("network") or "mainnet") != network:
            continue
        if str(candidate_row.get("account") or account).lower() != account_key:
            continue
        for entry in candidate_row.get("levels") or []:
            if (
                not isinstance(entry, dict)
                or str(entry.get("status") or "") != "active"
                or bool(entry.get("reduce_only"))
                or grid_order_is_never_cancel(entry)
                or isinstance(entry.get("p8_chain_allocations"), list)
            ):
                continue
            try:
                oid = int(entry["oid"])
            except (KeyError, TypeError, ValueError):
                continue
            score_parts = lifecycle_p9_order_score(candidate_row, entry)
            if score_parts is None:
                continue
            score, estimated_margin, deviation_rate = score_parts
            candidates.append(
                (score, estimated_margin, deviation_rate, -oid, candidate_row, entry)
            )
    if not candidates:
        return None
    score, estimated_margin, deviation_rate, _oid_order, candidate_row, entry = max(
        candidates, key=lambda item: item[:4]
    )
    return candidate_row, entry, score, estimated_margin, deviation_rate


def lifecycle_cancel_p7_candidate(
    exchange: Any,
    coin: str,
    row: dict[str, Any],
    entry: dict[str, Any],
    score: Decimal,
    estimated_margin: Decimal,
    deviation_rate: Decimal,
    now: int,
    cache: dict[str, Any],
) -> bool:
    """Cancel one confirmed P7 candidate and assign it a new P3 sequence."""
    try:
        oid = int(entry["oid"])
    except (KeyError, TypeError, ValueError):
        return False
    request = {"coin": coin, "oid": oid}
    try:
        reserve_grid_exchange_actions(cache)
        result = exchange.bulk_cancel([request])
    except Exception as exc:
        entry["last_error"] = str(exc)
        entry["p9_cancel_attempted_at"] = now
        return False
    audit_grid_action(
        "grid_p7_withdrawable_cancel",
        coin=coin,
        oid=oid,
        grid_id=row.get("id"),
        economic_chain_id=economic_chain_id(row, entry),
        grid_leg=lifecycle_leg(entry),
        score=decimal_to_plain(score),
        estimated_margin=decimal_to_plain(estimated_margin),
        deviation_rate=decimal_to_plain(deviation_rate),
        result=result,
    )
    if not isinstance(result, dict) or result.get("status") != "ok":
        entry["last_error"] = str(result)
        entry["p9_cancel_attempted_at"] = now
        return False
    cancelled, errors = successful_cancel_oids(result, [request])
    if oid not in cancelled:
        entry["last_error"] = "; ".join(errors) or str(result)
        entry["p9_cancel_attempted_at"] = now
        return False
    entry["p9_source_oid"] = oid
    entry["p9_cancelled_at"] = now
    confirmed_at = max(now, int(time.time()))
    entry["p9_cancel_confirmed_at"] = confirmed_at
    entry["p9_score"] = decimal_to_plain(score)
    entry["p9_estimated_margin"] = decimal_to_plain(estimated_margin)
    entry["p9_deviation_rate"] = decimal_to_plain(deviation_rate)
    entry["p9_restore"] = True
    entry["oid"] = None
    entry["status"] = GRID_CHAIN_DEBT_STATUS
    entry["chain_debt_at"] = now
    entry.pop("submitted_at", None)
    entry.pop("p3_queue_seq", None)
    lifecycle_assign_p3_queue_tail_seqs(
        [entry], cache, row, reason="P7 释放远端挂单保证金后排队恢复"
    )
    levels = row.get("levels")
    if isinstance(levels, list) and entry in levels:
        levels.remove(entry)
        levels.append(entry)
    return True


def lifecycle_p8_side_cap(row: dict[str, Any], ctx: dict[str, Any]) -> Decimal | None:
    withdrawable = decimal_or_none(ctx.get("withdrawable"))
    if withdrawable is None:
        return None
    leverage = decimal_or_none(ctx.get("position_leverage"))
    margin_mode = str(ctx.get("position_leverage_mode") or "").lower()
    isolated = margin_mode == "isolated" or asset_requires_isolated_margin(
        ctx.get("asset") if isinstance(ctx.get("asset"), dict) else {}
    )
    if isolated:
        if leverage is None or leverage <= 0:
            leverage = decimal_or_none((ctx.get("asset") or {}).get("maxLeverage"))
        if leverage is None or leverage <= 0:
            return None
        return max(leverage, withdrawable * leverage)
    return max(Decimal("100"), withdrawable * Decimal("100"))


def lifecycle_p8_submission_would_exceed_cap(
    row: dict[str, Any], order: dict[str, Any], ctx: dict[str, Any]
) -> bool:
    """Prevent P3 from restoring an order that P8 would immediately cancel."""
    plan = order.get("plan")
    if not isinstance(plan, dict):
        return False
    price = decimal_or_none(plan.get("limit_px"))
    size = decimal_or_none(plan.get("size"))
    if price is None or size is None or price <= 0 or size <= 0:
        return False
    is_buy = bool(plan.get("is_buy"))
    side = "buy" if is_buy else "sell"
    coin = str(ctx.get("coin") or "")
    projected_ctx = dict(ctx)
    withdrawable = decimal_or_none(ctx.get("withdrawable"))
    leverage = decimal_or_none(ctx.get("position_leverage"))
    isolated = (
        str(ctx.get("position_leverage_mode") or "").lower() == "isolated"
        or asset_requires_isolated_margin(
            ctx.get("asset") if isinstance(ctx.get("asset"), dict) else {}
        )
    )
    proposed_notional = price * size
    candidate_margin = Decimal("0")
    if isolated and withdrawable is not None:
        if leverage is None or leverage <= 0:
            leverage = decimal_or_none((ctx.get("asset") or {}).get("maxLeverage"))
        if leverage is not None and leverage > 0:
            # P8 evaluates the reduced withdrawable after this order reserves
            # isolated margin, so compare against that projected cap.
            candidate_margin = proposed_notional / leverage
            projected_ctx["withdrawable"] = max(
                Decimal("0"), withdrawable - candidate_margin
            )
    side_cap = lifecycle_p8_side_cap(row, projected_ctx)
    p8_restore = bool(order.get("p8_restore_budget_pending",
                               order.get("p8_cancelled_at") and not order.get("submitted_at")))
    if side_cap is None:
        return p8_restore
    current_notional = Decimal("0")
    existing_count = 0
    seen_oids: set[int] = set()
    for open_order in ctx.get("open_orders") or []:
        if not isinstance(open_order, dict):
            continue
        if not fill_matches_coin(str(open_order.get("coin") or ""), coin):
            continue
        if bool(open_order.get("reduceOnly")):
            continue
        open_side = str(open_order.get("side") or "").strip().lower()
        if open_side not in ({"b", "buy"} if is_buy else {"a", "sell"}):
            continue
        open_price = decimal_or_none(open_order.get("limitPx", open_order.get("price")))
        open_size = decimal_or_none(open_order.get("sz", open_order.get("size")))
        if open_price is None or open_size is None or open_price <= 0 or open_size <= 0:
            continue
        current_notional += open_price * open_size
        existing_count += 1
        try:
            seen_oids.add(int(open_order["oid"]))
        except (KeyError, TypeError, ValueError):
            pass
    # The exchange snapshot can lag orders already accepted earlier in this
    # worker round. Include local active entries that are absent from it.
    for entry in row.get("levels") or []:
        if (
            not isinstance(entry, dict)
            or str(entry.get("status") or "") != "active"
            or bool(entry.get("reduce_only"))
            or str(entry.get("side") or "").lower() != side
        ):
            continue
        try:
            oid = int(entry.get("oid"))
        except (TypeError, ValueError):
            continue
        if oid in seen_oids:
            continue
        open_price = decimal_or_none(entry.get("price", entry.get("limit_px")))
        open_size = decimal_or_none(entry.get("size"))
        if open_price is None or open_size is None or open_price <= 0 or open_size <= 0:
            continue
        current_notional += open_price * open_size
        existing_count += 1
        seen_oids.add(oid)
    projected_notional = current_notional + proposed_notional
    # P8 intentionally preserves the last active order on a side.
    restore_cap = side_cap * GRID_P8_RESTORE_BUDGET_FRACTION if p8_restore else side_cap
    deferred = (
        projected_notional > restore_cap if p8_restore
        else existing_count > 0 and projected_notional > side_cap
    )
    audit_grid_action(
        "grid_p3_p8_budget_check", coin=coin, grid_id=row.get("id"), side=side,
        existing_orders=existing_count, side_notional=decimal_to_plain(current_notional),
        proposed_notional=decimal_to_plain(proposed_notional),
        projected_notional=decimal_to_plain(projected_notional), cap=decimal_to_plain(side_cap),
        restore_cap=decimal_to_plain(restore_cap), p8_restore=p8_restore,
        deferred=deferred, withdrawable=decimal_to_plain(withdrawable),
        projected_withdrawable=decimal_to_plain(projected_ctx.get("withdrawable")),
        estimated_margin=decimal_to_plain(candidate_margin),
    )
    return deferred


def lifecycle_enforce_p8_order_cap(
    row: dict[str, Any], ctx: dict[str, Any], cache: dict[str, Any]
) -> tuple[int, bool]:
    """Trim one farthest non-reduce-only order per side, preserving its last order."""
    current_mid = decimal_or_none(ctx.get("current_mid")) or Decimal("0")
    if current_mid <= 0:
        return 0, False
    withdrawable = decimal_or_none(ctx.get("withdrawable"))
    leverage = decimal_or_none(ctx.get("position_leverage"))
    isolated = (
        str(ctx.get("position_leverage_mode") or "").lower() == "isolated"
        or asset_requires_isolated_margin(
            ctx.get("asset") if isinstance(ctx.get("asset"), dict) else {}
        )
    )
    side_cap = lifecycle_p8_side_cap(row, ctx)
    if side_cap is None:
        if (
            str(ctx.get("position_leverage_mode") or "").lower() == "isolated"
            or asset_requires_isolated_margin(ctx.get("asset") if isinstance(ctx.get("asset"), dict) else {})
        ):
            audit_grid_action(
                "grid_p8_order_cap_leverage_unavailable", coin=ctx["coin"],
                grid_id=row.get("id"), margin_mode="isolated",
            )
        return 0, False

    levels = row.setdefault("levels", [])
    cancelled_count = 0
    changed = False
    coin = str(ctx["coin"])
    for side, is_buy in (("buy", True), ("sell", False)):
        if cache.get("lifecycle_p8_cancel_attempted"):
            continue
        candidates: list[tuple[Decimal, int, dict[str, Any]]] = []
        side_notional = Decimal("0")
        for order in ctx.get("open_orders") or []:
            if not isinstance(order, dict):
                continue
            if not fill_matches_coin(str(order.get("coin") or ""), coin):
                continue
            if bool(order.get("reduceOnly")):
                continue
            order_side = str(order.get("side") or "").strip().lower()
            if order_side not in ({"b", "buy"} if is_buy else {"a", "sell"}):
                continue
            price = decimal_or_none(order.get("limitPx", order.get("price")))
            size = decimal_or_none(order.get("sz", order.get("size")))
            try:
                oid = int(order.get("oid"))
            except (TypeError, ValueError):
                continue
            if price is None or size is None or price <= 0 or size <= 0:
                continue
            side_notional += price * size
            candidates.append((abs(price - current_mid), oid, order))

        if side_notional <= side_cap or len(candidates) <= 1:
            continue
        # Reserve the single cancellation for the entire worker round,
        # including failed or uncertain requests.
        cache["lifecycle_p8_cancel_attempted"] = True
        _distance, oid, exchange_order = max(candidates, key=lambda item: (item[0], item[1]))
        request = {"coin": coin, "oid": oid}
        try:
            reserve_grid_exchange_actions(cache)
            result = ctx["exchange"].bulk_cancel([request])
        except Exception as exc:
            audit_grid_action(
                "grid_p8_order_cap_cancel_error", coin=coin, grid_id=row.get("id"),
                side=side, oid=oid, side_notional=decimal_to_plain(side_notional),
                withdrawable=decimal_to_plain(withdrawable), margin_mode=("isolated" if isolated else "cross"),
                leverage=decimal_to_plain(leverage) if isolated else None,
                cap=decimal_to_plain(side_cap), error=str(exc),
            )
            continue
        audit_grid_action(
            "grid_p8_order_cap_cancel", coin=coin, grid_id=row.get("id"),
            side=side, oid=oid, side_notional=decimal_to_plain(side_notional),
            withdrawable=decimal_to_plain(withdrawable), margin_mode=("isolated" if isolated else "cross"),
            leverage=decimal_to_plain(leverage) if isolated else None,
            cap=decimal_to_plain(side_cap), result=result,
        )
        if not isinstance(result, dict) or result.get("status") != "ok":
            continue
        cancelled, _errors = successful_cancel_oids(result, [request])
        if oid not in cancelled:
            continue

        entry = None
        for candidate in levels:
            if (
                not isinstance(candidate, dict)
                or str(candidate.get("status") or "") != "active"
                or candidate.get("oid") is None
            ):
                continue
            try:
                candidate_oid = int(candidate["oid"])
            except (KeyError, TypeError, ValueError):
                continue
            if candidate_oid == oid:
                entry = candidate
                break
        if entry is None:
            price = decimal_or_none(exchange_order.get("limitPx", exchange_order.get("price")))
            size = decimal_or_none(exchange_order.get("sz", exchange_order.get("size")))
            if price is None or size is None or price <= 0 or size <= 0:
                # Exchange confirmed the cancel, but malformed order details
                # cannot safely be converted into a restorable P3 obligation.
                audit_grid_action(
                    "grid_p8_order_cap_cancel_unrestorable", coin=coin,
                    grid_id=row.get("id"), oid=oid, side=side,
                )
                changed = True
                cancelled_count += 1
                continue
            entry = grid_order_entry(
                row, coin, ctx["asset"], is_buy, price, False,
                size=size, gap=decimal_or_none(row.get("gap_rate")), preserve_size=True,
            )
            entry.update({
                "grid_leg": 1,
                "created_at": int(ctx["now"]),
                "birth_source": "p8_order_cap",
                "preserve_fill_size": True,
                "p8_source_oid": oid,
                "grid_id": row.get("id"),
            })
            levels.append(entry)

        # The open-order snapshot's sz is the exchange-confirmed unfilled
        # quantity at cancellation time.  Requeue that residual, not the
        # original submitted size; for bundles scale every chain slice by the
        # same exact ratio before detaching the OID.
        remaining_size = decimal_or_none(exchange_order.get("sz", exchange_order.get("size")))
        if remaining_size is not None and remaining_size > 0:
            set_grid_order_size_exact(entry, remaining_size)
            if isinstance(entry.get("p8_chain_allocations"), list):
                entry["p8_chain_allocations"] = lifecycle_p8_scaled_chain_allocations(
                    entry["p8_chain_allocations"], remaining_size
                )
        elif isinstance(entry.get("p8_chain_allocations"), list):
            # The exchange confirmed cancellation but returned no usable
            # residual.  Preserve the bundle for manual reconciliation rather
            # than requeueing a potentially duplicated full quantity.
            entry["status"] = "manual_review"
            entry["last_error"] = "P8 bundle cancel confirmed without residual size; reconciliation required"
            entry["p8_cancelled_oid"] = oid
            entry["oid"] = None
            changed = True
            cancelled_count += 1
            audit_grid_action(
                "grid_p8_bundle_cancel_residual_unknown", coin=coin,
                grid_id=row.get("id"), oid=oid,
            )
            continue

        chain_id = economic_chain_id(row, entry)
        entry["p8_source_oid"] = oid
        entry["p8_cancelled_at"] = int(ctx["now"])
        entry["p8_restore_budget_pending"] = True
        entry["p8_cancel_side_notional"] = decimal_to_plain(side_notional)
        entry["p8_cancel_budget_cap"] = decimal_to_plain(side_cap)
        entry["p8_cancel_budget_excess"] = decimal_to_plain(side_notional - side_cap)
        entry["oid"] = None
        entry["status"] = GRID_CHAIN_DEBT_STATUS
        entry["chain_debt_at"] = int(ctx["now"])
        entry["last_error"] = (
            f"P8 cancelled to enforce per-side {'max(leverage, withdrawable*leverage)' if isolated else 'max(100, withdrawable*100)'} notional cap; queued for P3"
        )
        entry.pop("submitted_at", None)
        entry.pop("p3_queue_seq", None)
        lifecycle_assign_p3_queue_tail_seqs(
            [entry], cache, row, reason="P8 单边非减仓挂单金额超限，撤单后排队恢复"
        )
        if entry in levels:
            levels.remove(entry)
            levels.append(entry)
        audit_grid_action(
            "grid_p8_order_cap_requeued", coin=coin, grid_id=row.get("id"),
            economic_chain_id=chain_id, side=side, cancelled_oid=oid,
            p3_queue_seq=entry.get("p3_queue_seq"),
            side_notional=decimal_to_plain(side_notional),
            budget_excess=decimal_to_plain(side_notional - side_cap),
            withdrawable=decimal_to_plain(withdrawable),
            margin_mode=("isolated" if isolated else "cross"),
            leverage=decimal_to_plain(leverage) if isolated else None,
            cap=decimal_to_plain(side_cap),
        )
        cancelled_count += 1
        changed = True
    return cancelled_count, changed


def lifecycle_p8_buckets(row: dict[str, Any]) -> list[dict[str, Any]]:
    buckets = row.setdefault("p8_partial_debts", [])
    if not isinstance(buckets, list):
        buckets = []
        row["p8_partial_debts"] = buckets
    return buckets


def lifecycle_refresh_p8_summary(row: dict[str, Any]) -> None:
    buckets = [bucket for bucket in lifecycle_p8_buckets(row) if isinstance(bucket, dict)]
    total_value = sum(
        (decimal_or_none(bucket.get("weighted_notional")) or Decimal("0"))
        for bucket in buckets
    )
    row["p8_partial_debt_count"] = len(buckets)
    row["p8_partial_debt_value"] = decimal_to_plain(total_value)
    if not buckets:
        row.pop("p8_partial_debts", None)


def lifecycle_p8_batch_sizes(
    total_size: Decimal,
    price: Decimal,
    sz_decimals: int,
) -> tuple[list[Decimal], Decimal]:
    """Split one P8 bucket into exchange-valid batches just above $10.

    P8 keeps a weighted-average price and an aggregate size, so batches use
    that price while preserving the complete aggregate size.  The strict
    ``> MIN_NOTIONAL`` check is intentional: an order at exactly $10 can be
    rejected by the exchange, and a size step is added when necessary.  Any
    quantity below one valid batch remains in P8 for the next accumulation.
    """
    if total_size <= 0 or price <= 0:
        return [], Decimal("0")
    step = Decimal(1).scaleb(-sz_decimals)
    minimum_size = grid_size_for_min_notional(
        Decimal("0"), price, sz_decimals, MIN_NOTIONAL
    )
    while minimum_size * price <= MIN_NOTIONAL:
        minimum_size += step
    total_units = int((total_size / step).to_integral_value(rounding=ROUND_FLOOR))
    minimum_units = int((minimum_size / step).to_integral_value(rounding=ROUND_FLOOR))
    if minimum_units <= 0 or total_units < minimum_units:
        return [], total_size

    batch_count, remainder_units = divmod(total_units, minimum_units)
    batch_units = [minimum_units] * batch_count
    remainder_size = Decimal(remainder_units) * step
    return [Decimal(units) * step for units in batch_units], remainder_size


def lifecycle_p8_scaled_chain_allocations(
    allocations: Any, target_size: Decimal
) -> list[dict[str, Any]]:
    """Scale a P8 bundle's per-chain size slices without losing lineage."""
    if not isinstance(allocations, list) or target_size <= 0:
        return []
    valid: list[dict[str, Any]] = []
    total = Decimal("0")
    for raw in allocations:
        if not isinstance(raw, dict):
            return []
        chain_id = str(raw.get("economic_chain_id") or "").strip()
        size = decimal_or_none(raw.get("size"))
        if not chain_id or size is None or size <= 0:
            return []
        item = deepcopy(raw)
        item["economic_chain_id"] = chain_id
        item["size"] = decimal_to_plain(size)
        valid.append(item)
        total += size
    if not valid or total <= 0:
        return []
    result: list[dict[str, Any]] = []
    allocated = Decimal("0")
    for index, item in enumerate(valid):
        original = Decimal(item["size"])
        size = target_size - allocated if index + 1 == len(valid) else target_size * original / total
        allocated += size
        if size <= 0:
            continue
        item["size"] = decimal_to_plain(size)
        result.append(item)
    return result


def lifecycle_p8_split_chain_allocations(
    allocations: list[dict[str, Any]], batch_sizes: list[Decimal]
) -> tuple[list[list[dict[str, Any]]], list[dict[str, Any]]]:
    """Split chain slices into physical orders in deterministic FIFO order."""
    remaining = lifecycle_p8_scaled_chain_allocations(
        allocations,
        sum((decimal_or_none(item.get("size")) or Decimal("0") for item in allocations), Decimal("0")),
    )
    batches: list[list[dict[str, Any]]] = []
    for batch_size in batch_sizes:
        needed = batch_size
        batch: list[dict[str, Any]] = []
        while needed > 0 and remaining:
            item = remaining[0]
            available = decimal_or_none(item.get("size")) or Decimal("0")
            take = min(needed, available)
            part = deepcopy(item)
            part["size"] = decimal_to_plain(take)
            item_notional = decimal_or_none(item.get("weighted_notional")) or Decimal("0")
            part_notional = item_notional * take / available if available > 0 else Decimal("0")
            part["weighted_notional"] = decimal_to_plain(part_notional)
            batch.append(part)
            needed -= take
            available -= take
            if available <= 0:
                remaining.pop(0)
            else:
                item["size"] = decimal_to_plain(available)
                item["weighted_notional"] = decimal_to_plain(item_notional - part_notional)
        if needed > Decimal("0.000000000001"):
            raise ValueError("P8 batch allocation exceeded its source quantities")
        batches.append(batch)
    return batches, remaining


def lifecycle_accumulate_p8_partial_debt(
    row: dict[str, Any],
    source: dict[str, Any],
    remaining_size: Decimal,
    price: Decimal,
    now: int,
) -> bool:
    """Accumulate one unfilled leg-1 remainder in its Grid/side P8 bucket."""
    side = str(source.get("side") or "")
    if side not in {"buy", "sell"} or remaining_size <= 0 or price <= 0:
        return False
    chain_allocations = lifecycle_p8_scaled_chain_allocations(
        source.get("p8_chain_allocations"), remaining_size
    )
    if isinstance(source.get("p8_chain_allocations"), list) and source.get("p8_chain_allocations") and not chain_allocations:
        return False
    if not chain_allocations:
        chain_id = str(source.get("economic_chain_id") or "").strip()
        if not chain_id:
            chain_id = economic_chain_id(row, source)
        chain_allocations = [{
            "economic_chain_id": chain_id,
            "size": decimal_to_plain(remaining_size),
            "grid_leg": lifecycle_leg(source),
            "iteration": lifecycle_iteration(source),
            "source_oids": list(source.get("p8_source_oids") or []),
            "source_count": int(source.get("p8_source_count") or 0),
        }]
    for allocation in chain_allocations:
        source_oids: list[int] = []
        values = list(allocation.get("source_oids") or [])
        values.append(source.get("oid"))
        for value in values:
            try:
                source_oids.append(int(value))
            except (TypeError, ValueError):
                continue
        allocation["source_oids"] = sorted(set(source_oids))
        allocation["weighted_notional"] = decimal_to_plain(
            (decimal_or_none(allocation.get("size")) or Decimal("0")) * price
        )
    buckets = lifecycle_p8_buckets(row)
    bucket = next(
        (
            candidate
            for candidate in buckets
            if isinstance(candidate, dict)
            and str(candidate.get("side") or "") == side
            and isinstance(candidate.get("allocations"), list)
        ),
        None,
    )
    if bucket is None:
        bucket = {
            "side": side,
            "is_buy": side == "buy",
            "size": "0",
            "weighted_notional": "0",
            "weighted_avg_price": "0",
            "source_count": 0,
            "source_oids": [],
            "allocations": [],
            "created_at": now,
        }
        buckets.append(bucket)
    stored = {
        str(item.get("economic_chain_id") or ""): item
        for item in bucket.get("allocations") or []
        if isinstance(item, dict) and item.get("economic_chain_id")
    }
    added = False
    for incoming in chain_allocations:
        chain_id = str(incoming["economic_chain_id"])
        item = stored.get(chain_id)
        if item is None:
            item = {
                "economic_chain_id": chain_id,
                "size": "0",
                "weighted_notional": "0",
                "weighted_avg_price": "0",
                "grid_leg": int(incoming.get("grid_leg") or 0),
                "iteration": int(incoming.get("iteration") or 0),
                "source_count": 0,
                "source_oids": [],
            }
            bucket["allocations"].append(item)
            stored[chain_id] = item
        known_oids = {int(value) for value in item.get("source_oids") or [] if str(value).isdigit()}
        incoming_oids = {int(value) for value in incoming.get("source_oids") or [] if str(value).isdigit()}
        if incoming_oids and incoming_oids.issubset(known_oids):
            continue
        old_size = decimal_or_none(item.get("size")) or Decimal("0")
        old_notional = decimal_or_none(item.get("weighted_notional")) or Decimal("0")
        add_size = decimal_or_none(incoming.get("size")) or Decimal("0")
        add_notional = decimal_or_none(incoming.get("weighted_notional")) or add_size * price
        total_chain_size = old_size + add_size
        total_chain_notional = old_notional + add_notional
        item["size"] = decimal_to_plain(total_chain_size)
        item["weighted_notional"] = decimal_to_plain(total_chain_notional)
        item["weighted_avg_price"] = decimal_to_plain(total_chain_notional / total_chain_size)
        item["source_oids"] = sorted(known_oids.union(incoming_oids))
        item["source_count"] = int(item.get("source_count") or 0) + int(incoming.get("source_count") or 1)
        added = True
    if not added:
        return False
    all_allocations = [item for item in bucket["allocations"] if isinstance(item, dict)]
    total_size = sum((decimal_or_none(item.get("size")) or Decimal("0") for item in all_allocations), Decimal("0"))
    total_notional = sum((decimal_or_none(item.get("weighted_notional")) or Decimal("0") for item in all_allocations), Decimal("0"))
    bucket["size"] = decimal_to_plain(total_size)
    bucket["weighted_notional"] = decimal_to_plain(total_notional)
    bucket["weighted_avg_price"] = decimal_to_plain(total_notional / total_size)
    bucket["source_count"] = sum(int(item.get("source_count") or 0) for item in all_allocations)
    bucket["source_oids"] = sorted({oid for item in all_allocations for oid in item.get("source_oids", [])})
    bucket["updated_at"] = now
    lifecycle_refresh_p8_summary(row)
    return True


def lifecycle_merge_p8_bucket(row: dict[str, Any], incoming: dict[str, Any], now: int) -> None:
    """Merge a migrated P8 remainder into the row's side bucket."""
    side = str(incoming.get("side") or "")
    size = decimal_or_none(incoming.get("size")) or Decimal("0")
    weighted_notional = decimal_or_none(incoming.get("weighted_notional")) or Decimal("0")
    if side not in {"buy", "sell"} or size <= 0 or weighted_notional <= 0:
        return
    buckets = lifecycle_p8_buckets(row)
    bucket = next(
        (
            candidate
            for candidate in buckets
            if isinstance(candidate, dict) and str(candidate.get("side") or "") == side
        ),
        None,
    )
    if bucket is None:
        bucket = {
            "side": side,
            "is_buy": side == "buy",
            "size": "0",
            "weighted_notional": "0",
            "weighted_avg_price": "0",
            "source_count": 0,
            "source_oids": [],
            "created_at": now,
        }
        buckets.append(bucket)
    old_size = decimal_or_none(bucket.get("size")) or Decimal("0")
    old_notional = decimal_or_none(bucket.get("weighted_notional")) or Decimal("0")
    total_size = old_size + size
    total_notional = old_notional + weighted_notional
    known_oids = {
        int(value)
        for value in bucket.get("source_oids") or []
        if isinstance(value, int) or str(value).isdigit()
    }
    incoming_oids = {
        int(value)
        for value in incoming.get("source_oids") or []
        if isinstance(value, int) or str(value).isdigit()
    }
    bucket["size"] = decimal_to_plain(total_size)
    bucket["weighted_notional"] = decimal_to_plain(total_notional)
    bucket["weighted_avg_price"] = decimal_to_plain(total_notional / total_size)
    bucket["source_count"] = int(bucket.get("source_count") or 0) + int(
        incoming.get("source_count") or 0
    )
    bucket["source_oids"] = sorted(known_oids.union(incoming_oids))
    bucket["updated_at"] = now
    lifecycle_refresh_p8_summary(row)


def lifecycle_migrate_oversized_p8_debts(
    row: dict[str, Any],
    now: int,
    cache: dict[str, Any],
) -> int:
    """Split legacy P8-origin debt entries that predate batch metadata.

    Active exchange orders are deliberately left untouched here.  The operator
    migration must cancel those OIDs first, then rerun the same transformation
    with no live order attached; this prevents a state-only split from creating
    duplicate exchange orders.
    """
    levels = row.setdefault("levels", [])
    migrated = 0
    debt_statuses = {
        GRID_MARGIN_STATUS,
        GRID_CHAIN_DEBT_STATUS,
        GRID_P8_REACCUMULATE_STATUS,
    }
    for entry in list(levels):
        if (
            not isinstance(entry, dict)
            or entry.get("birth_source") != "p8_partial_debt"
            or entry.get("oid") is not None
            or str(entry.get("status") or "") not in debt_statuses
        ):
            continue
        try:
            if int(entry.get("p8_batch_count") or 0) > 1:
                continue
        except (TypeError, ValueError):
            pass
        weighted_notional = decimal_or_none(entry.get("p8_weighted_notional")) or Decimal("0")
        average_price = decimal_or_none(entry.get("p8_weighted_avg_price"))
        size = decimal_or_none(entry.get("size")) or Decimal("0")
        if weighted_notional <= Decimal("50") or average_price is None or average_price <= 0:
            continue
        if size <= 0:
            size = weighted_notional / average_price
        side = str(entry.get("side") or "")
        if side not in {"buy", "sell"}:
            continue

        bucket = {
            "side": side,
            "is_buy": side == "buy",
            "size": decimal_to_plain(size),
            "weighted_notional": decimal_to_plain(weighted_notional),
            "weighted_avg_price": decimal_to_plain(average_price),
            "source_count": int(entry.get("p8_source_count") or 0),
            "source_oids": list(entry.get("p8_source_oids") or []),
            "allocations": ([{
                "economic_chain_id": str(entry.get("economic_chain_id") or "").strip(),
                "size": decimal_to_plain(size),
                "weighted_notional": decimal_to_plain(weighted_notional),
                "weighted_avg_price": decimal_to_plain(average_price),
                "grid_leg": lifecycle_leg(entry),
                "iteration": lifecycle_iteration(entry),
                "source_count": int(entry.get("p8_source_count") or 0),
                "source_oids": list(entry.get("p8_source_oids") or []),
            }] if str(entry.get("economic_chain_id") or "").strip() else []),
            "created_at": int(entry.get("p8_promoted_at") or now),
        }
        if not bucket["allocations"]:
            continue
        temporary_row = dict(row)
        temporary_row["levels"] = []
        temporary_row["p8_partial_debts"] = [bucket]
        temporary_row.pop("p8_partial_debt_count", None)
        temporary_row.pop("p8_partial_debt_value", None)
        promoted, _changed = lifecycle_process_p8(temporary_row, now, cache)
        children = temporary_row.get("levels") or []
        if not promoted or not children:
            continue

        parent_chain_id = entry.get("economic_chain_id")
        original_queue_seq = entry.get("p3_queue_seq")
        for child in children:
            child["status"] = str(entry.get("status") or GRID_CHAIN_DEBT_STATUS)
            child["legacy_p8_migrated_at"] = now
            if parent_chain_id:
                child["p8_parent_economic_chain_id"] = parent_chain_id
        if original_queue_seq is not None:
            children[0]["p3_queue_seq"] = original_queue_seq
        levels.remove(entry)
        levels.extend(children)
        for remainder in temporary_row.get("p8_partial_debts") or []:
            lifecycle_merge_p8_bucket(row, remainder, now)
        migrated += 1
    if migrated:
        row["p8_oversized_debt_migrated"] = int(
            row.get("p8_oversized_debt_migrated") or 0
        ) + migrated
        row["p8_oversized_debt_migrated_at"] = now
    return migrated


def lifecycle_process_p8(
    row: dict[str, Any],
    now: int,
    cache: dict[str, Any],
) -> tuple[int, bool]:
    """Promote chain-attributed partial debt as multi-chain P3 bundles.

    Legacy aggregate buckets without per-chain allocations remain untouched:
    their historical chain ownership cannot be inferred safely from a side and
    an aggregate notional alone.
    """
    buckets = lifecycle_p8_buckets(row)
    if not buckets:
        lifecycle_refresh_p8_summary(row)
        return 0, False
    levels = row.setdefault("levels", [])
    sz_decimals = int(row.get("sz_decimals") or 0)
    asset = {"szDecimals": sz_decimals}
    coin = str(row.get("coin") or "")
    promoted = 0
    changed = False
    for side in ("buy", "sell"):
        side_buckets = [
            bucket for bucket in buckets
            if isinstance(bucket, dict)
            and str(bucket.get("side") or "") == side
            and isinstance(bucket.get("allocations"), list)
        ]
        allocations_by_chain: dict[str, dict[str, Any]] = {}
        invalid_allocation = False
        for bucket in side_buckets:
            for raw in bucket.get("allocations") or []:
                if not isinstance(raw, dict):
                    invalid_allocation = True
                    break
                chain_id = str(raw.get("economic_chain_id") or "").strip()
                chain_size = decimal_or_none(raw.get("size")) or Decimal("0")
                chain_notional = decimal_or_none(raw.get("weighted_notional")) or Decimal("0")
                if not chain_id or chain_size <= 0 or chain_notional <= 0:
                    invalid_allocation = True
                    break
                item = allocations_by_chain.get(chain_id)
                if item is None:
                    item = deepcopy(raw)
                    item["size"] = "0"
                    item["weighted_notional"] = "0"
                    item["source_oids"] = []
                    item["source_count"] = 0
                    allocations_by_chain[chain_id] = item
                item["size"] = decimal_to_plain((decimal_or_none(item.get("size")) or Decimal("0")) + chain_size)
                item["weighted_notional"] = decimal_to_plain((decimal_or_none(item.get("weighted_notional")) or Decimal("0")) + chain_notional)
                item["source_count"] = int(item.get("source_count") or 0) + int(raw.get("source_count") or 0)
                item["source_oids"] = sorted(set(item.get("source_oids") or []).union(raw.get("source_oids") or []))
            if invalid_allocation:
                break
        if invalid_allocation:
            continue
        allocations = list(allocations_by_chain.values())
        size = sum((decimal_or_none(item.get("size")) or Decimal("0") for item in allocations), Decimal("0"))
        weighted_notional = sum((decimal_or_none(item.get("weighted_notional")) or Decimal("0") for item in allocations), Decimal("0"))
        if size <= 0 or weighted_notional <= MIN_NOTIONAL or not allocations:
            continue
        average_price = weighted_notional / size
        price = rounded_perp_price(average_price, sz_decimals)
        if price <= 0 or size * price <= MIN_NOTIONAL:
            continue
        batch_sizes, _unused_remainder = lifecycle_p8_batch_sizes(size, price, sz_decimals)
        if not batch_sizes:
            continue
        batch_allocations, remaining_allocations = lifecycle_p8_split_chain_allocations(allocations, batch_sizes)
        batch_count = len(batch_sizes)
        for batch_index, (batch_size, batch_manifest) in enumerate(zip(batch_sizes, batch_allocations), start=1):
            if sum((decimal_or_none(item.get("size")) or Decimal("0") for item in batch_manifest), Decimal("0")) != batch_size:
                raise ValueError("P8 bundle allocation quantity does not match its order size")
            order = grid_order_entry(
                row, coin, asset, side == "buy", price, False,
                size=batch_size, gap=Decimal(str(row["gap_rate"])), preserve_size=True,
            )
            primary = batch_manifest[0]
            order.update({
                "economic_chain_id": str(primary["economic_chain_id"]),
                "p8_chain_allocations": batch_manifest,
                "p8_bundle_id": f"p8-{uuid.uuid4().hex}",
                "status": GRID_CHAIN_DEBT_STATUS,
                "oid": None,
                "grid_leg": int(primary.get("grid_leg") or 1),
                "iteration": int(primary.get("iteration") or 0),
                "birth_source": "p8_partial_debt",
                "preserve_fill_size": True,
                "p8_promoted_at": now,
                "p8_weighted_notional": decimal_to_plain(batch_size * price),
                "p8_weighted_avg_price": decimal_to_plain(average_price),
                "p8_batch_index": batch_index,
                "p8_batch_count": batch_count,
                "p8_batch_total_size": decimal_to_plain(size),
                "p8_batch_total_notional": decimal_to_plain(weighted_notional),
                "p8_batch_source_oids": sorted({oid for item in batch_manifest for oid in item.get("source_oids", [])}),
                "chain_debt_at": now,
            })
            lifecycle_assign_p3_queue_tail_seqs([order], cache, row, reason="P8 按原经济链分配汇总部分成交余量")
            levels.append(order)
            promoted += 1

        # Replace only the attributable buckets.  Buckets without allocations
        # are legacy records and deliberately remain frozen for reconciliation.
        for bucket in side_buckets:
            buckets.remove(bucket)
        if remaining_allocations:
            remaining_size = sum((decimal_or_none(item.get("size")) or Decimal("0") for item in remaining_allocations), Decimal("0"))
            remaining_notional = sum((decimal_or_none(item.get("weighted_notional")) or Decimal("0") for item in remaining_allocations), Decimal("0"))
            buckets.append({
                "side": side,
                "is_buy": side == "buy",
                "size": decimal_to_plain(remaining_size),
                "weighted_notional": decimal_to_plain(remaining_notional),
                "weighted_avg_price": decimal_to_plain(remaining_notional / remaining_size),
                "source_count": sum(int(item.get("source_count") or 0) for item in remaining_allocations),
                "source_oids": sorted({oid for item in remaining_allocations for oid in item.get("source_oids", [])}),
                "allocations": remaining_allocations,
                "created_at": min(int(bucket.get("created_at") or now) for bucket in side_buckets),
                "updated_at": now,
            })
        changed = True
    lifecycle_refresh_p8_summary(row)
    return promoted, changed


def lifecycle_order_status_by_oid(ctx: dict[str, Any], oid: int) -> Any:
    """Share the P2 order-status read with the anomaly recovery scan."""
    cache = ctx.setdefault("order_status_by_oid", {})
    if oid not in cache:
        cache[oid] = ctx["info"].query_order_by_oid(ctx["account"], oid)
    return cache[oid]


def lifecycle_targeted_fill(
    ctx: dict[str, Any], oid: int, status: dict[str, Any], cache: dict[str, Any]
) -> dict[str, Any] | None:
    """Load only the terminal OID's fills, retaining raw trades for ledger ingestion."""
    from p2_stream_worker import expected_fill_size, targeted_order_fills
    from simple_hyper.p2_events import aggregate_fills

    raw = targeted_order_fills(sys.modules[__name__], ctx, oid, status, cache)
    merged = aggregate_fills(raw)
    expected = expected_fill_size(sys.modules[__name__], status)
    if merged is None and expected is not None and expected > 0:
        if cache.get("grid_action_phase") == GRID_LIFECYCLE_PHASE_P2:
            cache["p2_scan_failed"] = True
    if merged is not None:
        ctx.setdefault("fills_by_oid", {})[oid] = merged
        ctx.setdefault("targeted_raw_fills", {})[oid] = raw
    return merged


def lifecycle_reconcile_p2_intents(
    row: dict[str, Any], ctx: dict[str, Any], cache: dict[str, Any],
    target_oids: set[int] | None = None,
) -> bool:
    """Recover a submitted replacement without sending a second order."""
    levels = row.setdefault("levels", [])
    changed = False
    for source in list(levels):
        if not isinstance(source, dict):
            continue
        if target_oids is not None and str(source.get("oid")) not in {str(x) for x in target_oids}:
            continue
        intent = source.get("p2_replacement_intent")
        if not isinstance(intent, dict) or not intent.get("cloid"):
            continue
        if periodic_p2_deferred(ctx, cache, source.get("oid")):
            continue
        try:
            response = ctx["info"].query_order_by_cloid(
                ctx["account"], Cloid.from_str(str(intent["cloid"]))
            )
        except Exception:
            continue
        status = grid_order_status_name(response).lower()
        wrapper = response.get("order") if isinstance(response, dict) else None
        data = wrapper.get("order") if isinstance(wrapper, dict) else None
        child = intent.get("child")
        if not isinstance(data, dict) or not data.get("oid") or not isinstance(child, dict):
            continue  # Unknown is never proof that the order was not accepted.
        if status in {"rejected", "mintradentlrejected"}:
            source.pop("p2_replacement_intent", None)
            changed = True
            continue
        if status not in {"open", "resting", "filled"} and not grid_order_status_is_cancelled(response):
            continue
        child = deepcopy(child)
        child.update(oid=int(data["oid"]), status="active", submitted_at=ctx["now"])
        audit_grid_action(
            "grid_order_submit", coin=ctx["coin"], oid=child["oid"],
            economic_chain_id=child.get("economic_chain_id"), grid_id=row.get("id"),
            source_oid=child.get("source_oid"), grid_leg=child.get("grid_leg"),
            iteration=child.get("iteration"), p8_chain_allocations=child.get("p8_chain_allocations"),
            recovered_p2_cloid=intent["cloid"],
        )
        # A filled or canceled child is reconciled through the normal P2 path.
        levels.remove(source)
        levels.append(child)
        changed = True
    if changed:
        persist_lifecycle_intent(cache)
    return changed


def lifecycle_record_p2_fill(
    row: dict[str, Any], source: dict[str, Any], ctx: dict[str, Any], cache: dict[str, Any]
) -> bool:
    """Require complete exchange fills and a committed ledger entry before replacement."""
    from p2_stream_worker import expected_fill_size, record_fills_in_ledger
    from simple_hyper.p2_events import aggregate_fills

    try:
        oid = int(source["oid"])
        response = lifecycle_order_status_by_oid(ctx, oid)
        expected = expected_fill_size(sys.modules[__name__], response)
        if expected is None or expected <= 0:
            return False
        if "p2_event_raw_fills" in cache:
            raw = cache["p2_event_raw_fills"]
        elif oid in ctx.get("targeted_raw_fills", {}):
            raw = ctx["targeted_raw_fills"][oid]
        else:
            raw = [fill for page in cache.get("fills", {}).values() for fill in page
                   if isinstance(fill, dict) and str(fill.get("oid")) == str(oid)
                   and fill_matches_coin(str(fill.get("coin") or ""), ctx["coin"])]
            if not raw:
                lifecycle_targeted_fill(ctx, oid, response, cache)
                raw = ctx.get("targeted_raw_fills", {}).get(oid, [])
        merged = aggregate_fills(raw)
        if not merged or decimal_or_none(merged.get("sz")) != expected:
            return False
        economic_chain_id(row, source)
        if oid not in cache.get("p2_committed_fill_oids", set()):
            record_fills_in_ledger(sys.modules[__name__], source, raw)
        source["fill"] = merged
        cache.pop("lifecycle_economic_chain_accounting", None)
        cache.pop("lifecycle_economic_chain_fill_oids", None)
        return True
    except Exception as exc:
        print(f"trail_worker: p2 ledger oid={source.get('oid')} retry={type(exc).__name__}")
        return False


@contextmanager
def p2_stage(cache, name):
    timings = cache.get("p2_stage_ms")
    if timings is None:
        yield
        return
    started = time.monotonic()
    try:
        yield
    finally:
        timings[name] = round(timings.get(name, 0) + (time.monotonic() - started) * 1000, 1)


def periodic_p2_deferred(ctx, cache, oid, status=None, fill=None):
    cutoff = cache.get("p2_cutoff")
    if cutoff is None:
        return False
    from simple_hyper.p2_events import after_cutoff
    from p2_stream_worker import inbox_path
    return after_cutoff(inbox_path(), ctx["network"], ctx["account"], oid, cutoff, status, fill)


def lifecycle_process_fills(
    row: dict[str, Any],
    ctx: dict[str, Any],
    cache: dict[str, Any],
    target_oids: set[int] | None = None,
) -> tuple[int, bool]:
    levels = row.setdefault("levels", [])
    newly_filled: list[dict[str, Any]] = []
    net_size_before_by_entry: dict[int, Decimal | None] = {}
    changed = lifecycle_reconcile_p2_intents(row, ctx, cache, target_oids)
    for entry in list(levels):
        if not isinstance(entry, dict) or not entry.get("side"):
            continue
        if target_oids is not None and str(entry.get("oid")) not in {str(x) for x in target_oids}:
            continue
        if entry.get("p2_replacement_intent"):
            continue
        if is_reconciled_history(entry):
            continue
        if bool(entry.get("replacement_pending")):
            if periodic_p2_deferred(ctx, cache, entry.get("oid"), fill=entry.get("fill")):
                continue
            with p2_stage(cache, "chain"):
                net_size_before = lifecycle_chain_net_size_before_order(entry, cache)
            net_size_before_by_entry[id(entry)] = net_size_before
            if net_size_before is not None:
                expected_leg = (
                    0 if abs(net_size_before) <= Decimal("0.000000000001") else 1
                )
                if lifecycle_leg(entry) != expected_leg:
                    entry["grid_leg"] = expected_leg
                    changed = True
            newly_filled.append(entry)
            continue
        if str(entry.get("status") or "") == "filled":
            # A filled row without replacement_pending is terminal history.
            continue
        if str(entry.get("status") or "") != "active":
            continue
        try:
            oid = int(entry.get("oid"))
        except (TypeError, ValueError):
            continue
        if oid in ctx["open_oids"] or periodic_p2_deferred(ctx, cache, oid):
            continue
        fill = ctx["fills_by_oid"].get(oid)
        if cache.get("p2_cutoff") is not None and fill is None:
            terminal = lifecycle_order_status_by_oid(ctx, oid)
            if periodic_p2_deferred(ctx, cache, oid, terminal):
                continue
        with p2_stage(cache, "chain"):
            net_size_before = lifecycle_chain_net_size_before_order(entry, cache)
        net_size_before_by_entry[id(entry)] = net_size_before
        if net_size_before is not None:
            expected_leg = (
                0 if abs(net_size_before) <= Decimal("0.000000000001") else 1
            )
            if lifecycle_leg(entry) != expected_leg:
                entry["grid_leg"] = expected_leg
                changed = True
        order_status = None
        if fill is None or lifecycle_leg(entry) == 1:
            order_status = lifecycle_order_status_by_oid(ctx, oid)
        if periodic_p2_deferred(ctx, cache, oid, order_status, fill):
            continue
        if fill is None and order_status is not None and cache.get("p2_durable_submissions"):
            fill = lifecycle_targeted_fill(ctx, oid, order_status, cache)
            from p2_stream_worker import expected_fill_size
            expected = expected_fill_size(sys.modules[__name__], order_status)
            if periodic_p2_deferred(ctx, cache, oid, order_status, fill):
                continue
            if expected is not None and expected > 0 and fill is None:
                continue
        # ``origSz > sz`` can also be caused by an in-place resize.  In P2,
        # only a fill record keyed by this OID authorizes the partial-fill
        # bookkeeping and P8 remainder path; otherwise leave the order for
        # the guarded P2 anomaly scan to classify as an intact cancellation.
        partial_fill_size = (
            grid_order_status_partial_fill_size(order_status)
            if fill is not None
            else None
        )
        if partial_fill_size is not None:
            entry["filled_size"] = decimal_to_plain(partial_fill_size)
            entry["confirmed_partial_filled_oid"] = oid
            entry["exchange_cancel_status"] = grid_order_status_name(order_status)
            partial_remainder = grid_order_status_partial_remainder(order_status)
            if partial_remainder is not None:
                remaining_size, exchange_price = partial_remainder
                entry["partial_unfilled_size"] = decimal_to_plain(remaining_size)
                if exchange_price is not None:
                    entry["partial_unfilled_price"] = decimal_to_plain(exchange_price)
        elif fill is None:
            if grid_order_status_name(order_status) != "filled":
                continue
            entry["confirmed_filled_oid"] = oid
        if fill is not None:
            entry["fill"] = fill
        entry["status"] = "filled"
        entry["filled_at"] = ctx["now"]
        entry["replacement_pending"] = True
        newly_filled.append(entry)
        changed = True

    submitted = 0
    isolated_ready: set[str] = cache.setdefault("lifecycle_isolated_ready", set())
    for source in newly_filled:
        if cache.get("p2_durable_submissions") and not lifecycle_record_p2_fill(row, source, ctx, cache):
            continue
        if cache.get("p2_durable_submissions"):
            with p2_stage(cache, "chain"):
                before = lifecycle_chain_net_size_before_order(source, cache)
            net_size_before_by_entry[id(source)] = before
            if before is not None:
                source["grid_leg"] = 0 if abs(before) <= Decimal("0.000000000001") else 1
        chain_id = economic_chain_id(row, source)
        if not source.get("economic_fill_audited_at"):
            fill_price, fill_size = lifecycle_fill_price_size(source)
            audit_grid_action(
                "grid_fill_confirmed",
                coin=ctx["coin"],
                grid_id=row.get("id"),
                economic_chain_id=chain_id,
                oid=source.get("oid"),
                side=source.get("side"),
                price=decimal_to_plain(fill_price) if fill_price is not None else None,
                size=decimal_to_plain(fill_size) if fill_size is not None else None,
                grid_leg=lifecycle_leg(source),
                iteration=lifecycle_iteration(source),
                birth_source=source.get("birth_source"),
                birth_slot=source.get("birth_slot"),
                fill=source.get("fill"),
            )
            source["economic_fill_audited_at"] = ctx["now"]
            changed = True
        if source.get("confirmed_partial_filled_oid") is not None and lifecycle_leg(source) == 1:
            remaining_size = decimal_or_none(source.get("partial_unfilled_size"))
            if remaining_size is None:
                original_size = decimal_or_none(source.get("size")) or Decimal("0")
                filled_size = decimal_or_none(source.get("filled_size")) or Decimal("0")
                remaining_size = original_size - filled_size
            if remaining_size == 0:
                # Compatibility for rows persisted while a terminal full fill
                # (origSz > 0, sz == 0) was misclassified as a partial fill.
                # Clear the partial marker so P2 builds the normal opposite
                # leg from the confirmed resting fill instead of trying to
                # accumulate a zero-sized P8 remainder forever.
                source["confirmed_filled_oid"] = source.pop("confirmed_partial_filled_oid")
                source.pop("partial_unfilled_size", None)
                source.pop("partial_unfilled_price", None)
                if source.get("last_error") == "partial leg-1 remainder could not enter P8":
                    source.pop("last_error", None)
            else:
                remaining_price = decimal_or_none(
                    source.get("partial_unfilled_price", source.get("price", source.get("limit_px")))
                )
                accumulated = (
                    remaining_size > 0
                    and remaining_price is not None
                    and lifecycle_accumulate_p8_partial_debt(
                        row, source, remaining_size, remaining_price, ctx["now"]
                    )
                )
                if not accumulated:
                    source["last_error"] = "partial leg-1 remainder could not enter P8"
                    continue
                if source in levels:
                    levels.remove(source)
                source["replacement_pending"] = False
                source["replacement_processed_at"] = ctx["now"]
                source["partial_chain_terminal_at"] = ctx["now"]
                source["partial_chain_terminal_reason"] = "partial_fill_remainder_moved_to_p8"
                changed = True
                continue
        position_size = decimal_or_none(ctx.get("position_size")) or Decimal("0")
        position_value = decimal_or_none(ctx.get("position_value")) or Decimal("0")
        net_size_before = net_size_before_by_entry.get(id(source))
        _source_fill_price, source_fill_size = lifecycle_fill_price_size(source)
        source_fill_size = lifecycle_p8_fill_size_for_chain(
            source, str(source.get("economic_chain_id") or "").strip(), source_fill_size
        )
        net_size_after_fill = None
        if net_size_before is not None and source_fill_size is not None:
            source_fill_is_buy = bool(source.get("is_buy")) or str(
                source.get("side") or ""
            ).lower() == "buy"
            net_size_after_fill = net_size_before + (
                source_fill_size if source_fill_is_buy else -source_fill_size
            )
        source_is_buy = (
            bool(source.get("is_buy"))
            if source.get("is_buy") is not None
            else str(source.get("side") or "").lower() == "buy"
        )
        replacement_is_buy = not source_is_buy
        replacement_adds_risk = grid_order_would_add_risk(
            position_size, replacement_is_buy
        )
        unified_leverage: Decimal | None = None
        if abs(position_value) > Decimal("10") and replacement_adds_risk:
            unified_leverage = decimal_or_none(ctx.get("unified_account_leverage"))
            if unified_leverage is None:
                unified_leverage = lifecycle_unified_account_leverage(ctx, cache)
            if unified_leverage is None:
                audit_grid_action(
                    "grid_p2_replacement_leverage_multiplier_fallback",
                    coin=ctx.get("coin"),
                    grid_id=row.get("id"),
                    economic_chain_id=chain_id,
                    oid=source.get("oid"),
                    account_leverage_multiplier="1",
                )
        child = lifecycle_replacement_from_fill(
            row,
            ctx["coin"],
            ctx["asset"],
            source,
            position_size,
            position_value,
            net_size_after_fill,
            unified_leverage,
        )
        if child is None:
            source["last_error"] = "filled lifecycle order could not build its replacement"
            continue
        source_allocations = source.get("p8_chain_allocations")
        if isinstance(source_allocations, list) and source_allocations:
            child_size = decimal_or_none(child.get("size")) or Decimal("0")
            child["p8_chain_allocations"] = lifecycle_p8_scaled_chain_allocations(
                source_allocations, child_size
            )
            if child["p8_chain_allocations"]:
                child["p8_bundle_id"] = f"p8-{uuid.uuid4().hex}"
                child["economic_chain_id"] = str(
                    child["p8_chain_allocations"][0]["economic_chain_id"]
                )
                for allocation in child["p8_chain_allocations"]:
                    allocation["grid_leg"] = int(child.get("grid_leg") or 0)
                    allocation["iteration"] = int(allocation.get("iteration") or 0)
        replacement_reduces_position = grid_order_reduces_position(
            child, ctx["position_size"]
        )
        set_grid_order_reduce_only(child, replacement_reduces_position)
        if replacement_reduces_position:
            child["zero_target_reduce_only"] = True
        with p2_stage(cache, "book"):
            lifecycle_ensure_context_book(ctx, cache)
        if cache.get("p2_durable_submissions"):
            cache["p2_submission_source"] = source
        try:
            result = lifecycle_submit_order(
                ctx["exchange"], ctx["coin"], child, ctx["now"], row, ctx["asset"],
                ctx["position_size"], ctx["current_mid"], ctx["best_bid"], ctx["best_ask"],
                isolated_ready, ctx["open_orders"], cache, search_outward=True,
                allow_non_reduce_only_fallback=not replacement_reduces_position,
            )
        finally:
            cache.pop("p2_submission_source", None)
        if source in levels:
            levels.remove(source)
        if result in {
            "submitted", GRID_MARGIN_STATUS, GRID_CHAIN_DEBT_STATUS,
        }:
            levels.append(child)
        elif result == GRID_P8_REACCUMULATE_STATUS:
            lifecycle_accumulate_p8_partial_debt(
                row,
                child,
                decimal_or_none(child.get("size")) or Decimal("0"),
                decimal_or_none(child.get("price", child.get("limit_px"))) or Decimal("0"),
                ctx["now"],
            )
        source["replacement_pending"] = False
        source["replacement_processed_at"] = ctx["now"]
        submitted += int(result == "submitted")
        changed = True
        if cache.get("p2_durable_submissions"):
            persist_lifecycle_intent(cache)
    return submitted, changed


def lifecycle_process_anomalies(row: dict[str, Any], ctx: dict[str, Any], cache: dict[str, Any]) -> tuple[int, bool]:
    levels = row.setdefault("levels", [])
    enqueued = 0
    changed = False
    for entry in list(levels):
        if isinstance(entry, dict) and is_reconciled_history(entry):
            continue
        if not isinstance(entry, dict) or str(entry.get("status") or "") != "active":
            continue
        try:
            oid = int(entry.get("oid"))
        except (TypeError, ValueError):
            continue
        if oid in ctx["open_oids"] or periodic_p2_deferred(ctx, cache, oid):
            continue
        fill = ctx["fills_by_oid"].get(oid)
        order_status = None
        if fill is None or lifecycle_leg(entry) == 1:
            order_status = lifecycle_order_status_by_oid(ctx, oid)
        if periodic_p2_deferred(ctx, cache, oid, order_status, fill):
            continue
        if fill is None and order_status is not None and cache.get("p2_durable_submissions"):
            fill = lifecycle_targeted_fill(ctx, oid, order_status, cache)
            from p2_stream_worker import expected_fill_size
            expected = expected_fill_size(sys.modules[__name__], order_status)
            if periodic_p2_deferred(ctx, cache, oid, order_status, fill):
                continue
            if expected is not None and expected > 0 and fill is None:
                continue
        status_name = grid_order_status_name(order_status)
        if status_name == "filled" or (fill is not None and not status_name):
            entry["status"] = "filled"
            entry["fill"] = fill if fill is not None else entry.get("fill")
            entry["replacement_pending"] = True
            entry["filled_at"] = ctx["now"]
            changed = True
            continue
        if status_name.strip().lower() in {"open", "resting"}:
            continue
        if status_name == "reduceOnlyCanceled" or grid_order_status_is_cancelled(order_status):
            # A smaller exchange ``sz`` is not sufficient proof of a fill:
            # an order may have been resized in place before the exchange
            # canceled it.  Only a fill record keyed by this OID can certify
            # the partial-fill -> P8 path.  Otherwise preserve the local
            # original size and send the whole leg-1 debt to the P3 tail.
            partial_fill_size = (
                grid_order_status_partial_fill_size(order_status)
                if fill is not None
                else None
            )
            if partial_fill_size is not None:
                partial_remainder = grid_order_status_partial_remainder(order_status)
                entry["status"] = "filled"
                entry["filled_size"] = decimal_to_plain(partial_fill_size)
                entry["confirmed_partial_filled_oid"] = oid
                entry["exchange_cancel_status"] = status_name
                entry["filled_at"] = ctx["now"]
                if partial_remainder is not None:
                    remaining_size, exchange_price = partial_remainder
                    remaining_price = exchange_price or decimal_or_none(
                        entry.get("price", entry.get("limit_px"))
                    )
                else:
                    original_size = decimal_or_none(entry.get("size")) or Decimal("0")
                    remaining_size = original_size - partial_fill_size
                    remaining_price = decimal_or_none(entry.get("price", entry.get("limit_px")))
                if lifecycle_leg(entry) == 1:
                    if (
                        remaining_price is None
                        or not lifecycle_accumulate_p8_partial_debt(
                            row, entry, remaining_size, remaining_price, ctx["now"]
                        )
                    ):
                        entry["last_error"] = "partial leg-1 remainder could not enter P8"
                        changed = True
                        continue
                    entry["replacement_pending"] = False
                    entry["partial_chain_terminal_at"] = ctx["now"]
                    entry["partial_chain_terminal_reason"] = "partial_fill_remainder_moved_to_p8"
                    if entry in levels:
                        levels.remove(entry)
                    changed = True
                    continue
                entry["replacement_pending"] = True
                changed = True
                continue
            if bool(entry.get("p10_never_cancel")):
                # P10's mirrored reverse is an outstanding economic
                # obligation.  Even an unexpected exchange cancellation must
                # return it to P3 instead of terminating the chain.
                entry["oid"] = None
                entry["status"] = GRID_CHAIN_DEBT_STATUS
                entry["chain_debt_at"] = ctx["now"]
                entry["p5_restore_queued_at"] = ctx["now"]
                entry["p10_restore"] = True
                entry.pop("p3_queue_seq", None)
                lifecycle_assign_p3_queue_seq_by_position(
                    entry, cache, ctx["position_size"], row,
                    reason="受保护反向单意外撤单，保留经济链等待恢复",
                )
                levels.remove(entry)
                levels.append(entry)
                enqueued += 1
                changed = True
                continue
            chain_net_size = lifecycle_chain_net_size(entry, cache)
            chain_profit = lifecycle_chain_profit_for_exit(
                entry, cache, current_mid=ctx.get("current_mid")
            )
            chain_flat = (
                chain_net_size is not None
                and abs(chain_net_size) <= Decimal("0.000000000001")
            )
            if chain_flat and chain_profit is not None and chain_profit >= 0:
                levels.remove(entry)
                changed = True
                continue
            if not chain_flat:
                size_text = "未确认" if chain_net_size is None else decimal_to_plain(chain_net_size)
                reason = f"交易所撤销订单，但链净成交数量为 {size_text}，不等于 0；保留 P3 恢复"
            elif chain_profit is None:
                reason = "交易所撤销订单，但按中间价的链盈亏未确认；保留 P3 恢复"
            else:
                reason = (
                    f"交易所撤销订单，但链盈亏为 {decimal_to_plain(chain_profit)} USDC；"
                    "未达到 >= 0 退出条件，保留 P3 恢复"
                )
            # Keep unfinished chains in P3; all restores remain subject to the
            # same withdrawable, spacing, and action-budget gates.
            entry["oid"] = None
            entry["status"] = GRID_CHAIN_DEBT_STATUS
            entry["chain_debt_at"] = ctx["now"]
            entry["p5_restore_queued_at"] = ctx["now"]
            # This is a new debt event, so it gets a new sequence
            # instead of reclaiming a position from an earlier debt.
            # Keep the existing economic chain: P5->P3 is recovery of the
            # same lifecycle leg, not a new economic birth.
            entry.pop("p3_queue_seq", None)
            lifecycle_assign_p3_queue_seq_by_position(
                entry, cache, ctx["position_size"], row,
                reason="P5 重整撤单后将原链单排队恢复",
            )
            levels.remove(entry)
            levels.append(entry)
            audit_grid_action(
                "grid_chain_exit_blocked_p3_requeued",
                coin=ctx["coin"],
                grid_id=row.get("id"),
                economic_chain_id=economic_chain_id(row, entry),
                cancelled_oid=oid,
                net_filled_size=(
                    decimal_to_plain(chain_net_size)
                    if chain_net_size is not None
                    else None
                ),
                chain_profit=(
                    decimal_to_plain(chain_profit)
                    if chain_profit is not None
                    else None
                ),
                p3_queue_seq=entry.get("p3_queue_seq"),
            )
            enqueued += 1
            changed = True
    return enqueued, changed


def persist_lifecycle_intent(cache: dict[str, Any]) -> None:
    rows = cache.get("grid_rows")
    if isinstance(rows, list):
        with p2_stage(cache, "intent_save"):
            save_server_batch(rows)


def lifecycle_birth_intents(row: dict[str, Any]) -> list[dict[str, Any]]:
    intents = row.setdefault("birth_market_intents", [])
    if not isinstance(intents, list):
        intents = []
        row["birth_market_intents"] = intents
    return intents


def lifecycle_create_birth_intent(
    row: dict[str, Any],
    market: dict[str, Any],
    source: str,
    now: int,
    cache: dict[str, Any],
    *,
    position_size_before: Decimal | None = None,
) -> dict[str, Any]:
    plan = market.get("plan") if isinstance(market.get("plan"), dict) else {}
    chain_id = new_economic_chain_id()
    intent = {
        "cloid": str(Cloid.from_int(uuid.uuid4().int)),
        "economic_chain_id": chain_id,
        "economic_chain_branch_version": 1,
        "source": source,
        "status": "submitting",
        "created_at": now,
        "market_is_buy": bool(plan.get("is_buy", market.get("is_buy"))),
        "market_size": decimal_to_plain(Decimal(str(plan.get("size", market.get("size", "0"))))),
        "market_limit_px": decimal_to_plain(Decimal(str(plan.get("limit_px", market.get("price", "0"))))),
    }
    if position_size_before is not None:
        intent["position_size_before"] = decimal_to_plain(position_size_before)
    market["economic_chain_id"] = chain_id
    lifecycle_birth_intents(row).append(intent)
    persist_lifecycle_intent(cache)
    return intent


def lifecycle_birth_intent_economic_chain_id(intent: dict[str, Any]) -> str:
    """Keep pre-migration cloid chains intact; new intents carry a short ID."""
    chain_id = str(intent.get("economic_chain_id") or "").strip()
    if not chain_id:
        chain_id = str(intent.get("cloid") or "").strip()
        if chain_id:
            intent["economic_chain_id"] = chain_id
    return chain_id


def lifecycle_birth_branch_chain_ids(
    intent: dict[str, Any],
    child_count: int,
    *,
    force_child_branch: bool = False,
) -> list[str]:
    """Return stable per-child IDs for newly created split P0/P4 chains."""
    root_chain_id = lifecycle_birth_intent_economic_chain_id(intent)
    if child_count <= 0:
        return []
    if (
        (child_count <= 1 and not force_child_branch)
        or int(intent.get("economic_chain_branch_version") or 0) < 1
    ):
        return [root_chain_id for _ in range(child_count)]
    return [f"{root_chain_id}_{index}" for index in range(1, child_count + 1)]


def lifecycle_remove_birth_intent(row: dict[str, Any], intent: dict[str, Any], cache: dict[str, Any]) -> None:
    intents = lifecycle_birth_intents(row)
    if intent in intents:
        intents.remove(intent)
    if not intents:
        row.pop("birth_market_intents", None)
    persist_lifecycle_intent(cache)


def lifecycle_has_birth_intent(row: dict[str, Any], source: str) -> bool:
    return any(
        isinstance(intent, dict) and str(intent.get("source") or "") == source
        for intent in row.get("birth_market_intents") or []
    )


def lifecycle_birth_twin_orders(
    row: dict[str, Any],
    asset: dict[str, Any],
    near_birth: dict[str, Any],
    fill_price: Decimal,
    fill_size: Decimal,
    _max_child_count: int | None = None,
    *,
    near_gap_multiple: Decimal = Decimal("2"),
) -> list[dict[str, Any]]:
    """Split a P0/P4 fill into size-aware near/far children."""
    gap = grid_entry_gap_rate(row, near_birth)
    sz_decimals = int(row.get("sz_decimals") or asset["szDecimals"])
    step = Decimal(1).scaleb(-sz_decimals)
    near_price = decimal_or_none(near_birth.get("price", near_birth.get("limit_px")))
    side = str(near_birth.get("side") or "")
    size_key = "base_buy_size" if side == "buy" else "base_sell_size"
    base_size = decimal_or_none(row.get(size_key))
    if base_size is not None:
        base_size = (base_size / step).to_integral_value(rounding=ROUND_FLOOR) * step
    child_count = 2
    if base_size is not None and base_size > 0 and fill_size > base_size * Decimal("3"):
        child_count = max(3, int((fill_size / base_size).to_integral_value(rounding=ROUND_FLOOR)))
    if _max_child_count is not None:
        child_count = max(2, min(child_count, _max_child_count))

    def fewer_layers_or_single() -> list[dict[str, Any]]:
        if child_count > 2:
            return lifecycle_birth_twin_orders(
                row,
                asset,
                near_birth,
                fill_price,
                fill_size,
                child_count - 1,
                near_gap_multiple=near_gap_multiple,
            )
        near_birth["birth_slot"] = "single"
        return [near_birth]

    child_size = ((fill_size / Decimal(child_count)) / step).to_integral_value(rounding=ROUND_FLOOR) * step
    child_sizes = [child_size for _ in range(child_count)]
    child_sizes[-1] = ((fill_size - child_size * Decimal(child_count - 1)) / step).to_integral_value(
        rounding=ROUND_FLOOR
    ) * step
    if (
        fill_price <= 0
        or gap <= 0
        or near_price is None
        or near_price <= 0
        or side not in {"buy", "sell"}
        or any(size <= 0 for size in child_sizes)
    ):
        return fewer_layers_or_single()

    active_prices = [
        price
        for entry in row.get("levels") or []
        if (
            isinstance(entry, dict)
            and str(entry.get("status") or "") == "active"
            and str(entry.get("side") or "") == side
        )
        if (price := decimal_or_none(entry.get("price", entry.get("limit_px")))) is not None
        and price > 0
    ]
    multiplier = Decimal("1") - gap if side == "buy" else Decimal("1") + gap
    price_search_attempts = (
        GRID_ALO_PRICE_ATTEMPT_LIMIT
        + len(active_prices) * 3
        + child_count * 3
    )

    def find_clear_outward_price(
        anchor_price: Decimal,
        generated_prices: list[Decimal],
    ) -> tuple[Decimal, int] | None:
        price = anchor_price
        for spacing_adjustments in range(price_search_attempts):
            generated_too_close = any(
                abs(price - generated_price) / generated_price <= gap * Decimal("0.95")
                for generated_price in generated_prices
                if generated_price > 0
            )
            if not generated_too_close and not lifecycle_active_price_too_close(row, side, price):
                return price, spacing_adjustments
            next_price = rounded_perp_price_outward(price * multiplier, sz_decimals, is_buy=side == "buy")
            if next_price <= 0 or next_price == price:
                return None
            price = next_price
        return None

    near_anchor_price = near_price
    near_result = find_clear_outward_price(near_anchor_price, [])
    if near_result is None:
        return []
    near_price, near_spacing_adjustments = near_result
    has_farther_active = False
    if side == "buy":
        farthest_active = min(active_prices) if active_prices else None
        if farthest_active is not None and farthest_active < near_price:
            has_farther_active = True
            far_boundary = farthest_active
        else:
            far_boundary = fill_price * (
                Decimal("1") - gap * (Decimal(child_count) + near_gap_multiple)
            )
            if far_boundary >= near_price:
                far_boundary = near_price * (Decimal("1") - gap * Decimal(child_count))
    elif side == "sell":
        farthest_active = max(active_prices) if active_prices else None
        if farthest_active is not None and farthest_active > near_price:
            has_farther_active = True
            far_boundary = farthest_active
        else:
            far_boundary = fill_price * (
                Decimal("1") + gap * (Decimal(child_count) + near_gap_multiple)
            )
            if far_boundary <= near_price:
                far_boundary = near_price * (Decimal("1") + gap * Decimal(child_count))

    far_prices: list[Decimal] = []
    far_metadata: list[tuple[Decimal, int]] = []
    for index in range(1, child_count):
        anchor_price = rounded_perp_price(
            near_price + (far_boundary - near_price) * Decimal(index) / Decimal(child_count),
            sz_decimals,
        )
        far_result = find_clear_outward_price(anchor_price, [near_price, *far_prices])
        if far_result is None:
            return []
        far_price, spacing_adjustments = far_result
        far_prices.append(far_price)
        far_metadata.append((anchor_price, spacing_adjustments))

    min_notional = max(
        MIN_NOTIONAL,
        decimal_or_none(row.get("min_order_value")) or MIN_NOTIONAL,
    )
    if (
        any(price <= 0 for price in far_prices)
        or child_sizes[0] * near_price < min_notional
        or any(size * price < min_notional for size, price in zip(child_sizes[1:], far_prices))
    ):
        return fewer_layers_or_single()

    set_grid_order_size_exact(near_birth, child_sizes[0])
    set_grid_order_price(near_birth, near_price)
    near_birth["birth_slot"] = "near"
    near_plan = near_birth.get("plan")
    if isinstance(near_plan, dict):
        near_plan["birth_slot"] = "near"
        near_plan["birth_size_fraction"] = Decimal("1") / Decimal(child_count)
        near_plan["birth_layer_count"] = child_count
        if near_spacing_adjustments:
            near_plan["birth_near_anchor_price"] = near_anchor_price
            near_plan["birth_near_spacing_adjustments"] = near_spacing_adjustments

    births = [near_birth]
    for index, (size, price, metadata) in enumerate(
        zip(child_sizes[1:], far_prices, far_metadata),
        start=1,
    ):
        far_birth = deepcopy(near_birth)
        set_grid_order_size_exact(far_birth, size)
        set_grid_order_price(far_birth, price)
        slot = "far" if child_count == 2 else f"far{index}"
        far_birth["birth_slot"] = slot
        far_plan = far_birth.get("plan")
        if isinstance(far_plan, dict):
            far_plan["birth_slot"] = slot
            far_plan["birth_size_fraction"] = Decimal("1") / Decimal(child_count)
            far_plan["birth_layer_count"] = child_count
            far_plan["birth_far_fraction"] = Decimal(index) / Decimal(child_count)
            if has_farther_active:
                far_plan["birth_far_anchor_source"] = (
                    "near_farthest_active_midpoint"
                    if child_count == 2
                    else "near_farthest_active_fraction"
                )
            else:
                far_plan["birth_far_anchor_source"] = (
                    "fill_3gap" if child_count == 2 else "fill_gap_ladder"
                )
            if has_farther_active:
                far_plan["birth_far_active_price"] = farthest_active
            anchor_price, spacing_adjustments = metadata
            if spacing_adjustments:
                far_plan["birth_far_anchor_price"] = anchor_price
                far_plan["birth_far_spacing_adjustments"] = spacing_adjustments
        births.append(far_birth)
    return births


def lifecycle_materialize_birth_intent(
    row: dict[str, Any],
    ctx: dict[str, Any],
    cache: dict[str, Any],
    intent: dict[str, Any],
    fill_price: Decimal,
    fill_size: Decimal,
) -> bool:
    if fill_price <= 0 or fill_size <= 0:
        intent["status"] = "filled_waiting_for_fill_details"
        intent["last_error"] = "market fill did not include a positive price and size"
        persist_lifecycle_intent(cache)
        return False
    cloid_text = str(intent.get("cloid") or "")
    chain_id = lifecycle_birth_intent_economic_chain_id(intent)
    levels = row.setdefault("levels", [])
    existing_entries = [
        entry
        for entry in levels
        if isinstance(entry, dict) and str(entry.get("birth_intent_cloid") or "") == cloid_text
    ]
    if any(not entry.get("birth_slot") for entry in existing_entries):
        # A pre-twin deployment may already have materialized this cloid as
        # one full-size birth.  Treat it as complete rather than duplicating it.
        lifecycle_remove_birth_intent(row, intent, cache)
        return True

    source = str(intent.get("source") or "")
    market_is_buy = bool(intent.get("market_is_buy"))
    if source == "panic":
        position_before = decimal_or_none(intent.get("position_size_before"))
        if position_before is None:
            # Legacy intents lack a pre-submit snapshot; use the reconciled
            # live position, which may already include this market fill.
            position_after = decimal_or_none(ctx.get("position_size")) or Decimal("0")
        else:
            position_after = position_before
            if position_before > 0 and not market_is_buy:
                position_after = max(Decimal("0"), position_before - fill_size)
            elif position_before < 0 and market_is_buy:
                position_after = min(Decimal("0"), position_before + fill_size)
        current_mid = decimal_or_none(ctx.get("current_mid")) or fill_price
        position_value_after = abs(position_after * current_mid)
        near_birth = panic_reversal_order_from_reduce(
            row,
            ctx["coin"],
            ctx["asset"],
            fill_price,
            market_is_buy,
            fill_size,
            position_after,
            grid_limit_policy_from_row(row),
            "market_fill",
            position_value_after=position_value_after,
        )
    elif source == "limit_chase":
        near_birth = limit_chase_replacement_order_from_market(
            row,
            ctx["coin"],
            ctx["asset"],
            fill_price,
            market_is_buy,
            fill_size,
            "market_fill",
        )
    else:
        near_birth = None
    if near_birth is None:
        intent["status"] = "filled_waiting_for_birth"
        intent["last_error"] = "filled market action could not build its leg-1 birth order"
        persist_lifecycle_intent(cache)
        return False

    births = lifecycle_birth_twin_orders(
        row,
        ctx["asset"],
        near_birth,
        fill_price,
        fill_size,
        near_gap_multiple=Decimal("1") if source == "panic" else Decimal("2"),
    )
    if not births:
        intent["status"] = "filled_waiting_for_birth"
        intent["last_error"] = "filled market action could not split its birth order"
        persist_lifecycle_intent(cache)
        return False

    branch_chain_ids = lifecycle_birth_branch_chain_ids(
        intent,
        len(births),
        force_child_branch=source == "panic",
    )
    branch_by_slot = {
        str(birth.get("birth_slot") or "single"): (index, branch_chain_ids[index - 1])
        for index, birth in enumerate(births, start=1)
    }
    branching_enabled = (
        (len(births) > 1 or source == "panic")
        and int(intent.get("economic_chain_branch_version") or 0) >= 1
    )
    for entry in existing_entries:
        slot = str(entry.get("birth_slot") or "single")
        branch = branch_by_slot.get(slot)
        if branch is None:
            continue
        branch_index, branch_chain_id = branch
        if branching_enabled or not str(entry.get("economic_chain_id") or "").strip():
            entry["economic_chain_id"] = branch_chain_id
        if branching_enabled:
            entry["economic_chain_root_id"] = chain_id
            entry["economic_chain_branch"] = branch_index

    existing = {
        str(entry.get("birth_slot") or "single"): entry
        for entry in existing_entries
    }
    appended: list[dict[str, Any]] = []
    for branch_index, birth in enumerate(births, start=1):
        slot = str(birth.get("birth_slot") or "single")
        if slot in existing:
            continue
        birth.pop("replace_never_cancel", None)
        birth["grid_leg"] = 1
        birth["iteration"] = 0
        birth["birth_source"] = source
        birth["birth_intent_cloid"] = cloid_text
        birth["economic_chain_id"] = branch_chain_ids[branch_index - 1]
        if branching_enabled:
            birth["economic_chain_root_id"] = chain_id
            birth["economic_chain_branch"] = branch_index
        birth["grid_id"] = row.get("id")
        birth["preserve_fill_size"] = True
        birth["status"] = GRID_CHAIN_DEBT_STATUS
        lifecycle_assign_p3_queue_seq(
            birth, cache,
            reason=("P0 市价减仓后建立反向单" if source == "panic" else "P4 市价操作后建立 replacement 单"),
        )
        levels.append(birth)
        appended.append(birth)
    intent["status"] = "materializing_branches"
    persist_lifecycle_intent(cache)
    results: dict[str, str] = {}
    for birth in appended:
        result = lifecycle_submit_order(
            ctx["exchange"],
            ctx["coin"],
            birth,
            ctx["now"],
            row,
            ctx["asset"],
            ctx["position_size"],
            ctx["current_mid"],
            ctx["best_bid"],
            ctx["best_ask"],
            cache.setdefault("lifecycle_isolated_ready", set()),
            ctx["open_orders"],
            cache,
            search_outward=False,
            force_gtc=source != "panic",
        )
        results[str(birth.get("birth_slot") or "single")] = result
        if result == GRID_P8_REACCUMULATE_STATUS and lifecycle_accumulate_p8_partial_debt(
            row,
            birth,
            decimal_or_none(birth.get("size")) or Decimal("0"),
            decimal_or_none(birth.get("price", birth.get("limit_px"))) or Decimal("0"),
            ctx["now"],
        ):
            if birth in levels:
                levels.remove(birth)
    row[f"{source}_fill_price"] = decimal_to_plain(fill_price)
    row[f"{source}_birth_status"] = results or "already_materialized"
    audit_grid_action(
        "grid_birth_materialized",
        coin=ctx["coin"],
        grid_id=row.get("id"),
        economic_chain_id=chain_id,
        economic_chain_branch_version=(1 if branching_enabled else 0),
        birth_source=source,
        market_oid=intent.get("market_oid"),
        market_side="buy" if market_is_buy else "sell",
        market_fill_price=decimal_to_plain(fill_price),
        market_fill_size=decimal_to_plain(fill_size),
        children=[
            {
                "side": birth.get("side"),
                "price": birth.get("price", birth.get("limit_px")),
                "size": birth.get("size"),
                "birth_slot": birth.get("birth_slot"),
                "status": birth.get("status"),
                "oid": birth.get("oid"),
                "p3_queue_seq": birth.get("p3_queue_seq"),
                "economic_chain_id": birth.get("economic_chain_id"),
                "economic_chain_root_id": birth.get("economic_chain_root_id"),
                "economic_chain_branch": birth.get("economic_chain_branch"),
            }
            for birth in births
        ],
        submit_results=results or "already_materialized",
        root_debt_inheritance=(
            "by_child_size_weight" if source == "panic" else None
        ),
    )
    lifecycle_remove_birth_intent(row, intent, cache)
    return True


def lifecycle_reconcile_birth_intents(
    row: dict[str, Any],
    ctx: dict[str, Any],
    cache: dict[str, Any],
) -> bool:
    changed = False
    for intent in list(row.get("birth_market_intents") or []):
        if not isinstance(intent, dict) or not intent.get("cloid"):
            continue
        try:
            order_status = ctx["info"].query_order_by_cloid(
                ctx["account"], Cloid.from_str(str(intent["cloid"]))
            )
        except Exception as exc:
            intent["last_error"] = str(exc)
            intent["last_checked_at"] = ctx["now"]
            changed = True
            continue
        status_name = grid_order_status_name(order_status).strip()
        intent["exchange_status"] = status_name
        intent["last_checked_at"] = ctx["now"]
        order_wrapper = order_status.get("order") if isinstance(order_status, dict) else None
        order_data = order_wrapper.get("order") if isinstance(order_wrapper, dict) else None
        oid = None
        if isinstance(order_data, dict) and order_data.get("oid") is not None:
            oid = int(order_data["oid"])
            intent["market_oid"] = oid
        if status_name == "filled" and oid is not None:
            fill = ctx["fills_by_oid"].get(oid)
            if fill is None and cache.get("p2_durable_submissions"):
                fill = lifecycle_targeted_fill(ctx, oid, order_status, cache)
            fill_price = decimal_or_none(fill.get("px")) if isinstance(fill, dict) else None
            fill_size = decimal_or_none(fill.get("sz")) if isinstance(fill, dict) else None
            if fill_price is not None and fill_size is not None:
                lifecycle_materialize_birth_intent(row, ctx, cache, intent, fill_price, fill_size)
            else:
                intent["status"] = "filled_waiting_for_fill_details"
                persist_lifecycle_intent(cache)
            changed = True
            continue
        lowered = status_name.lower()
        if grid_order_status_is_cancelled(order_status) or lowered in {"rejected", "margincanceled"}:
            # An IOC may be canceled after a partial fill. Do not discard the
            # intent until its executed quantity is accounted for.
            if oid is not None and cache.get("p2_durable_submissions"):
                from p2_stream_worker import expected_fill_size
                expected = expected_fill_size(sys.modules[__name__], order_status)
                if expected is not None and expected > 0:
                    fill = lifecycle_targeted_fill(ctx, oid, order_status, cache)
                    if fill is None:
                        intent["status"] = "filled_waiting_for_fill_details"
                        changed = True
                        continue
                    price = decimal_or_none(fill.get("px"))
                    size = decimal_or_none(fill.get("sz"))
                    if price is not None and size is not None:
                        lifecycle_materialize_birth_intent(row, ctx, cache, intent, price, size)
                        changed = True
                        continue
            lifecycle_remove_birth_intent(row, intent, cache)
            changed = True
            continue
        if lowered == "unknownoid" and ctx["now"] - int(intent.get("created_at") or 0) >= GRID_BIRTH_INTENT_UNKNOWN_GRACE_SECONDS:
            lifecycle_remove_birth_intent(row, intent, cache)
            changed = True
            continue
        intent["status"] = "awaiting_reconcile"
        changed = True
    return changed


def lifecycle_submit_limit_chase(row: dict[str, Any], ctx: dict[str, Any], cache: dict[str, Any]) -> bool:
    if lifecycle_has_birth_intent(row, "limit_chase"):
        return True
    is_buy = grid_limit_chase_direction(row, ctx["position_size"], ctx["position_value"])
    if is_buy is None:
        return False
    reduction_mode = (
        (is_buy and ctx["position_size"] < 0)
        or (not is_buy and ctx["position_size"] > 0)
    )
    if not reduction_mode:
        return False
    sz_decimals = int(row.get("sz_decimals") or ctx["asset"]["szDecimals"])
    reduction_target = (
        grid_limit_chase_reduction_target_size(
            row,
            ctx["position_size"],
            ctx["position_value"],
            ctx["current_mid"],
            is_buy,
            sz_decimals,
        )
    )
    market = build_grid_limit_chase_market_order(
        ctx["exchange"],
        row,
        ctx["coin"],
        ctx["asset"],
        ctx["current_mid"],
        is_buy,
        max_size=abs(ctx["position_size"]),
        target_size=reduction_target,
        allow_dust_position_flip=(
            ctx["position_value"] > 0
            and ctx["position_value"]
            < max(
                MIN_NOTIONAL,
                decimal_or_none(row.get("min_order_value")) or MIN_NOTIONAL,
            )
        ),
    )
    if market is None:
        return False
    plan = market.get("plan")
    if not isinstance(plan, dict):
        return False
    intent = lifecycle_create_birth_intent(row, market, "limit_chase", ctx["now"], cache)
    try:
        reserve_grid_exchange_actions(cache)
        result = ctx["exchange"].order(
            ctx["coin"], bool(plan["is_buy"]), float(plan["size"]), float(plan["limit_px"]),
            plan["order_type"], reduce_only=bool(plan.get("reduce_only")),
            cloid=Cloid.from_str(str(intent["cloid"])),
        )
    except Exception as exc:
        intent["status"] = "awaiting_reconcile"
        intent["last_error"] = str(exc)
        intent["last_checked_at"] = ctx["now"]
        row["limit_chase_error"] = str(exc)
        persist_lifecycle_intent(cache)
        return True
    audit_grid_action(
        "limit_chase_market_submit",
        coin=ctx["coin"],
        side=market.get("side"),
        price=market.get("price"),
        size=market.get("size"),
        reduce_only=bool(plan.get("reduce_only")),
        cross_zero=bool(market.get("limit_chase_cross_zero")),
        economic_chain_id=lifecycle_birth_intent_economic_chain_id(intent),
        birth_source="limit_chase",
        grid_id=row.get("id"),
        result=result,
    )
    if not isinstance(result, dict) or result.get("status") != "ok":
        row["limit_chase_error"] = str(result)
        lifecycle_remove_birth_intent(row, intent, cache)
        return False
    filled: dict[str, Any] | None = None
    for status in result.get("response", {}).get("data", {}).get("statuses", []):
        if isinstance(status, dict) and isinstance(status.get("filled"), dict):
            filled = status["filled"]
            break
        if isinstance(status, dict) and status.get("error"):
            row["limit_chase_error"] = str(status["error"])
            lifecycle_remove_birth_intent(row, intent, cache)
            return False
    if filled is None:
        row["limit_chase_error"] = str(result)
        intent["status"] = "awaiting_reconcile"
        intent["last_error"] = str(result)
        persist_lifecycle_intent(cache)
        return True
    fill_price = decimal_or_none(filled.get("avgPx")) or ctx["current_mid"]
    fill_size = decimal_or_none(filled.get("totalSz", filled.get("sz"))) or decimal_or_none(market.get("size"))
    intent["market_oid"] = filled.get("oid")
    lifecycle_materialize_birth_intent(
        row, ctx, cache, intent, fill_price, fill_size or Decimal("0")
    )
    row["limit_chase_status"] = str(row.get("limit_chase_birth_status") or "chain_debt")
    row["limit_chase_fill_price"] = decimal_to_plain(fill_price)
    row["limit_chase_at"] = ctx["now"]
    return True


def lifecycle_p0_reduce_candidate(
    row: dict[str, Any],
    position_size: Decimal,
    current_mid: Decimal,
    open_oids: set[int],
    market_limit_px: Decimal,
) -> tuple[dict[str, Any] | None, str | None]:
    """Choose the oldest queued reduction above exchange minimum, then farthest live one."""
    reduce_side = reduce_side_for_position(position_size)
    if reduce_side is None:
        return None, None
    levels = row.get("levels") or []
    queued = []
    for entry in levels:
        if (
            not isinstance(entry, dict)
            or isinstance(entry.get("p0_market_intent"), dict)
            or str(entry.get("status") or "") not in {GRID_MARGIN_STATUS, GRID_CHAIN_DEBT_STATUS}
            or str(entry.get("side") or "") != reduce_side
            or not grid_order_reduces_position(entry, position_size)
        ):
            continue
        size = decimal_or_none(entry.get("size"))
        if size is None or size <= 0 or size * market_limit_px <= MIN_NOTIONAL:
            continue
        try:
            seq = int(entry.get("p3_queue_seq"))
        except (TypeError, ValueError):
            continue
        queued.append((seq, entry))
    if queued:
        return min(queued, key=lambda item: item[0])[1], "p3"

    active = []
    for entry in levels:
        if (
            not isinstance(entry, dict)
            or isinstance(entry.get("p0_market_intent"), dict)
            or str(entry.get("status") or "") != "active"
            or str(entry.get("side") or "") != reduce_side
            or not grid_order_reduces_position(entry, position_size)
        ):
            continue
        try:
            oid = int(entry.get("oid"))
        except (TypeError, ValueError):
            continue
        if oid not in open_oids:
            continue
        size = decimal_or_none(entry.get("size"))
        if size is None or size <= 0 or size * market_limit_px <= MIN_NOTIONAL:
            continue
        price = decimal_or_none(entry.get("price", entry.get("limit_px")))
        if price is None or price <= 0:
            continue
        active.append((abs(price - current_mid), entry))
    if active:
        return max(active, key=lambda item: item[0])[1], "active"
    return None, None


def lifecycle_build_p0_market_order(
    ctx: dict[str, Any], entry: dict[str, Any], intent: dict[str, Any]
) -> dict[str, Any] | None:
    """Build an IOC reduction using exactly the selected economic order's size."""
    side = str(intent.get("side") or "")
    is_buy = side == "buy"
    size = decimal_or_none(intent.get("size"))
    limit_px = decimal_or_none(intent.get("limit_px"))
    if side not in {"buy", "sell"} or size is None or size <= 0 or limit_px is None or limit_px <= 0:
        return None
    notional = size * limit_px
    return {
        "side": side,
        "is_buy": is_buy,
        "size": decimal_to_plain(size),
        "price": decimal_to_plain(limit_px),
        "limit_px": decimal_to_plain(limit_px),
        "reduce_only": True,
        "economic_chain_id": economic_chain_id(ctx.get("row") or {}, entry),
        "plan": {
            "label": "grid-p0-existing-chain-reduce",
            "coin": ctx["coin"],
            "is_buy": is_buy,
            "size": size,
            "limit_px": limit_px,
            "order_type": {"limit": {"tif": "Ioc"}},
            "reduce_only": True,
            "mode": "market",
            "notional": notional,
            "target_notional": notional,
            "worst_notional": notional,
            "reference_price": ctx["current_mid"],
            "price_source": "mid with P0 slippage protection",
        },
    }


def lifecycle_p0_fill_for_oid(ctx: dict[str, Any], oid: int) -> dict[str, Any] | None:
    """Aggregate this run's fills for an OID into the price and size P2 needs."""
    matches = []
    cache = ctx.get("cache")
    if isinstance(cache, dict):
        for fills in (cache.get("fills") or {}).values():
            if not isinstance(fills, list):
                continue
            matches.extend(
                fill for fill in fills
                if isinstance(fill, dict) and str(fill.get("oid") or "") == str(oid)
            )
    if not matches:
        fill = (ctx.get("fills_by_oid") or {}).get(oid)
        if isinstance(fill, dict):
            matches = [fill]
    if not matches and isinstance(cache, dict) and cache.get("p2_durable_submissions"):
        try:
            status = lifecycle_order_status_by_oid(ctx, oid)
            return lifecycle_targeted_fill(ctx, oid, status, cache)
        except Exception as exc:
            print(f"trail_worker: p0 fill lookup oid={oid} retry={type(exc).__name__}")
            return None
    if not matches:
        return None
    total_size = Decimal("0")
    total_value = Decimal("0")
    total_fee = Decimal("0")
    fee_known = True
    latest = max(matches, key=lambda item: int(item.get("time") or 0))
    for fill in matches:
        size = decimal_or_none(fill.get("sz"))
        price = decimal_or_none(fill.get("px"))
        if size is None or price is None or size <= 0 or price <= 0:
            continue
        total_size += size
        total_value += size * price
        fee = decimal_or_none(fill.get("fee"))
        if fee is None:
            fee_known = False
        else:
            total_fee += fee
    if total_size <= 0 or total_value <= 0:
        return None
    result = {
        "oid": oid,
        "coin": latest.get("coin"),
        "px": decimal_to_plain(total_value / total_size),
        "sz": decimal_to_plain(total_size),
        "time": latest.get("time"),
        "dir": latest.get("dir"),
    }
    if fee_known:
        result["fee"] = decimal_to_plain(total_fee)
    return result


def lifecycle_p0_mark_market_fill(
    entry: dict[str, Any],
    intent: dict[str, Any],
    ctx: dict[str, Any],
    oid: int,
    *,
    filled_status: dict[str, Any] | None = None,
) -> bool:
    status_has_execution = bool(
        filled_status
        and (decimal_or_none(filled_status.get("avgPx")) or Decimal("0")) > 0
        and (decimal_or_none(filled_status.get("totalSz", filled_status.get("sz"))) or Decimal("0")) > 0
    )
    fill = None if status_has_execution else lifecycle_p0_fill_for_oid(ctx, oid)
    price = decimal_or_none(fill.get("px")) if fill else None
    size = decimal_or_none(fill.get("sz")) if fill else None
    if filled_status:
        price = decimal_or_none(filled_status.get("avgPx")) or price
        size = decimal_or_none(filled_status.get("totalSz", filled_status.get("sz"))) or size
    if price is None or size is None or price <= 0 or size <= 0:
        intent["stage"] = "filled_waiting_for_fill_details"
        intent["oid"] = oid
        intent["last_checked_at"] = ctx["now"]
        persist_lifecycle_intent(ctx.get("cache") or {})
        return False
    entry["oid"] = oid
    entry["filled_avg_px"] = decimal_to_plain(price)
    entry["filled_size"] = decimal_to_plain(size)
    entry["filled_at"] = ctx["now"]
    entry["confirmed_filled_oid"] = oid
    # The exchange's immediate filled response is aggregate execution data;
    # prefer it over the last individual fill returned by user_fills_by_time.
    entry["fill"] = {
        "oid": oid,
        "coin": ctx["coin"],
        "px": decimal_to_plain(price),
        "sz": decimal_to_plain(size),
        "time": fill.get("time") if fill else ctx["now_ms"],
        "dir": "Close Short" if str(entry.get("side")) == "buy" else "Close Long",
        **({"fee": fill["fee"]} if fill and fill.get("fee") is not None and not filled_status else {}),
    }
    requested_size = decimal_or_none(intent.get("size")) or decimal_or_none(entry.get("size"))
    remaining_size = requested_size - size if requested_size is not None else Decimal("0")
    if remaining_size > Decimal("0.000000000001"):
        remainder = deepcopy(entry)
        remainder["oid"] = None
        remainder["size"] = decimal_to_plain(remaining_size)
        remainder["status"] = (
            str(intent.get("original_status") or GRID_CHAIN_DEBT_STATUS)
            if intent.get("source") == "p3"
            else GRID_CHAIN_DEBT_STATUS
        )
        for key in (
            "p0_market_intent", "p0_source_status", "p0_source_seq", "p0_source_oid",
            "p0_cancelled_source_oid", "fill", "filled_avg_px", "filled_size",
            "filled_at", "confirmed_filled_oid", "replacement_pending",
            "economic_fill_audited_at", "p3_queue_reason",
        ):
            remainder.pop(key, None)
        remainder.pop("p3_queue_seq", None)
        set_grid_order_size_exact(remainder, remaining_size)
        remainder["chain_debt_at"] = ctx["now"]
        if intent.get("source") == "p3" and intent.get("original_seq") is not None:
            remainder["p3_queue_seq"] = int(intent["original_seq"])
            lifecycle_record_p3_queue_reason(remainder, "P0 市价部分成交，余量保留原经济链排队")
        else:
            lifecycle_assign_p3_queue_seq_by_position(
                remainder, ctx.get("cache") or {}, ctx["position_size"],
                ctx.get("row"), reason="P0 市价部分成交，余量保留原经济链排队",
            )
        (ctx.get("row") or {}).setdefault("levels", []).append(remainder)
        audit_grid_action(
            "grid_p0_chain_reduce_partial_remainder",
            coin=ctx["coin"],
            grid_id=(ctx.get("row") or {}).get("id"),
            economic_chain_id=economic_chain_id(ctx.get("row") or {}, remainder),
            source=intent.get("source"),
            oid=oid,
            requested_size=decimal_to_plain(requested_size),
            filled_size=decimal_to_plain(size),
            remaining_size=decimal_to_plain(remaining_size),
            p3_queue_seq=remainder.get("p3_queue_seq"),
        )
    entry["status"] = "filled"
    entry["replacement_pending"] = True
    entry.pop("p3_queue_seq", None)
    intent["stage"] = "filled"
    intent["oid"] = oid
    intent["filled_at"] = ctx["now"]
    persist_lifecycle_intent(ctx.get("cache") or {})
    audit_grid_action(
        "grid_p0_chain_reduce_filled",
        coin=ctx["coin"],
        grid_id=entry.get("grid_id"),
        economic_chain_id=economic_chain_id(ctx.get("row") or {}, entry),
        oid=oid,
        source=intent.get("source"),
        p3_queue_seq=intent.get("p3_queue_seq"),
        side=entry.get("side"),
        price=decimal_to_plain(price),
        size=decimal_to_plain(size),
    )
    return True


def lifecycle_p0_restore_unfilled_entry(
    row: dict[str, Any], entry: dict[str, Any], intent: dict[str, Any], cache: dict[str, Any], ctx: dict[str, Any]
) -> None:
    entry.pop("p0_market_intent", None)
    entry.pop("p0_source_status", None)
    entry.pop("p0_source_seq", None)
    entry.pop("p0_source_oid", None)
    entry.pop("oid", None)
    if intent.get("source") == "p3":
        entry["status"] = str(intent.get("original_status") or GRID_CHAIN_DEBT_STATUS)
        seq = intent.get("original_seq")
        if seq is not None:
            entry["p3_queue_seq"] = int(seq)
    else:
        entry["status"] = GRID_CHAIN_DEBT_STATUS
        entry["chain_debt_at"] = ctx["now"]
        entry.pop("p3_queue_seq", None)
        lifecycle_assign_p3_queue_seq_by_position(
            entry, cache, ctx["position_size"], row,
            reason="P0 市价减仓未成交，原经济链排队恢复",
        )
    audit_grid_action(
        "grid_p0_chain_reduce_restored",
        coin=ctx["coin"],
        grid_id=row.get("id"),
        economic_chain_id=economic_chain_id(row, entry),
        source=intent.get("source"),
        reason=intent.get("exchange_status") or intent.get("last_error"),
        p3_queue_seq=entry.get("p3_queue_seq"),
    )


def lifecycle_p0_cancel_source(entry: dict[str, Any], intent: dict[str, Any], ctx: dict[str, Any], cache: dict[str, Any]) -> bool:
    oid = int(intent.get("origin_oid") or 0)
    if oid <= 0:
        return False
    if oid not in ctx["open_oids"]:
        fill = lifecycle_p0_fill_for_oid(ctx, oid)
        if fill is not None:
            intent["exchange_status"] = "filled_before_cancel"
            if not lifecycle_p0_mark_market_fill(entry, intent, ctx, oid):
                intent["stage"] = "source_filled_waiting_for_fill_details"
            return False
        try:
            status = lifecycle_order_status_by_oid(ctx, oid)
        except Exception as exc:
            intent["last_error"] = str(exc)
            intent["last_checked_at"] = ctx["now"]
            return False
        status_name = grid_order_status_name(status).strip().lower()
        intent["exchange_status"] = status_name
        if status_name == "filled":
            intent["stage"] = "source_filled_waiting_for_fill_details"
            intent["oid"] = oid
            intent["last_checked_at"] = ctx["now"]
            persist_lifecycle_intent(cache)
            return False
        if grid_order_status_is_cancelled(status) or status_name in {"rejected", "margincanceled"}:
            if cache.get("p2_durable_submissions"):
                from p2_stream_worker import expected_fill_size
                expected = expected_fill_size(sys.modules[__name__], status)
                if expected is not None and expected > 0:
                    fill = lifecycle_targeted_fill(ctx, oid, status, cache)
                    if fill is not None:
                        lifecycle_p0_mark_market_fill(entry, intent, ctx, oid)
                    else:
                        intent["stage"] = "source_filled_waiting_for_fill_details"
                    persist_lifecycle_intent(cache)
                    return False
            intent["stage"] = "market_ready"
            entry["oid"] = None
            persist_lifecycle_intent(cache)
            return True
        return False

    request = {"coin": ctx["coin"], "oid": oid}
    try:
        reserve_grid_exchange_actions(cache)
        result = ctx["exchange"].bulk_cancel([request])
    except Exception as exc:
        intent["last_error"] = str(exc)
        intent["last_checked_at"] = ctx["now"]
        persist_lifecycle_intent(cache)
        return False
    audit_grid_action(
        "grid_p0_chain_source_cancel",
        coin=ctx["coin"],
        grid_id=ctx.get("row", {}).get("id"),
        economic_chain_id=economic_chain_id(ctx.get("row") or {}, entry),
        oid=oid,
        result=result,
    )
    if result.get("status") != "ok":
        intent["last_error"] = str(result)
        intent["last_checked_at"] = ctx["now"]
        persist_lifecycle_intent(cache)
        return False
    cancelled, errors = successful_cancel_oids(result, [request])
    if oid not in cancelled:
        intent["last_error"] = "; ".join(errors) if errors else "source cancel not confirmed"
        intent["last_checked_at"] = ctx["now"]
        persist_lifecycle_intent(cache)
        return False
    intent["stage"] = "market_ready"
    intent["source_cancelled_at"] = ctx["now"]
    entry["p0_cancelled_source_oid"] = oid
    entry["oid"] = None
    persist_lifecycle_intent(cache)
    return True


def lifecycle_p0_submit_existing_chain_reduce(
    row: dict[str, Any], entry: dict[str, Any], intent: dict[str, Any], ctx: dict[str, Any], cache: dict[str, Any]
) -> bool:
    market = lifecycle_build_p0_market_order({**ctx, "row": row, "cache": cache}, entry, intent)
    if market is None:
        intent["last_error"] = "invalid P0 market conversion payload"
        lifecycle_p0_restore_unfilled_entry(row, entry, intent, cache, ctx)
        return True
    market["panic_ratio"] = intent.get("panic_ratio")
    market["panic_ratio_threshold"] = intent.get("panic_ratio_threshold")
    # Persist before sending. If the worker exits after exchange acceptance but
    # before receiving the response, the next run queries this CLOID instead
    # of blindly submitting a second market order.
    intent["stage"] = "market_submitting"
    intent["submit_started_at"] = ctx["now"]
    persist_lifecycle_intent(cache)
    try:
        submitted = submit_grid_panic_reduce(
            ctx["exchange"],
            ctx["coin"],
            market,
            ctx["now"],
            row,
            cache,
            cloid=Cloid.from_str(str(intent["cloid"])),
            audit_source="existing_chain",
        )
    except Exception as exc:
        intent["stage"] = "awaiting_reconcile"
        intent["last_error"] = str(exc)
        intent["last_checked_at"] = ctx["now"]
        persist_lifecycle_intent(cache)
        return True
    if submitted:
        filled = market.get("last_submit_status", {}).get("filled") if isinstance(market.get("last_submit_status"), dict) else None
        oid = int(market.get("oid") or 0)
        if oid > 0:
            lifecycle_p0_mark_market_fill(entry, intent, ctx, oid, filled_status=filled)
        else:
            intent["stage"] = "awaiting_reconcile"
            intent["last_error"] = "filled IOC response did not include an OID"
            intent["last_checked_at"] = ctx["now"]
            persist_lifecycle_intent(cache)
        return True
    intent["stage"] = "awaiting_reconcile"
    intent["last_error"] = str(row.get("panic_reduce_error") or "market response requires reconciliation")
    intent["last_checked_at"] = ctx["now"]
    persist_lifecycle_intent(cache)
    return True


def lifecycle_p0_cancel_unexpected_market_order(
    row: dict[str, Any], entry: dict[str, Any], intent: dict[str, Any], ctx: dict[str, Any], cache: dict[str, Any], oid: int
) -> bool:
    request = {"coin": ctx["coin"], "oid": oid}
    try:
        reserve_grid_exchange_actions(cache)
        result = ctx["exchange"].bulk_cancel([request])
    except Exception as exc:
        intent["last_error"] = str(exc)
        intent["last_checked_at"] = ctx["now"]
        return False
    audit_grid_action(
        "grid_p0_unexpected_ioc_cancel",
        coin=ctx["coin"],
        grid_id=row.get("id"),
        economic_chain_id=economic_chain_id(row, entry),
        oid=oid,
        result=result,
    )
    if result.get("status") != "ok":
        intent["last_error"] = str(result)
        intent["last_checked_at"] = ctx["now"]
        return False
    cancelled, errors = successful_cancel_oids(result, [request])
    if oid not in cancelled:
        intent["last_error"] = "; ".join(errors) if errors else "unexpected IOC cancel not confirmed"
        intent["last_checked_at"] = ctx["now"]
        return False
    fill = lifecycle_p0_fill_for_oid(ctx, oid)
    if fill is not None:
        lifecycle_p0_mark_market_fill(entry, intent, ctx, oid)
    else:
        lifecycle_p0_restore_unfilled_entry(row, entry, intent, cache, ctx)
    return True


def lifecycle_p0_reconcile_existing_chain_reductions(
    row: dict[str, Any], ctx: dict[str, Any], cache: dict[str, Any]
) -> bool:
    """Reconcile each existing P0 intent without blocking other eligible chains."""
    changed = False
    ctx["row"] = row
    ctx["cache"] = cache
    for entry in list(row.get("levels") or []):
        if not isinstance(entry, dict):
            continue
        intent = entry.get("p0_market_intent")
        if not isinstance(intent, dict):
            continue
        # P2 owns the confirmed fill. Keep its state and audit intact; it must
        # not prevent P0 from selecting another available reduction.
        if str(intent.get("stage") or "") == "filled":
            continue
        changed = True
        stage = str(intent.get("stage") or "")
        if stage == "cancel_pending":
            if lifecycle_p0_cancel_source(entry, intent, ctx, cache):
                lifecycle_p0_submit_existing_chain_reduce(row, entry, intent, ctx, cache)
            continue
        if stage == "source_filled_waiting_for_fill_details":
            origin_oid = int(intent.get("origin_oid") or 0)
            fill = lifecycle_p0_fill_for_oid(ctx, origin_oid) if origin_oid > 0 else None
            if fill is not None:
                lifecycle_p0_mark_market_fill(entry, intent, ctx, origin_oid)
            continue
        if stage == "market_ready":
            lifecycle_p0_submit_existing_chain_reduce(row, entry, intent, ctx, cache)
            continue
        if stage in {"awaiting_reconcile", "filled_waiting_for_fill_details", "market_submitting"}:
            try:
                status = ctx["info"].query_order_by_cloid(
                    ctx["account"], Cloid.from_str(str(intent["cloid"]))
                )
            except Exception as exc:
                intent["last_error"] = str(exc)
                intent["last_checked_at"] = ctx["now"]
                continue
            status_name = grid_order_status_name(status).strip()
            intent["exchange_status"] = status_name
            intent["last_checked_at"] = ctx["now"]
            wrapper = status.get("order") if isinstance(status, dict) else None
            order_data = wrapper.get("order") if isinstance(wrapper, dict) else None
            oid = int(order_data["oid"]) if isinstance(order_data, dict) and order_data.get("oid") is not None else int(intent.get("oid") or 0)
            if status_name.lower() == "filled" and oid > 0:
                if lifecycle_p0_mark_market_fill(entry, intent, ctx, oid):
                    continue
                intent["stage"] = "filled_waiting_for_fill_details"
                continue
            if grid_order_status_is_cancelled(status) or status_name.lower() in {
                "rejected",
                "margincanceled",
                "mintradentlrejected",
            }:
                # IOC orders may end canceled after a partial execution. Keep
                # the confirmed fill in P2 before restoring any remainder.
                if oid > 0 and lifecycle_p0_fill_for_oid(ctx, oid) is not None:
                    if lifecycle_p0_mark_market_fill(entry, intent, ctx, oid):
                        continue
                    intent["stage"] = "filled_waiting_for_fill_details"
                    continue
                if oid > 0 and cache.get("p2_durable_submissions"):
                    from p2_stream_worker import expected_fill_size
                    expected = expected_fill_size(sys.modules[__name__], status)
                    if expected is not None and expected > 0:
                        intent["stage"] = "filled_waiting_for_fill_details"
                        intent["oid"] = oid
                        continue
                lifecycle_p0_restore_unfilled_entry(row, entry, intent, cache, ctx)
                continue
            if status_name.lower() in {"open", "resting"} and oid > 0:
                lifecycle_p0_cancel_unexpected_market_order(
                    row, entry, intent, ctx, cache, oid
                )
                continue
            if (
                status_name.lower() == "unknownoid"
                and ctx["now"] - int(intent.get("created_at") or 0) >= GRID_UNKNOWN_OID_RECOVERY_MAX_AGE_SECONDS
            ):
                lifecycle_p0_restore_unfilled_entry(row, entry, intent, cache, ctx)
                continue
            intent["stage"] = "awaiting_reconcile"
            continue
        lifecycle_p0_restore_unfilled_entry(row, entry, intent, cache, ctx)
    if changed:
        persist_lifecycle_intent(cache)
    return changed


def lifecycle_p0_trigger_existing_chain_reduce(
    row: dict[str, Any], ctx: dict[str, Any], cache: dict[str, Any], ratio: Decimal, threshold: Decimal
) -> bool:
    ctx["row"] = row
    ctx["cache"] = cache
    reduce_side = reduce_side_for_position(ctx["position_size"])
    if reduce_side is None:
        return False
    is_buy = reduce_side == "buy"
    sz_decimals = int(row.get("sz_decimals") or ctx["asset"]["szDecimals"])
    slippage = Decimal(str(row.get("slippage") or DEFAULT_SLIPPAGE))
    limit_px = rounded_perp_price(
        Decimal(str(ctx["exchange"]._slippage_price(
            ctx["coin"], is_buy, float(slippage), float(ctx["current_mid"])
        ))),
        sz_decimals,
    )
    if limit_px <= 0:
        return False
    entry, source = lifecycle_p0_reduce_candidate(
        row, ctx["position_size"], ctx["current_mid"], ctx["open_oids"], limit_px
    )
    if entry is None or source is None:
        audit_grid_action(
            "grid_p0_no_reduction_order",
            coin=ctx["coin"],
            grid_id=row.get("id"),
            panic_ratio=decimal_to_plain(ratio),
            panic_ratio_threshold=decimal_to_plain(threshold),
        )
        return False
    size = decimal_or_none(entry.get("size"))
    if size is None or size <= 0:
        audit_grid_action(
            "grid_p0_invalid_reduction_order",
            coin=ctx["coin"], grid_id=row.get("id"),
            economic_chain_id=economic_chain_id(row, entry),
            source=source,
            p3_queue_seq=entry.get("p3_queue_seq"),
            size=entry.get("size"),
        )
        return False
    side = str(entry.get("side") or "")
    chain_id = economic_chain_id(row, entry)
    intent = {
        "cloid": str(Cloid.from_int(uuid.uuid4().int)),
        "stage": "cancel_pending" if source == "active" else "market_ready",
        "source": source,
        "created_at": ctx["now"],
        "side": side,
        "size": decimal_to_plain(size),
        "limit_px": decimal_to_plain(limit_px),
        "slippage": decimal_to_plain(slippage),
        "economic_chain_id": chain_id,
        "original_status": str(entry.get("status") or GRID_CHAIN_DEBT_STATUS),
        "original_seq": entry.get("p3_queue_seq"),
        "p3_queue_seq": entry.get("p3_queue_seq"),
        "origin_oid": entry.get("oid") if source == "active" else None,
        "panic_ratio": decimal_to_plain(ratio),
        "panic_ratio_threshold": decimal_to_plain(threshold),
    }
    entry["p0_market_intent"] = intent
    entry["economic_chain_id"] = chain_id
    entry["p0_source_status"] = intent["original_status"]
    entry["p0_source_seq"] = intent["original_seq"]
    entry["p0_source_oid"] = intent["origin_oid"]
    entry["status"] = "p0_market_pending"
    entry.pop("p3_queue_seq", None)
    persist_lifecycle_intent(cache)
    if source == "active":
        if not lifecycle_p0_cancel_source(entry, intent, ctx, cache):
            return True
    lifecycle_p0_submit_existing_chain_reduce(row, entry, intent, ctx, cache)
    audit_grid_action(
        "grid_p0_existing_chain_selected",
        coin=ctx["coin"],
        grid_id=row.get("id"),
        economic_chain_id=chain_id,
        source=source,
        p3_queue_seq=intent.get("original_seq"),
        source_oid=intent.get("origin_oid"),
        side=side,
        size=decimal_to_plain(size),
        panic_ratio=decimal_to_plain(ratio),
        panic_ratio_threshold=decimal_to_plain(threshold),
    )
    return True


def lifecycle_p0_pool_reconcile(row, ctx, cache):
    """Resolve a durable IOC intent and ingest only identified exchange fills."""
    from simple_hyper.p0_pool import record_execution
    intent = row.get("p0_pool_intent")
    if not isinstance(intent, dict):
        return False
    oid = int(intent.get("oid") or 0)
    expected = decimal_or_none(intent.get("filled_size"))
    if not oid or expected is None:
        try:
            response = ctx["info"].query_order_by_cloid(ctx["account"], Cloid.from_str(intent["cloid"]))
            status = grid_order_status_name(response).lower()
            wrapper = response.get("order") or {}
            data = wrapper.get("order") or {}
            oid = int(data.get("oid") or 0)
            original = decimal_or_none(data.get("origSz"))
            remaining = decimal_or_none(data.get("sz"))
            if status == "filled" and original is not None:
                expected = original
            elif grid_order_status_is_cancelled(response) and original is not None and remaining is not None:
                expected = original - remaining
            elif status in {"rejected", "mintradentlrejected", "margincanceled"} and not oid:
                expected = Decimal("0")
            else:
                return False
            intent.update(oid=oid, filled_size=decimal_to_plain(expected))
            persist_lifecycle_intent(cache)
        except Exception as exc:
            intent["last_error"] = type(exc).__name__
            return False
    if expected == 0:
        row.pop("p0_pool_intent", None)
        persist_lifecycle_intent(cache)
        return True
    if expected < 0 or not oid:
        return False
    try:
        if cache.get("p2_durable_submissions"):
            from p2_stream_worker import targeted_order_fills
            # The IOC's executed size was already confirmed by the exchange.
            # Resolve only this OID's trade details and fees.
            status = {"order": {"status": "filled",
                                "statusTimestamp": int(intent["created_at"]) * 1000,
                                "order": {"origSz": decimal_to_plain(expected), "sz": "0"}}}
            raw = targeted_order_fills(sys.modules[__name__], ctx, oid, status, cache)
        else:
            raw = ctx["info"].user_fills_by_time(
                ctx["account"], max(0, int(intent["created_at"]) * 1000 - 60000),
                (int(intent["created_at"]) + 600) * 1000)
        fills = {str(f["tid"]): f for f in raw if isinstance(f, dict)
                 and str(f.get("oid")) == str(oid) and f.get("coin") == ctx["coin"]
                 and f.get("tid") is not None}
        if sum((decimal_or_none(f.get("sz")) or Decimal("0") for f in fills.values()), Decimal("0")) != expected:
            return False
        for tid, fill in fills.items():
            side = {"B": "buy", "A": "sell"}.get(str(fill.get("side")))
            if side != intent["side"] or fill.get("fee") is None:
                return False
        for tid, fill in fills.items():
            record_execution(ECONOMIC_LEDGER_DB_PATH.parent / "p0-pool.sqlite3",
                             f'{ctx["coin"]}:{oid}:{tid}', ctx["coin"], oid, intent["side"],
                             fill["time"], fill["sz"], fill["px"], fill["fee"])
    except Exception as exc:
        intent["last_error"] = type(exc).__name__
        return False
    audit_grid_action("grid_p0_pool_recorded", coin=ctx["coin"], oid=oid,
                      size=decimal_to_plain(expected))
    row.pop("p0_pool_intent", None)
    persist_lifecycle_intent(cache)
    return True


def lifecycle_p0_pool_reduce(row, ctx, cache, ratio, threshold):
    """Submit at most one position-sized IOC per round, with a durable CLOID."""
    if row.get("p0_pool_intent"):
        return False
    order = build_grid_panic_reduce_order(ctx["exchange"], row, ctx["coin"], ctx["asset"],
                                          ctx["current_mid"], ctx["position_size"])
    if order is None:
        return False
    cloid = str(Cloid.from_int(uuid.uuid4().int))
    intent = {"cloid": cloid, "created_at": ctx["now"], "side": order["side"],
              "size": order["size"], "stage": "submitting"}
    row["p0_pool_intent"] = intent
    persist_lifecycle_intent(cache)
    plan = order["plan"]
    try:
        reserve_grid_exchange_actions(cache)
        result = ctx["exchange"].order(ctx["coin"], plan["is_buy"], float(plan["size"]),
                                       float(plan["limit_px"]), plan["order_type"],
                                       reduce_only=True, cloid=Cloid.from_str(cloid))
        statuses = (result.get("response") or {}).get("data", {}).get("statuses", [])
        filled = next((s["filled"] for s in statuses if isinstance(s, dict)
                       and isinstance(s.get("filled"), dict)), None)
        if filled:
            intent.update(oid=int(filled["oid"]), filled_size=str(filled["totalSz"]), stage="filled")
        elif result.get("status") == "err" or any(
            isinstance(s, dict) and s.get("error") for s in statuses
        ):
            row.pop("p0_pool_intent", None)
        else:
            intent["stage"] = "awaiting_reconcile"
        audit_grid_action("grid_p0_pool_submit", coin=ctx["coin"], cloid=cloid,
                          size=order["size"], panic_ratio=decimal_to_plain(ratio),
                          panic_ratio_threshold=decimal_to_plain(threshold), result=result)
    except Exception as exc:
        intent.update(stage="awaiting_reconcile", last_error=type(exc).__name__)
    persist_lifecycle_intent(cache)
    return True


def lifecycle_p0_pool_claim(row, ctx, cache):
    """Allocate confirmed pool fills to reducing P3 chains and queue replacements."""
    import hashlib
    from simple_hyper.p0_pool import (
        acknowledge_claim, amount, available_executions, claim_execution, pending_claims,
    )
    path = ECONOMIC_LEDGER_DB_PATH.parent / "p0-pool.sqlite3"
    coin = ctx["coin"]
    applied = row.setdefault("p0_applied_claims", [])

    def apply_pending():
        groups = {}
        for claim in pending_claims(path):
            if claim["coin"] != coin or claim["source_seq"] is None:
                continue
            if claim["claim_id"] in applied:
                acknowledge_claim(path, claim["claim_id"], ctx["now"])
                continue
            groups.setdefault((claim["chain_id"], claim["source_seq"]), []).append(claim)
        for (chain, seq), claims in groups.items():
            source = next((e for e in row.get("levels", []) if isinstance(e, dict)
                           and e.get("economic_chain_id") == chain
                           and e.get("p3_queue_seq") == seq
                           and e.get("status") in {GRID_MARGIN_STATUS, GRID_CHAIN_DEBT_STATUS}), None)
            if source is None:
                continue
            qty = sum((amount(c["size"]) for c in claims), Decimal("0"))
            source_size = decimal_or_none(source.get("size")) or Decimal("0")
            if qty > source_size:
                continue
            price = sum((amount(c["size"]) * amount(c["price"]) for c in claims), Decimal("0")) / qty
            if qty * price < MIN_NOTIONAL:
                continue
            virtual = deepcopy(source)
            virtual.update(oid=int(claims[-1]["oid"]), size=decimal_to_plain(qty),
                           fill={"px": decimal_to_plain(price), "sz": decimal_to_plain(qty),
                                 "time": max(int(c["time_ms"]) for c in claims)})
            cache.pop("lifecycle_economic_chain_accounting", None)
            cache.pop("lifecycle_economic_chain_fill_oids", None)
            net_after = lifecycle_chain_net_size(virtual, cache)
            if net_after is None:
                continue
            child = lifecycle_replacement_from_fill(
                row, coin, ctx["asset"], virtual, ctx["position_size"],
                ctx["position_value"], net_after,
                decimal_or_none(ctx.get("unified_account_leverage")),
            )
            # Never expand a pool allocation into a larger economic obligation.
            if child is None or decimal_or_none(child.get("size")) != qty:
                continue
            child["status"] = GRID_CHAIN_DEBT_STATUS
            child["oid"] = None
            child["p0_claim_ids"] = [c["claim_id"] for c in claims]
            lifecycle_assign_p3_queue_seq_by_position(
                child, cache, ctx["position_size"], row, reason="P0 成交池认领后 replacement"
            )
            if qty == source_size:
                row["levels"].remove(source)
            else:
                set_grid_order_size_exact(source, source_size - qty)
            row["levels"].append(child)
            applied.extend(c["claim_id"] for c in claims)
            # The state marker and P3 entry are saved together before acknowledging.
            persist_lifecycle_intent(cache)
            for c in claims:
                acknowledge_claim(path, c["claim_id"], ctx["now"])

    apply_pending()
    executions_by_side = {
        side: available_executions(path, coin, side) for side in ("buy", "sell")
    }
    candidates = sorted(
        (e for e in row.get("levels", []) if isinstance(e, dict)
         and e.get("side") in executions_by_side
         and e.get("status") in {GRID_MARGIN_STATUS, GRID_CHAIN_DEBT_STATUS}
         and e.get("p3_queue_seq") is not None and not e.get("p0_market_intent")),
        key=lambda e: int(e["p3_queue_seq"]),
    )
    for source in candidates:
        side = source["side"]
        executions = executions_by_side[side]
        chain = str(source.get("economic_chain_id") or "")
        net = lifecycle_chain_net_size(source, cache)
        if not chain or net is None or (side == "buy" and net >= 0) or (side == "sell" and net <= 0):
            continue
        reserved = [c for c in pending_claims(path) if c["coin"] == coin
                    and c["chain_id"] == chain and c["source_seq"] == source["p3_queue_seq"]
                    and c["claim_id"] not in applied]
        reserved_size = sum((amount(c["size"]) for c in reserved), Decimal("0"))
        capacity = min(abs(net), (decimal_or_none(source.get("size")) or Decimal("0")) - reserved_size)
        if capacity <= 0:
            continue
        pieces = []
        value = sum((amount(c["size"]) * amount(c["price"]) for c in reserved), Decimal("0"))
        for execution in executions:
            available = amount(execution["remaining"])
            take = min(capacity, available)
            if take <= 0:
                continue
            pieces.append((execution, take))
            value += take * amount(execution["price"])
            capacity -= take
            if capacity <= 0:
                break
        if not pieces or value < MIN_NOTIONAL:
            continue
        for execution, take in pieces:
            offset = amount(execution["size"]) - amount(execution["remaining"])
            identity = f'{execution["execution_id"]}:{chain}:{source["p3_queue_seq"]}:{offset}'
            claim_id = hashlib.sha256(identity.encode()).hexdigest()
            claim_execution(path, claim_id, execution["execution_id"], chain, take,
                            source_seq=source["p3_queue_seq"])
            execution["remaining"] = str(amount(execution["remaining"]) - take)
        cache.pop("lifecycle_economic_chain_accounting", None)
        cache.pop("lifecycle_economic_chain_fill_oids", None)
    apply_pending()


def maintain_grid_p8(row: dict[str, Any], cache: dict[str, Any]) -> tuple[dict[str, Any], bool]:
    """Run the local-only P8 accumulator without refreshing exchange context."""
    now = int(cache.setdefault("now", int(time.time())))
    changed = migrate_grid_lifecycle(row, now)
    changed = initialize_lifecycle_iterations(row) or changed
    oversized_migrated = lifecycle_migrate_oversized_p8_debts(row, now, cache)
    changed = bool(oversized_migrated) or changed
    promoted, p8_changed = lifecycle_process_p8(row, now, cache)
    changed = changed or p8_changed
    counters = cache.setdefault("grid_lifecycle_counters", {}).setdefault(id(row), {})
    counters["p8_promoted"] = int(counters.get("p8_promoted") or 0) + promoted
    levels = row.setdefault("levels", [])
    row["open_oids"] = sorted(grid_batch_open_oids(row))
    if row.get("status") != "active" or "error" in row:
        changed = True
    row["status"] = "active"
    row.pop("error", None)
    row["updated_at"] = now
    row["note"] = (
        "grid lifecycle v2; phase=p6; "
        f"chain_debt={sum(1 for entry in levels if isinstance(entry, dict) and str(entry.get('status') or '') == GRID_CHAIN_DEBT_STATUS)}; "
        f"p8={row.get('p8_partial_debt_count', 0)}; "
        f"p8_value={row.get('p8_partial_debt_value', '0')}; "
        f"raw_deficit={raw_action_limit_deficit(cache)}"
    )
    return row, changed


def maintain_grid(row: dict[str, Any], cache: dict[str, Any] | None = None) -> tuple[dict[str, Any], bool]:
    cache = cache if cache is not None else {}
    phase = str(cache.get("grid_action_phase") or GRID_LIFECYCLE_PHASE_P0)
    if phase == GRID_LIFECYCLE_PHASE_P6:
        return maintain_grid_p8(row, cache)
    ctx = lifecycle_context(row, cache)
    # P6 compares legacy prices across markets, so every row needs the live
    # midpoint gathered for this worker run before the account-wide scan.
    if ctx["current_mid"] is not None:
        row["lifecycle_mid"] = decimal_to_plain(ctx["current_mid"])
    changed = migrate_grid_lifecycle(row, ctx["now"])
    changed = initialize_lifecycle_iterations(row) or changed
    oversized_migrated = lifecycle_migrate_oversized_p8_debts(row, ctx["now"], cache)
    changed = bool(oversized_migrated) or changed
    levels = row.setdefault("levels", [])
    counters = cache.setdefault("grid_lifecycle_counters", {}).setdefault(id(row), {})

    if phase == GRID_LIFECYCLE_PHASE_P0:
        if cache.get("apply_fixed_grid_gap"):
            changed = lifecycle_use_fixed_fee_gap(row, ctx) or changed
        changed = lifecycle_reconcile_birth_intents(row, ctx, cache) or changed
        p0_reconciled = lifecycle_p0_reconcile_existing_chain_reductions(
            row, ctx, cache
        )
        changed = changed or p0_reconciled
        changed = lifecycle_p0_pool_reconcile(row, ctx, cache) or changed
        ratio = grid_panic_ratio(row, ctx["position_size"], ctx["current_mid"], ctx["liquidation_px"])
        threshold = grid_panic_ratio_threshold(row)
        row["panic_ratio"] = decimal_to_plain(ratio) if ratio is not None else None
        row["panic_ratio_threshold"] = decimal_to_plain(threshold)
        legacy_submitted_this_round = any(
            isinstance(e, dict) and isinstance(e.get("p0_market_intent"), dict)
            and (e["p0_market_intent"].get("submit_started_at") == ctx["now"]
                 or e["p0_market_intent"].get("filled_at") == ctx["now"])
            for e in levels
        )
        if (
            ratio is not None
            and ratio <= threshold
            and not legacy_submitted_this_round
        ):
            if lifecycle_p0_pool_reduce(row, ctx, cache, ratio, threshold):
                account_key = lifecycle_row_account_key(row, ctx["network"], ctx["account"])
                p0_attempt_key = (*account_key, ctx["coin"])
                # A persisted same-chain P0 intent commits this worker round
                # even while source cancellation or market reconciliation is pending.
                cache.setdefault("lifecycle_p0_attempted_coins", set()).add(p0_attempt_key)
                counters["p0_attempted"] = int(counters.get("p0_attempted") or 0) + 1
                changed = True
        # Recover reservations before any later phase can promote their
        # source orders. P2 also retries this when its full scan runs.
        try:
            lifecycle_p0_pool_claim(row, ctx, cache)
        except Exception as exc:
            audit_grid_action("grid_p0_pool_claim_retry", coin=ctx["coin"], error=type(exc).__name__)

    elif phase == GRID_LIFECYCLE_PHASE_P1:
        account_key = lifecycle_row_account_key(row, ctx["network"], ctx["account"])
        attempted = cache.setdefault("lifecycle_p1_accounts", set())
        if (
            ctx["withdrawable"] is not None
            and ctx["withdrawable"] < GRID_P1_WITHDRAWABLE_THRESHOLD
            and account_key not in attempted
        ):
            candidate = lifecycle_terminal_candidate(
                cache.get("grid_rows") or [row],
                ctx["network"],
                ctx["account"],
                cache,
            )
            if candidate is not None and candidate[0] is row:
                candidate_row, entry = candidate
                candidate_coin = str(candidate_row.get("coin") or ctx["coin"])
                position_size = lifecycle_p1_position_size(ctx)
                if position_size is None:
                    audit_grid_action("grid_p1_position_unavailable", coin=candidate_coin)
                    return row, changed
                attempted.add(account_key)
                if lifecycle_cancel_terminal_entry(
                    ctx["exchange"], candidate_coin, candidate_row, entry,
                    ctx["now"], cache, position_size,
                ):
                    counters["p1_requeued"] = int(counters.get("p1_requeued") or 0) + 1
                    changed = True

    elif phase == GRID_LIFECYCLE_PHASE_P2:
        lifecycle_p0_pool_claim(row, ctx, cache)
        count, phase_changed = lifecycle_process_fills(row, ctx, cache)
        counters["p2_replacements"] = int(counters.get("p2_replacements") or 0) + count
        changed = changed or phase_changed
        # P5 anomaly recovery shares P2's fill/order snapshot. Keep its
        # high-deficit guard so it only handles missing-OID anomalies.
        if raw_action_limit_deficit(cache) < -100:
            anomaly_count, anomaly_changed = lifecycle_process_anomalies(row, ctx, cache)
            counters["p2_anomalies_recovered"] = int(
                counters.get("p2_anomalies_recovered") or 0
            ) + anomaly_count
            changed = changed or anomaly_changed

    elif phase == GRID_LIFECYCLE_PHASE_P3:
        from simple_hyper.p0_pool import pending_claims
        reserved_seqs = {
            c["source_seq"] for c in pending_claims(ECONOMIC_LEDGER_DB_PATH.parent / "p0-pool.sqlite3")
            if c["coin"] == ctx["coin"] and c["source_seq"] is not None
            and c["claim_id"] not in (row.get("p0_applied_claims") or [])
        }
        account_key = lifecycle_row_account_key(row, ctx["network"], ctx["account"])
        projected_by_account = cache.setdefault(
            "lifecycle_p3_projected_withdrawable_by_account", {}
        )
        previous_projected = decimal_or_none(projected_by_account.get(account_key))
        if ctx["withdrawable"] is not None:
            projected_by_account[account_key] = (
                min(previous_projected, ctx["withdrawable"])
                if previous_projected is not None
                else ctx["withdrawable"]
            )
        if "lifecycle_p3_restore_budget" not in cache:
            cache["lifecycle_p3_restore_budget"] = lifecycle_p3_restore_budget(ctx["withdrawable"])
        restore_budget = int(cache.get("lifecycle_p3_restore_budget") or 0)
        restored_attempts = int(cache.get("lifecycle_p3_restore_attempts") or 0)
        if lifecycle_p3_restore_allowed(cache) and restored_attempts < restore_budget:
            isolated_ready = cache.setdefault("lifecycle_isolated_ready", set())
            target = cache.get("lifecycle_p3_target")
            pending_entries = [target] if isinstance(target, dict) else list(levels)
            for entry in pending_entries:
                if int(cache.get("lifecycle_p3_restore_attempts") or 0) >= restore_budget:
                    break
                if (
                    not isinstance(entry, dict)
                    or not any(candidate is entry for candidate in levels)
                    or entry.get("p3_queue_seq") in reserved_seqs
                    or str(entry.get("status") or "") not in {GRID_MARGIN_STATUS, GRID_CHAIN_DEBT_STATUS}
                    or ctx["asset"].get("isDelisted") is True
                ):
                    continue
                chain_net_size = lifecycle_chain_net_size(entry, cache)
                if chain_net_size is not None:
                    expected_leg = (
                        0
                        if abs(chain_net_size) <= Decimal("0.000000000001")
                        else 1
                    )
                    if lifecycle_leg(entry) != expected_leg:
                        entry["grid_leg"] = expected_leg
                        changed = True
                p3_zero_target_direction_override = bool(entry.get("zero_target_reduce_only"))
                if p3_zero_target_direction_override:
                    entry.pop("zero_target_reduce_only", None)
                    entry["p3_zero_target_direction_override_at"] = ctx["now"]
                    set_grid_order_reduce_only(
                        entry,
                        grid_order_reduces_position(entry, ctx["position_size"]),
                    )
                    audit_grid_action(
                        "grid_p3_zero_target_direction_override",
                        coin=ctx["coin"],
                        grid_id=row.get("id"),
                        economic_chain_id=economic_chain_id(row, entry),
                        p3_queue_seq=entry.get("p3_queue_seq"),
                        position_size=decimal_to_plain(ctx["position_size"]),
                        side=entry.get("side"),
                    )
                cache["lifecycle_p3_restore_attempts"] = int(
                    cache.get("lifecycle_p3_restore_attempts") or 0
                ) + 1
                result = lifecycle_submit_order(
                    ctx["exchange"], ctx["coin"], entry, ctx["now"], row, ctx["asset"], ctx["position_size"],
                    ctx["current_mid"], ctx["best_bid"], ctx["best_ask"], isolated_ready,
                    ctx["open_orders"], cache, search_outward=True,
                    force_non_reduce_only=bool(entry.get("p10_never_cancel")),
                    allow_non_reduce_only_fallback=not bool(entry.get("zero_target_reduce_only")),
                )
                changed = True
                if result == GRID_ZERO_TARGET_CAPACITY_DEFERRED_RESULT:
                    # A local eligibility check did not spend a restore action.
                    # Keep its queue sequence while allowing other eligible debt.
                    cache["lifecycle_p3_restore_attempts"] = max(
                        0, int(cache.get("lifecycle_p3_restore_attempts") or 0) - 1
                    )
                    counter = f"p3_{result}"
                    counters[counter] = int(counters.get(counter) or 0) + 1
                elif result == GRID_P8_BUDGET_DEFERRED_RESULT:
                    cache["lifecycle_p3_restore_attempts"] = max(
                        0, int(cache.get("lifecycle_p3_restore_attempts") or 0) - 1
                    )
                    counters["p3_p8_budget_deferred"] = int(
                        counters.get("p3_p8_budget_deferred") or 0
                    ) + 1
                elif result == GRID_P3_P7_DEFERRED_STATUS:
                    cache["lifecycle_p3_restore_attempts"] = max(
                        0,
                        int(cache.get("lifecycle_p3_restore_attempts") or 0) - 1,
                    )
                    # A local prediction is not a new debt event. Preserve
                    # priority and return the attempt slot to the P3 budget.
                    counters["p3_p7_deferred"] = int(
                        counters.get("p3_p7_deferred") or 0
                    ) + 1
                elif result == "submitted":
                    counters["p3_restored"] = int(counters.get("p3_restored") or 0) + 1
                elif result == GRID_P8_REACCUMULATE_STATUS:
                    size = decimal_or_none(entry.get("size")) or Decimal("0")
                    price = decimal_or_none(entry.get("price", entry.get("limit_px"))) or Decimal("0")
                    if lifecycle_accumulate_p8_partial_debt(
                        row, entry, size, price, ctx["now"]
                    ):
                        if entry in levels:
                            levels.remove(entry)
                        counters["p3_returned_to_p8"] = int(
                            counters.get("p3_returned_to_p8") or 0
                        ) + 1
                elif (
                    result in {GRID_MARGIN_STATUS, GRID_CHAIN_DEBT_STATUS}
                    and lifecycle_p3_failure_is_unknown(entry)
                    and entry in levels
                ):
                    # Known retryable failures keep their queue position. Only
                    # unknown/unresolvable failures move behind other debts.
                    levels.remove(entry)
                    levels.append(entry)
                if not lifecycle_p3_restore_allowed(cache):
                    break

    elif phase == GRID_LIFECYCLE_PHASE_P4:
        account_key = lifecycle_row_account_key(row, ctx["network"], ctx["account"])
        attempt_key = (*account_key, ctx["coin"])
        if attempt_key in cache.setdefault("lifecycle_p0_attempted_coins", set()):
            audited = cache.setdefault("lifecycle_p4_after_p0_audited", set())
            if attempt_key not in audited:
                audited.add(attempt_key)
                audit_grid_action(
                    "grid_p4_after_p0_skipped",
                    network=attempt_key[0],
                    account=attempt_key[1],
                    coin=attempt_key[2],
                )
        else:
            action, phase_changed = lifecycle_p4_zero_target_reduce(row, ctx, cache)
            if action == "prioritized":
                counters["p4_promotions"] = int(counters.get("p4_promotions") or 0) + 1
            elif action == "enqueued":
                counters["p4_births"] = int(counters.get("p4_births") or 0) + 1
            changed = changed or phase_changed

    elif phase == GRID_LIFECYCLE_PHASE_P5:
        p5_changed, p5_orders = lifecycle_process_p5_restructure(row, ctx, cache)
        counters["p5_restructured"] = int(counters.get("p5_restructured") or 0) + p5_orders
        changed = changed or p5_changed

    elif phase == GRID_LIFECYCLE_PHASE_P7:
        account_key = lifecycle_row_account_key(row, ctx["network"], ctx["account"])
        claims = cache.setdefault("lifecycle_p7_claims", {})
        if account_key not in claims:
            claims[account_key] = lifecycle_p7_candidate(
                cache.get("grid_rows") or [row], ctx["network"], account_key[1]
            )
        candidate = claims.get(account_key)
        attempted = cache.setdefault("lifecycle_p7_accounts", set())
        row["p9_withdrawable"] = (
            decimal_to_plain(ctx["withdrawable"]) if ctx["withdrawable"] is not None else None
        )
        if (
            candidate is not None
            and candidate[0] is row
            and account_key not in attempted
        ):
            attempted.add(account_key)
            _candidate_row, entry, score, estimated_margin, deviation_rate = candidate
            if (
                ctx["withdrawable"] is not None
                and ctx["withdrawable"] < GRID_P7_WITHDRAWABLE_THRESHOLD
                and int(entry["oid"]) in ctx["open_oids"]
                and lifecycle_cancel_p7_candidate(
                    ctx["exchange"], ctx["coin"], row, entry, score,
                    estimated_margin, deviation_rate, ctx["now"], cache,
                )
            ):
                counters["p7_enqueued"] = int(counters.get("p7_enqueued") or 0) + 1
                changed = True

    elif phase == GRID_LIFECYCLE_PHASE_P8:
        count, phase_changed = lifecycle_enforce_p8_order_cap(row, ctx, cache)
        counters["p8_capped_orders"] = int(counters.get("p8_capped_orders") or 0) + count
        changed = changed or phase_changed

    elif phase == GRID_LIFECYCLE_PHASE_P11:
        if not cache.get("p11_executed") and lifecycle_p11_refresh(row, ctx, cache):
            cache["p11_executed"] = True
            changed = True

    row["legacy_pause_remaining"] = sum(
        1 for entry in levels if isinstance(entry, dict) and str(entry.get("status") or "") == GRID_LEGACY_PAUSE_STATUS
    )
    row["open_oids"] = sorted(grid_batch_open_oids(row))
    if row.get("status") != "active" or "error" in row:
        changed = True
    row["status"] = "active"
    row.pop("error", None)
    row["updated_at"] = ctx["now"]
    if phase in {
        GRID_LIFECYCLE_PHASE_P0,
        GRID_LIFECYCLE_PHASE_P2,
    }:
        row["last_fill_check_ms"] = ctx["now_ms"]
    row["note"] = (
        "grid lifecycle v2; "
        f"phase={phase}; leg0={sum(1 for e in levels if isinstance(e, dict) and lifecycle_leg(e) == 0 and str(e.get('status') or '') == 'active')}; "
        f"leg1={sum(1 for e in levels if isinstance(e, dict) and lifecycle_leg(e) == 1 and str(e.get('status') or '') == 'active')}; "
        f"margin={sum(1 for e in levels if isinstance(e, dict) and str(e.get('status') or '') == GRID_MARGIN_STATUS)}; "
        f"chain_debt={sum(1 for e in levels if isinstance(e, dict) and str(e.get('status') or '') == GRID_CHAIN_DEBT_STATUS)}; "
        f"p8={row.get('p8_partial_debt_count', 0)}; "
        f"p8_value={row.get('p8_partial_debt_value', '0')}; "
        f"birth_intents={len(row.get('birth_market_intents') or [])}; "
        f"legacy_pause={row['legacy_pause_remaining']}; raw_deficit={raw_action_limit_deficit(cache)}"
    )
    return row, changed


def discover_position_grids(
    rows: list[dict[str, Any]],
    client_contexts: dict[str, tuple[Any, str, list[str]]] | None = None,
) -> list[dict[str, Any]]:
    """Discover nonzero perp positions for the configured account before P0."""
    networks = {"mainnet"} | {
        str(row.get("network") or "mainnet")
        for row in rows
        if row.get("type") == "grid" and row.get("status") in {"active", "error"}
    }
    known = {
        (str(row.get("network") or "mainnet"), str(row.get("account") or "").lower(),
         batch_row_raw_coin(row).upper())
        for row in rows
        if row.get("type") == "grid" and row.get("coin")
        and row.get("status") in {"active", "error"}
    }
    created = []
    now = int(time.time())
    for network in sorted(networks):
        try:
            info, _, account, _, _ = build_clients(network, 5, "BTC", need_exchange=False)
            dex_names = all_dex_names(info)
            if client_contexts is not None:
                client_contexts[network] = (info, account, dex_names)
        except Exception as exc:
            print(f"trail_worker: grid discovery {network} unavailable: {type(exc).__name__}")
            continue
        for dex in dex_names:
            try:
                positions = info.user_state(account, dex=dex).get("assetPositions", [])
            except Exception as exc:
                print(f"trail_worker: grid discovery {network}:{dex} unavailable: {type(exc).__name__}")
                continue
            for item in positions or []:
                position = item.get("position") if isinstance(item, dict) else None
                if not isinstance(position, dict):
                    continue
                raw_coin = str(position.get("coin") or "")
                try:
                    size = decimal_or_none(position.get("szi"))
                except ArithmeticError:
                    continue
                if not raw_coin or size is None or not size.is_finite() or size == 0:
                    continue
                if dex and ":" not in raw_coin:
                    raw_coin = f"{dex}:{raw_coin}"
                if coin_dex(raw_coin) != dex:
                    continue
                key = (network, account.lower(), raw_coin.upper())
                # Older rows without an account are already bound to this worker.
                if key in known or (network, "", raw_coin.upper()) in known:
                    continue
                try:
                    coin, asset = resolve_perp_asset(info, raw_coin)
                    key = (network, account.lower(), coin.upper())
                    if key in known or asset.get("isDelisted") is True:
                        continue
                    mid = decimal_or_none(info.all_mids(dex).get(coin))
                    if mid is None or not mid.is_finite() or mid <= 0:
                        continue
                    gap_fields = fixed_grid_gap_fields(info, account, asset, dex, mid)
                    sz_decimals = int(asset["szDecimals"])
                    # The default first step has room for the reverse price
                    # to move without immediately falling below the minimum.
                    base_size = grid_size_for_min_notional(
                        Decimal("0"), mid, sz_decimals, MIN_NOTIONAL * Decimal("1.1")
                    )
                except Exception as exc:
                    print(f"trail_worker: grid discovery {network}:{raw_coin} deferred: {type(exc).__name__}")
                    continue
                known.add(key)
                size_text = decimal_to_plain(base_size)
                created.append({
                    "id": f"{now}-grid-{network}-{uuid.uuid4().hex[:8]}",
                    "type": "grid", "status": "active", "grid_lifecycle_version": 2,
                    "network": network, "account": account, "coin": coin,
                    "raw_coin": coin, "dex": dex, "side": "grid",
                    "target_position_value": "0", "position_limit_mode": "limit",
                    "min_position_value": "-50", "max_position_value": "50",
                    **gap_fields,
                    "min_order_value": decimal_to_plain(MIN_NOTIONAL),
                    "base_buy_size": size_text, "base_sell_size": size_text,
                    "buy_size": size_text, "sell_size": size_text,
                    "grid_tif": "Alo", "slippage": DEFAULT_SLIPPAGE, "sz_decimals": sz_decimals,
                    "created_at": now, "updated_at": now, "levels": [],
                    "grid_creation_source": "position_discovery",
                })
    return created


def discover_untracked_open_order_grids(
    rows: list[dict[str, Any]],
    client_contexts: dict[str, tuple[Any, str, list[str]]] | None = None,
) -> tuple[list[dict[str, Any]], int]:
    """Adopt exchange resting orders that are absent from every local grid row.

    This is the account-level P9 entry point.  It only records the existing
    exchange order; it does not submit, resize, or cancel it.  The persisted OID
    and economic chain ID make later worker rounds idempotent.
    """
    networks = {"mainnet"} | {
        str(row.get("network") or "mainnet")
        for row in rows
        if row.get("type") == "grid" and row.get("status") in {"active", "error"}
    }
    tracked_oids: set[int] = set()
    for row in rows:
        for entry in row.get("levels") or []:
            if not isinstance(entry, dict):
                continue
            try:
                oid = int(entry.get("oid"))
            except (TypeError, ValueError):
                continue
            if oid > 0:
                tracked_oids.add(oid)

    created_rows: list[dict[str, Any]] = []
    adopted = 0
    now = int(time.time())
    for network in sorted(networks):
        context = (client_contexts or {}).get(network)
        if context is not None:
            info, account, dex_names = context
        else:
            try:
                info, _, account, _, _ = build_clients(network, 5, "BTC", need_exchange=False)
                dex_names = all_dex_names(info)
            except Exception as exc:
                print(f"trail_worker: P9 open-order discovery {network} unavailable: {type(exc).__name__}")
                continue

        mids_by_dex: dict[str, dict[str, Any]] = {}
        assets_by_coin: dict[str, dict[str, Any]] = {}
        rows_by_coin: dict[tuple[str, str, str], dict[str, Any]] = {}
        for row in [*rows, *created_rows]:
            if row.get("type") != "grid" or row.get("status") not in {"active", "error"}:
                continue
            row_network = str(row.get("network") or "mainnet")
            row_account = str(row.get("account") or "").lower()
            coin = str(row.get("coin") or "")
            dex = str(row.get("dex") or "")
            if row_network != network or (row_account and row_account != account.lower()) or not coin:
                continue
            rows_by_coin.setdefault((network, dex, coin.upper()), row)

        for dex in dex_names:
            try:
                open_orders = collect_frontend_open_orders(info, account, dex)
            except Exception as exc:
                print(f"trail_worker: P9 open-order discovery {network}:{dex or 'default'} unavailable: {type(exc).__name__}")
                continue
            for open_order in open_orders:
                if not isinstance(open_order, dict):
                    continue
                try:
                    oid = int(open_order.get("oid"))
                except (TypeError, ValueError):
                    continue
                if oid <= 0 or oid in tracked_oids:
                    continue
                trigger_px = decimal_or_none(open_order.get("triggerPx"))
                if (
                    bool(open_order.get("isTrigger"))
                    or bool(open_order.get("isPositionTpsl"))
                    or (trigger_px is not None and trigger_px.is_finite() and trigger_px > 0)
                ):
                    continue
                coin = str(open_order.get("coin") or "").strip()
                if not coin or coin_dex(coin) != dex:
                    continue
                side = str(open_order.get("side") or "").strip().upper()
                if side not in {"B", "A", "BUY", "SELL"}:
                    continue
                is_buy = side in {"B", "BUY"}
                price = decimal_or_none(open_order.get("limitPx"))
                size = decimal_or_none(open_order.get("sz"))
                if (
                    price is None or size is None
                    or not price.is_finite() or not size.is_finite()
                    or price <= 0 or size <= 0
                ):
                    continue

                row_key = (network, dex, coin.upper())
                row = rows_by_coin.get(row_key)
                asset = assets_by_coin.get(coin)
                if asset is None:
                    try:
                        resolved_coin, asset = resolve_perp_asset(info, coin)
                        if resolved_coin != coin or asset.get("isDelisted") is True:
                            continue
                        assets_by_coin[coin] = asset
                    except Exception as exc:
                        print(f"trail_worker: P9 open-order metadata deferred for {coin}: {type(exc).__name__}")
                        continue

                # An order submission can time out after the exchange accepted
                # it.  Reconcile an exact local pending/P3 match first so P9
                # preserves that order's existing economic chain.
                if row is not None:
                    matched_entry = None
                    for candidate in row.get("levels") or []:
                        if not isinstance(candidate, dict) or candidate.get("oid") is not None:
                            continue
                        if str(candidate.get("status") or "") not in {
                            "pending", GRID_MARGIN_STATUS, GRID_CHAIN_DEBT_STATUS,
                        }:
                            continue
                        if str(candidate.get("side") or "") != ("buy" if is_buy else "sell"):
                            continue
                        if decimal_or_none(candidate.get("price", candidate.get("limit_px"))) != price:
                            continue
                        if decimal_or_none(candidate.get("size")) != size:
                            continue
                        if bool(candidate.get("reduce_only")) != bool(open_order.get("reduceOnly")):
                            continue
                        matched_entry = candidate
                        break
                    if matched_entry is not None:
                        timestamp = decimal_or_none(open_order.get("timestamp"))
                        submitted_ms = int(timestamp) if timestamp is not None and timestamp.is_finite() else 0
                        submitted_at = submitted_ms // 1000 if submitted_ms > 10**12 else submitted_ms
                        submitted_at = submitted_at if submitted_at > 0 else now
                        matched_entry.update({
                            "status": "active", "oid": oid,
                            "submitted_at": submitted_at,
                            "adopted_open_order_at": now,
                            "adopted_by_p9": True,
                            "last_submit_status": {
                                "resting": {"oid": oid},
                                "adopted_open_order": {"oid": oid, "limitPx": str(open_order.get("limitPx")),
                                                        "sz": str(open_order.get("sz")), "side": side},
                            },
                        })
                        chain_id = economic_chain_id(row, matched_entry)
                        tracked_oids.add(oid)
                        adopted += 1
                        audit_grid_action(
                            "grid_p9_open_order_reconciled",
                            network=network, account=account, dex=dex, coin=coin,
                            grid_id=row.get("id"), oid=oid, side=matched_entry.get("side"),
                            price=matched_entry.get("price"), size=matched_entry.get("size"),
                            economic_chain_id=chain_id,
                        )
                        continue

                if row is None:
                    try:
                        if dex not in mids_by_dex:
                            mids_by_dex[dex] = info.all_mids(dex)
                        mid = decimal_or_none(mids_by_dex[dex].get(coin))
                        if mid is None or not mid.is_finite() or mid <= 0:
                            continue
                        gap_fields = fixed_grid_gap_fields(info, account, asset, dex, mid)
                        sz_decimals = int(asset["szDecimals"])
                        base_size = grid_size_for_min_notional(
                            Decimal("0"), mid, sz_decimals, MIN_NOTIONAL * Decimal("1.1")
                        )
                    except Exception as exc:
                        print(f"trail_worker: P9 grid bootstrap deferred for {coin}: {type(exc).__name__}")
                        continue
                    base_size_text = decimal_to_plain(base_size)
                    row = {
                        "id": f"{now}-grid-{network}-{uuid.uuid4().hex[:8]}",
                        "type": "grid", "status": "active", "grid_lifecycle_version": 2,
                        "network": network, "account": account, "coin": coin,
                        "raw_coin": coin, "dex": dex, "side": "grid",
                        "target_position_value": "0", "position_limit_mode": "limit",
                        "min_position_value": "-50", "max_position_value": "50",
                        **gap_fields,
                        "min_order_value": decimal_to_plain(MIN_NOTIONAL),
                        "base_buy_size": base_size_text, "base_sell_size": base_size_text,
                        "buy_size": base_size_text, "sell_size": base_size_text,
                        "grid_tif": "Alo", "slippage": DEFAULT_SLIPPAGE,
                        "sz_decimals": sz_decimals,
                        "created_at": now, "updated_at": now, "levels": [],
                        "grid_creation_source": "p9_open_order_discovery",
                    }
                    created_rows.append(row)
                    rows_by_coin[row_key] = row

                try:
                    entry = grid_order_entry(
                        row, coin, asset, is_buy, price,
                        bool(open_order.get("reduceOnly")), size=size, preserve_size=True,
                    )
                except (KeyError, TypeError, ValueError) as exc:
                    print(f"trail_worker: P9 open-order adoption deferred for {coin} oid={oid}: {type(exc).__name__}")
                    continue
                timestamp = decimal_or_none(open_order.get("timestamp"))
                submitted_ms = int(timestamp) if timestamp is not None and timestamp.is_finite() else 0
                submitted_at = submitted_ms // 1000 if submitted_ms > 10**12 else submitted_ms
                submitted_at = submitted_at if submitted_at > 0 else now
                entry.update({
                    "status": "active",
                    "oid": oid,
                    "submitted_at": submitted_at,
                    "adopted_open_order_at": now,
                    "adopted_by_p9": True,
                    "birth_source": "p9_untracked_open_order",
                    "origin_action": "p9_untracked_open_order",
                    "grid_id": row.get("id"),
                    "grid_leg": 0,
                    "iteration": 0,
                    "last_submit_status": {
                        "resting": {"oid": oid},
                        "adopted_open_order": {
                            "oid": oid,
                            "limitPx": str(open_order.get("limitPx")),
                            "sz": str(open_order.get("sz")),
                            "side": side,
                            "reduceOnly": bool(open_order.get("reduceOnly")),
                        },
                    },
                })
                # Include the OID in the lineage key so two manual orders at
                # identical prices still receive distinct economic chains.
                chain_id = economic_chain_id(row, entry)
                entry["economic_chain_id"] = chain_id
                row.setdefault("levels", []).append(entry)
                row["status"] = "active"
                tracked_oids.add(oid)
                adopted += 1
                audit_grid_action(
                    "grid_p9_untracked_open_order_adopted",
                    network=network, account=account, dex=dex, coin=coin,
                    grid_id=row.get("id"), oid=oid, side=entry.get("side"),
                    price=entry.get("price"), size=entry.get("size"),
                    reduce_only=bool(entry.get("reduce_only")),
                    economic_chain_id=chain_id,
                    new_grid_row=row in created_rows,
                )

    return created_rows, adopted


class ManualP3RequestRejected(ValueError):
    """A terminal P3 request is permanently invalid against current state."""


def lifecycle_manual_p3_canonical_coin(value: Any, dex: str) -> str:
    coin = canonical_coin_input(str(value or ""))
    if dex and ":" not in coin:
        coin = f"{dex.lower()}:{coin.upper()}"
    return coin.upper()


def lifecycle_manual_p3_request_ids_in_state(rows: list[dict[str, Any]]) -> set[str]:
    request_ids: set[str] = set()
    for row in rows:
        for entry in row.get("levels") or []:
            if not isinstance(entry, dict):
                continue
            request_id = str(entry.get("manual_p3_batch_id") or entry.get("manual_p3_request_id") or "").strip()
            if request_id:
                request_ids.add(request_id)
    return request_ids


def lifecycle_reconcile_manual_p3_inbox(rows: list[dict[str, Any]]) -> int:
    """Acknowledge a request saved in server_batch before a prior worker crash."""
    persisted_ids = lifecycle_manual_p3_request_ids_in_state(rows)
    if not persisted_ids:
        return 0
    try:
        return settle_requests(
            MANUAL_P3_INBOX_PATH,
            MANUAL_P3_INBOX_LOCK_PATH,
            applied_ids=persisted_ids,
        )
    except Exception as exc:
        print(f"trail_worker: manual P3 inbox recovery deferred: {type(exc).__name__}")
        return 0


def lifecycle_manual_p3_inbox_has_pending() -> bool:
    try:
        return has_pending_requests(MANUAL_P3_INBOX_PATH, MANUAL_P3_INBOX_LOCK_PATH)
    except Exception as exc:
        print(f"trail_worker: manual P3 inbox status unavailable: {type(exc).__name__}")
        return False


def lifecycle_manual_p3_next_seq(rows: list[dict[str, Any]]) -> int:
    maximum = -1
    for row in rows:
        if row.get("type") != "grid":
            continue
        for entry in row.get("levels") or []:
            if not isinstance(entry, dict) or str(entry.get("status") or "") not in {
                GRID_MARGIN_STATUS,
                GRID_CHAIN_DEBT_STATUS,
            }:
                continue
            try:
                maximum = max(maximum, int(entry.get("p3_queue_seq")))
            except (TypeError, ValueError):
                continue
    return maximum + 1


def lifecycle_manual_p3_new_grid_row(
    coin: str,
    dex: str,
    account: str,
    asset: dict[str, Any],
    mid: Decimal,
    gap_fields: dict[str, Any],
    now: int,
) -> dict[str, Any]:
    sz_decimals = int(asset["szDecimals"])
    base_size = grid_size_for_min_notional(
        Decimal("0"), mid, sz_decimals, MIN_NOTIONAL * Decimal("1.1")
    )
    size_text = decimal_to_plain(base_size)
    return {
        "id": f"{now}-grid-mainnet-{uuid.uuid4().hex[:8]}",
        "type": "grid",
        "status": "active",
        "grid_lifecycle_version": 2,
        "network": "mainnet",
        "account": account,
        "coin": coin,
        "raw_coin": coin,
        "dex": dex,
        "side": "grid",
        "target_position_value": "0",
        "position_limit_mode": "limit",
        "min_position_value": "-50",
        "max_position_value": "50",
        **gap_fields,
        "min_order_value": decimal_to_plain(MIN_NOTIONAL),
        "base_buy_size": size_text,
        "base_sell_size": size_text,
        "buy_size": size_text,
        "sell_size": size_text,
        "grid_tif": "Alo",
        "slippage": DEFAULT_SLIPPAGE,
        "sz_decimals": sz_decimals,
        "created_at": now,
        "updated_at": now,
        "levels": [],
        "grid_creation_source": "manual_p3_seed",
    }


def lifecycle_manual_p3_match_grid(
    rows: list[dict[str, Any]], coin: str, dex: str, account: str, network: str
) -> list[dict[str, Any]]:
    target = lifecycle_manual_p3_canonical_coin(coin, dex)
    matches = []
    for row in rows:
        if row.get("type") != "grid" or str(row.get("network") or "mainnet") != network:
            continue
        row_coin = row.get("raw_coin") or row.get("coin") or ""
        row_dex = str(row.get("dex") or coin_dex(str(row_coin)) or dex).lower()
        if row_dex != dex:
            continue
        row_account = str(row.get("account") or "").strip().lower()
        if row_account and row_account != account.lower():
            continue
        row_coin = row.get("coin") or row.get("raw_coin")
        if lifecycle_manual_p3_canonical_coin(row_coin, dex) == target:
            matches.append(row)
    return matches


def lifecycle_manual_p3_exact_exchange_order(
    orders: list[dict[str, Any]], coin: str, dex: str,
    side: str, price: Decimal, size: Decimal,
) -> bool:
    target = lifecycle_manual_p3_canonical_coin(coin, dex)
    for order in orders:
        order_coin = lifecycle_manual_p3_canonical_coin(order.get("coin"), dex)
        order_side = "buy" if str(order.get("side") or "").lower() in {"b", "buy"} else "sell"
        order_price = decimal_or_none(order.get("limitPx", order.get("limit_px")))
        order_size = decimal_or_none(order.get("sz", order.get("size")))
        if (order_coin, order_side, order_price, order_size) == (target, side, price, size):
            return True
    return False


def lifecycle_manual_p3_clients(
    request: dict[str, Any], rows: list[dict[str, Any]], cache: dict[str, Any]
) -> tuple[Any, str, str, str]:
    network = str(request.get("network") or "mainnet")
    timeout = float(request.get("timeout") or 20)
    raw_coin = str(request.get("raw_coin") or request.get("coin") or "")
    dex = str(request.get("dex") or "")
    key = (network, timeout, dex)
    clients = cache.setdefault("manual_p3_clients", {})
    if key not in clients:
        original_rows = cache.get("grid_rows")
        cache["grid_rows"] = [
            *(original_rows if isinstance(original_rows, list) else rows),
            {"type": "grid", "status": "active", "network": network, "dex": dex},
        ]
        try:
            info, _exchange, account, _signer, _role = build_worker_clients(
                cache, network, timeout, raw_coin, need_exchange=False
            )
        finally:
            if original_rows is not None:
                cache["grid_rows"] = original_rows
            else:
                cache.pop("grid_rows", None)
        clients[key] = (info, account)
    info, account = clients[key]
    return info, account, network, dex


def lifecycle_manual_p3_ingest_request(
    rows: list[dict[str, Any]], request: dict[str, Any], cache: dict[str, Any]
) -> dict[str, Any]:
    request_id = str(request.get("request_id") or "").strip()
    if not request_id:
        raise ManualP3RequestRejected("request is missing request_id")
    if request_id in lifecycle_manual_p3_request_ids_in_state(rows):
        return {"already_applied": True, "request_id": request_id}

    network = str(request.get("network") or "mainnet")
    if network != "mainnet":
        raise ManualP3RequestRejected(f"unsupported network {network!r}")
    raw_coin = str(request.get("raw_coin") or request.get("coin") or "").strip()
    if not raw_coin:
        raise ManualP3RequestRejected("coin is missing")
    dex = str(request.get("dex") or "")
    if coin_dex(raw_coin) != dex:
        raise ManualP3RequestRejected("coin DEX does not match the request DEX")
    side = str(request.get("direction") or "").lower()
    if side not in {"buy", "sell"}:
        raise ManualP3RequestRejected("direction must be Buy or Sell")
    try:
        size = Decimal(str(request.get("size")))
        prices_raw = request.get("prices")
        if not isinstance(prices_raw, list):
            raise ManualP3RequestRejected("prices must be a list")
        prices = [Decimal(str(value)) for value in prices_raw]
    except ManualP3RequestRejected:
        raise
    except (ArithmeticError, TypeError, ValueError) as exc:
        raise ManualP3RequestRejected(f"invalid price/size data: {exc}") from exc
    if not size.is_finite() or size <= 0:
        raise ManualP3RequestRejected("size must be finite and positive")
    if not prices or len(prices) > 500:
        raise ManualP3RequestRejected("price list must contain between 1 and 500 entries")
    if any(not price.is_finite() or price <= 0 for price in prices):
        raise ManualP3RequestRejected("all prices must be finite and positive")

    info, account, network, dex = lifecycle_manual_p3_clients(request, rows, cache)
    requested_account = str(request.get("account") or "").strip().lower()
    if requested_account and requested_account != account.lower():
        raise ManualP3RequestRejected("worker account differs from the account confirmed at command time")
    coin, asset = resolve_perp_asset(info, raw_coin)
    requested_coin = str(request.get("coin") or raw_coin)
    if lifecycle_manual_p3_canonical_coin(requested_coin, dex) != lifecycle_manual_p3_canonical_coin(coin, dex):
        raise ManualP3RequestRejected("resolved coin differs from the coin confirmed at command time")
    if asset.get("isDelisted") is True:
        raise ManualP3RequestRejected(f"{coin} is delisted in current exchange metadata")
    try:
        sz_decimals = int(asset["szDecimals"])
    except (KeyError, TypeError, ValueError) as exc:
        raise ManualP3RequestRejected("current exchange metadata has no valid szDecimals") from exc
    size_step = Decimal(1).scaleb(-sz_decimals)
    if size % size_step != 0:
        raise ManualP3RequestRejected(
            f"size {decimal_to_plain(size)} exceeds current szDecimals={sz_decimals}"
        )
    for index, price in enumerate(prices, start=1):
        if rounded_perp_price(price, sz_decimals) != price:
            raise ManualP3RequestRejected(f"price #{index} is no longer valid at current exchange precision")
        if price * size < MIN_NOTIONAL:
            raise ManualP3RequestRejected(f"price #{index} notional is below {decimal_to_plain(MIN_NOTIONAL)} USDC")

    mids = info.all_mids(dex)
    mid = decimal_or_none(mids.get(coin)) or decimal_or_none(mids.get(raw_coin))
    if mid is None or not mid.is_finite() or mid <= 0:
        raise RuntimeError(f"no valid current mid is available for {coin}")
    grids = lifecycle_manual_p3_match_grid(rows, coin, dex, account, network)
    active = [row for row in grids if row.get("status") == "active"]
    if len(active) > 1:
        raise ManualP3RequestRejected("multiple active Grid rows match; manual reconciliation is required")
    if grids and not active:
        statuses = ", ".join(str(row.get("status") or "unknown") for row in grids)
        raise ManualP3RequestRejected(f"matching Grid is not active (status: {statuses})")
    new_grid = not bool(active)
    if active:
        row = active[0]
        try:
            stored_sz_decimals = int(row.get("sz_decimals") or sz_decimals)
        except (TypeError, ValueError) as exc:
            raise ManualP3RequestRejected("stored Grid sz_decimals is invalid") from exc
        if stored_sz_decimals != sz_decimals:
            raise ManualP3RequestRejected("stored Grid sz_decimals differs from current exchange metadata")
        gap_rate = decimal_or_none(row.get("gap_rate"))
        if gap_rate is None or gap_rate <= 0:
            raise ManualP3RequestRejected("active Grid has no valid gap_rate")
        gap_fields = None
    else:
        gap_fields = fixed_grid_gap_fields(info, account, asset, dex, mid)
        row = lifecycle_manual_p3_new_grid_row(coin, dex, account, asset, mid, gap_fields, int(time.time()))

    local_statuses = {"active", "pending", "pending_cancel", GRID_MARGIN_STATUS, GRID_CHAIN_DEBT_STATUS}
    duplicate_prices = []
    for price in prices:
        local_duplicate = any(
            isinstance(entry, dict)
            and str(entry.get("status") or "").lower() in local_statuses
            and str(entry.get("side") or "").lower() == side
            and decimal_or_none(entry.get("price", entry.get("limit_px"))) == price
            and decimal_or_none(entry.get("size")) == size
            for entry in row.get("levels") or []
        )
        duplicate_prices.append((price, local_duplicate))
    try:
        exchange_orders = info.open_orders(account, dex=dex)
    except Exception as exc:
        raise RuntimeError(f"could not refresh open orders ({type(exc).__name__})") from exc
    if request.get("allow_duplicates") is not True:
        duplicates = [
            price for price, local_duplicate in duplicate_prices
            if local_duplicate or lifecycle_manual_p3_exact_exchange_order(
                exchange_orders, coin, dex, side, price, size
            )
        ]
        if duplicates:
            rendered = ", ".join(decimal_to_plain(price) for price in duplicates)
            raise ManualP3RequestRejected(f"exact local or exchange duplicate at {rendered}")

    base_seq = lifecycle_manual_p3_next_seq(rows)
    seqs = list(range(base_seq + len(prices) - 1, base_seq - 1, -1))
    created_at = int(request.get("created_at") or time.time())
    batch_id = request_id
    entries = []
    for seq, price in zip(seqs, prices):
        is_buy = side == "buy"
        plan = build_grid_limit_order_plan(
            coin, is_buy, size, price, asset, False, "manual-p3-seed"
        )
        plan["grid_gap"] = Decimal(str(row["gap_rate"]))
        entry = {
            "side": side,
            "status": GRID_CHAIN_DEBT_STATUS,
            "oid": None,
            "is_buy": is_buy,
            "limit_px": decimal_to_plain(price),
            "price": decimal_to_plain(price),
            "size": decimal_to_plain(size),
            "mode": "grid-limit",
            "reduce_only": False,
            "plan": plan,
            "grid_leg": 0,
            "iteration": 0,
            "grid_id": row["id"],
            "preserve_fill_size": True,
            "birth_source": "manual_p3_seed",
            "origin_action": "manual_p3_seed",
            "manual_p3_batch_id": batch_id,
            "manual_p3_request_id": batch_id,
            "manual_p3_created_at": created_at,
            "created_at": created_at,
            "chain_debt_at": created_at,
            "p3_queue_seq": seq,
            "p3_queue_reason": "终端手动新增 P3 经济链",
        }
        economic_chain_id(row, entry)
        entries.append(entry)
    chain_ids = [str(entry.get("economic_chain_id") or "") for entry in entries]
    if any(not chain_id for chain_id in chain_ids) or len(set(chain_ids)) != len(entries):
        raise RuntimeError("could not assign one unique economic chain ID per requested price")

    if new_grid:
        rows.append(row)
    row.setdefault("levels", []).extend(entries)
    row["updated_at"] = int(time.time())
    return {
        "already_applied": False,
        "request_id": request_id,
        "coin": coin,
        "grid_id": row["id"],
        "new_grid": new_grid,
        "count": len(entries),
        "seq_start": seqs[0],
        "seq_end": seqs[-1],
        "economic_chain_ids": chain_ids,
    }


def lifecycle_p9_confirm_unsubmitted_seed(entry: dict[str, Any], cache: dict[str, Any]) -> bool:
    """Require positive birth evidence and no order, fill, or transfer history."""
    if entry.get("birth_source") != "manual_p3_seed" or not entry.get("manual_p3_request_id"):
        return False
    if lifecycle_iteration(entry) != 0 or any(entry.get(key) is not None for key in (
        "oid", "source_oid", "submitted_at", "last_submit_status", "fill", "audit_phase",
    )):
        return False
    chain = str(entry.get("economic_chain_id") or "")
    if not chain or not isinstance(cache.get("lifecycle_economic_chain_accounting"), dict):
        return False
    if chain in cache["lifecycle_economic_chain_accounting"]:
        return False
    if "p9_seed_history" not in cache:
        try:
            with sqlite3.connect(f"file:{ECONOMIC_LEDGER_DB_PATH}?mode=ro", uri=True) as db:
                history = [json.loads(row[0]) for row in db.execute("SELECT payload_json FROM actions")]
            with ACTION_AUDIT_LOG_PATH.open() as handle:
                history.extend(json.loads(line) for line in handle if line.strip())
            births = set()
            touched = set()
            for record in history:
                if record.get("action") == "grid_manual_p3_inbox_imported":
                    births.update((record.get("request_id"), cid) for cid in record.get("economic_chain_ids", []))
                elif record.get("economic_chain_id"):
                    touched.add(record["economic_chain_id"])
            cache["p9_seed_history"] = (births, touched)
        except (OSError, ValueError, sqlite3.Error):
            cache["p9_seed_history"] = (set(), set())
    births, touched = cache["p9_seed_history"]
    return (entry["manual_p3_request_id"], chain) in births and chain not in touched


def lifecycle_p9_exit_closed_p3_orders(
    rows: list[dict[str, Any]], grid_indexes: list[int], cache: dict[str, Any]
) -> int:
    """Retire crossed, settled P3 entries using the current round's P8 mid."""
    mids = cache.get("mids") or {}
    exited = 0
    for index in grid_indexes:
        row = rows[index]
        market = (str(row.get("network") or "mainnet"), str(row.get("dex") or ""))
        raw_coin = batch_row_raw_coin(row)
        resolved = (cache.get("perp_assets") or {}).get((*market, raw_coin))
        coin = resolved[0] if resolved is not None else str(row.get("coin") or raw_coin)
        try:
            mid = decimal_or_none(mids.get(market, {}).get(coin))
        except InvalidOperation:
            continue
        if mid is None or not mid.is_finite() or mid <= 0:
            continue
        for entry in row.get("levels") or []:
            if (
                not isinstance(entry, dict)
                or entry.get("status") not in {GRID_MARGIN_STATUS, GRID_CHAIN_DEBT_STATUS}
                or entry.get("p3_queue_seq") is None
                or entry.get("oid") is not None
                or entry.get("grid_leg") not in (0, "0")
            ):
                continue
            try:
                price = decimal_or_none(entry.get("price", entry.get("limit_px")))
            except InvalidOperation:
                continue
            if price is None or not price.is_finite() or price <= 0:
                continue
            side = entry.get("side")
            if not ((side == "buy" and price > mid) or (side == "sell" and price < mid)):
                continue
            net_size = lifecycle_chain_net_size(entry, cache)
            fresh_seed = net_size is None and lifecycle_p9_confirm_unsubmitted_seed(entry, cache)
            if net_size != 0 and not fresh_seed:
                continue
            profit = Decimal("0") if fresh_seed else lifecycle_chain_profit_for_exit(entry, cache, current_mid=mid)
            if profit is None or not profit.is_finite() or profit < 0:
                continue
            entry["status"] = "discarded"
            entry["discarded_at"] = int(cache["run_started_at"])
            audit_grid_action(
                "grid_p9_p3_chain_natural_exit",
                network=market[0], coin=coin, grid_id=row.get("id"),
                economic_chain_id=entry.get("economic_chain_id"),
                p3_queue_seq=entry["p3_queue_seq"], side=side, size=entry.get("size"),
                price=decimal_to_plain(price), mid=decimal_to_plain(mid),
                grid_leg=0, net_filled_size="0", chain_profit=decimal_to_plain(profit),
            )
            exited += 1
    return exited


def lifecycle_ingest_manual_p3_inbox(
    rows: list[dict[str, Any]], cache: dict[str, Any]
) -> tuple[bool, set[str], dict[str, str], dict[str, str], list[dict[str, Any]]]:
    """Import a bounded snapshot after P9; entries wait for the next P3 phase."""
    try:
        requests = pending_requests(MANUAL_P3_INBOX_PATH, MANUAL_P3_INBOX_LOCK_PATH)
    except Exception as exc:
        print(f"trail_worker: p9 manual_p3_inbox unavailable: {type(exc).__name__}")
        return False, set(), {}, {}, []
    changed = False
    imported: set[str] = set()
    rejected: dict[str, str] = {}
    retry_errors: dict[str, str] = {}
    details: list[dict[str, Any]] = []
    for request in requests[:GRID_MANUAL_P3_MAX_REQUESTS_PER_RUN]:
        request_id = str(request.get("request_id") or "")
        try:
            detail = lifecycle_manual_p3_ingest_request(rows, request, cache)
            imported.add(request_id)
            if not detail.get("already_applied"):
                changed = True
                details.append(detail)
        except ManualP3RequestRejected as exc:
            rejected[request_id] = str(exc)
            print(f"trail_worker: p9 manual_p3_inbox rejected request={request_id}: {exc}")
        except Exception as exc:
            retry_errors[request_id] = f"{type(exc).__name__}: {exc}"
            print(f"trail_worker: p9 manual_p3_inbox deferred request={request_id}: {type(exc).__name__}")
    return changed, imported, rejected, retry_errors, details


def lifecycle_p10_grid_row_for_position(
    rows: list[dict[str, Any]], grid_indexes: list[int],
    network: str, account: str, dex: str, coin: str,
) -> tuple[int | None, int]:
    matches: list[int] = []
    for index in grid_indexes:
        row = rows[index]
        if (
            str(row.get("network") or "mainnet") != network
            or str(row.get("dex") or "") != dex
            or not grid_row_recoverable_from_error(row)
        ):
            continue
        row_account = str(row.get("account") or "").strip().lower()
        if row_account and row_account != account.lower():
            continue
        row_coin = str(row.get("coin") or row.get("raw_coin") or "")
        if dex and ":" not in row_coin:
            row_coin = f"{dex}:{row_coin}"
        if position_matches_coin(row_coin, coin):
            matches.append(index)
    return (matches[0] if len(matches) == 1 else None), len(matches)


def lifecycle_p10_topup_isolated_margin(
    rows: list[dict[str, Any]], grid_indexes: list[int], cache: dict[str, Any]
) -> tuple[int, bool]:
    """Add one USDC to each open isolated position below $1, at most once per round.

    Persist an intent before the signed exchange action. If the result is
    uncertain, the next round reconciles against isolated leverage.rawUsd and
    will not blindly submit the non-idempotent margin transfer again.
    """
    groups: dict[tuple[str, str, str], int] = {}
    for index in grid_indexes:
        row = rows[index]
        if not grid_row_recoverable_from_error(row):
            continue
        key = (
            str(row.get("network") or "mainnet"),
            str(row.get("account") or "").strip().lower(),
            str(row.get("dex") or ""),
        )
        groups.setdefault(key, index)

    added = 0
    changed = False
    scanned_isolated = 0
    pending_count = 0
    skipped_budget = 0
    skipped_grid = 0
    errors = 0
    seen_dex_accounts: set[tuple[str, str, str]] = set()
    now = int(cache.get("run_started_at") or time.time())

    for (network, stored_account, dex), sample_index in groups.items():
        sample_row = rows[sample_index]
        cache["api_stat_context"] = f"{dex or 'default'}:isolated-margin"
        try:
            info, exchange, account, _signer, _role = build_worker_clients(
                cache,
                network,
                float(sample_row.get("timeout") or 20),
                batch_row_raw_coin(sample_row),
            )
            if exchange is None:
                raise RuntimeError("exchange client is unavailable")
            if stored_account and stored_account != account.lower():
                raise RuntimeError("configured account differs from Grid account")
            account_dex_key = (network, account.lower(), dex)
            if account_dex_key in seen_dex_accounts:
                continue
            seen_dex_accounts.add(account_dex_key)
            clear_info_cache(info)
            state = info.user_state(account, dex=dex)
            if not isinstance(state, dict):
                raise RuntimeError("clearinghouse state is unavailable")
        except Exception as exc:
            errors += 1
            print(
                f"trail_worker: p10 {network}:{dex or 'default'} "
                f"isolated-margin state unavailable={type(exc).__name__}"
            )
            continue

        positions_by_coin: dict[str, dict[str, Any]] = {}
        for item in state.get("assetPositions") or []:
            position = item.get("position") if isinstance(item, dict) else None
            if not isinstance(position, dict):
                continue
            coin = str(position.get("coin") or "").strip()
            if coin and dex and ":" not in coin:
                coin = f"{dex}:{coin}"
            if coin:
                positions_by_coin[coin.upper()] = position

        # Resolve any crash-left intent before considering another transfer.
        attempted_coins: set[str] = set()
        for index in grid_indexes:
            row = rows[index]
            if (
                str(row.get("network") or "mainnet") != network
                or str(row.get("dex") or "") != dex
                or not grid_row_recoverable_from_error(row)
            ):
                continue
            row_account = str(row.get("account") or "").strip().lower()
            if row_account and row_account != account.lower():
                continue
            intent = row.get("p10_isolated_margin_intent")
            if not isinstance(intent, dict):
                continue
            intent_coin = str(intent.get("coin") or row.get("coin") or "").strip()
            if intent_coin and dex and ":" not in intent_coin:
                intent_coin = f"{dex}:{intent_coin}"
            position = positions_by_coin.get(intent_coin.upper())
            reason = None
            if position is None or (decimal_or_none(position.get("szi")) or Decimal("0")) == 0:
                reason = "position_closed"
            else:
                leverage = position.get("leverage") if isinstance(position.get("leverage"), dict) else {}
                margin_used = decimal_or_none(position.get("marginUsed"))
                current_raw_usd = decimal_or_none(leverage.get("rawUsd"))
                before_raw_usd = decimal_or_none(intent.get("before_raw_usd"))
                amount = decimal_or_none(intent.get("amount_usdc")) or GRID_P10_ISOLATED_MARGIN_INCREMENT
                if str(leverage.get("type") or "").lower() != "isolated":
                    reason = "position_no_longer_isolated"
                elif (
                    margin_used is not None
                    and margin_used.is_finite()
                    and margin_used >= GRID_P10_ISOLATED_MARGIN_FLOOR
                ):
                    reason = "margin_now_at_floor"
                elif (
                    current_raw_usd is not None
                    and current_raw_usd.is_finite()
                    and before_raw_usd is not None
                    and before_raw_usd.is_finite()
                    and current_raw_usd - before_raw_usd >= amount - Decimal("0.01")
                ):
                    reason = "raw_usd_delta_confirmed"
            if reason is not None:
                row.pop("p10_isolated_margin_intent", None)
                attempted_coins.add(intent_coin.upper())
                audit_grid_action(
                    "grid_p10_isolated_margin_intent_reconciled",
                    network=network, coin=intent_coin, grid_id=row.get("id"),
                    reason=reason, created_at=int(intent.get("created_at") or 0),
                )
                save_server_batch(rows)
                changed = True
            else:
                attempted_coins.add(intent_coin.upper())
                pending_count += 1

        for coin_key, position in positions_by_coin.items():
            position_size = decimal_or_none(position.get("szi"))
            if position_size is None or not position_size.is_finite() or position_size == 0:
                continue
            leverage = position.get("leverage") if isinstance(position.get("leverage"), dict) else {}
            if str(leverage.get("type") or "").strip().lower() != "isolated":
                continue
            scanned_isolated += 1
            coin = str(position.get("coin") or coin_key)
            if dex and ":" not in coin:
                coin = f"{dex}:{coin}"
            coin_key = coin.upper()
            if coin_key in attempted_coins:
                continue
            margin_used = decimal_or_none(position.get("marginUsed"))
            raw_usd = decimal_or_none(leverage.get("rawUsd"))
            if margin_used is None or not margin_used.is_finite() or raw_usd is None or not raw_usd.is_finite():
                continue
            if margin_used >= GRID_P10_ISOLATED_MARGIN_FLOOR:
                continue
            row_index, match_count = lifecycle_p10_grid_row_for_position(
                rows, grid_indexes, network, account, dex, coin
            )
            if row_index is None:
                skipped_grid += 1
                continue
            row = rows[row_index]
            existing_intent = row.get("p10_isolated_margin_intent")
            if isinstance(existing_intent, dict):
                attempted_coins.add(coin_key)
                continue
            if match_count != 1:
                skipped_grid += 1
                continue

            try:
                action_error = precheck_action_limit(info, account, cache, network, now)
            except Exception as exc:
                errors += 1
                print(
                    f"trail_worker: p10 {network}:{coin} "
                    f"action-limit check failed={type(exc).__name__}"
                )
                continue
            headroom = cache.get("action_limit_headroom")
            if (
                action_error
                or not isinstance(headroom, int)
                or headroom < 1
            ):
                skipped_budget += 1
                continue

            intent = {
                "coin": coin,
                "amount_usdc": decimal_to_plain(GRID_P10_ISOLATED_MARGIN_INCREMENT),
                "before_margin_used": decimal_to_plain(margin_used),
                "before_raw_usd": decimal_to_plain(raw_usd),
                "created_at": now,
                "status": "pending",
            }
            row["p10_isolated_margin_intent"] = intent
            # If the process stops after the signed action, the next round
            # must have its baseline to reconcile rather than add twice.
            save_server_batch(rows)
            changed = True
            attempted_coins.add(coin_key)
            reserve_grid_exchange_actions(cache, 1)
            try:
                result = exchange.update_isolated_margin(
                    float(GRID_P10_ISOLATED_MARGIN_INCREMENT), coin
                )
            except Exception as exc:
                status = getattr(exc, "status_code", None)
                if isinstance(status, int) and 400 <= status < 500 and status not in (408, 409):
                    row.pop("p10_isolated_margin_intent", None)
                    save_server_batch(rows)
                    audit_grid_action(
                        "grid_p10_isolated_margin_rejected",
                        network=network, coin=coin, grid_id=row.get("id"),
                        amount_usdc=decimal_to_plain(GRID_P10_ISOLATED_MARGIN_INCREMENT),
                        margin_used_before=decimal_to_plain(margin_used),
                        reason=f"http_{status}",
                    )
                    continue
                intent["status"] = "unknown"
                intent["error_type"] = type(exc).__name__
                save_server_batch(rows)
                audit_grid_action(
                    "grid_p10_isolated_margin_unknown",
                    network=network, coin=coin, grid_id=row.get("id"),
                    amount_usdc=decimal_to_plain(GRID_P10_ISOLATED_MARGIN_INCREMENT),
                    margin_used_before=decimal_to_plain(margin_used),
                    error_type=type(exc).__name__,
                )
                pending_count += 1
                continue

            response_status = result.get("status") if isinstance(result, dict) else None
            if response_status == "ok":
                row.pop("p10_isolated_margin_intent", None)
                row["p10_isolated_margin_last_at"] = now
                row["p10_isolated_margin_last_before"] = decimal_to_plain(margin_used)
                audit_grid_action(
                    "grid_p10_isolated_margin_added",
                    network=network, coin=coin, grid_id=row.get("id"),
                    amount_usdc=decimal_to_plain(GRID_P10_ISOLATED_MARGIN_INCREMENT),
                    margin_used_before=decimal_to_plain(margin_used),
                )
                save_server_batch(rows)
                added += 1
            elif response_status == "err":
                row.pop("p10_isolated_margin_intent", None)
                reason = str(result.get("response") or result.get("error") or "exchange_rejected")[:160]
                audit_grid_action(
                    "grid_p10_isolated_margin_rejected",
                    network=network, coin=coin, grid_id=row.get("id"),
                    amount_usdc=decimal_to_plain(GRID_P10_ISOLATED_MARGIN_INCREMENT),
                    margin_used_before=decimal_to_plain(margin_used), reason=reason,
                )
                save_server_batch(rows)
            else:
                intent["status"] = "unknown"
                save_server_batch(rows)
                pending_count += 1
                audit_grid_action(
                    "grid_p10_isolated_margin_unknown",
                    network=network, coin=coin, grid_id=row.get("id"),
                    amount_usdc=decimal_to_plain(GRID_P10_ISOLATED_MARGIN_INCREMENT),
                    margin_used_before=decimal_to_plain(margin_used),
                    response_status=str(response_status or "missing_status"),
                )

    if groups:
        print(
            "trail_worker: p10 isolated_margin "
            f"dex_groups={len(groups)} isolated_positions={scanned_isolated} added={added} "
            f"pending={pending_count} "
            f"skipped_budget={skipped_budget} skipped_grid={skipped_grid} errors={errors}"
        )
    return added, changed


def run_once(*, discover_positions: bool = False) -> None:
    from simple_hyper.rate_guard import RateGuard
    p2_cutoff = time.time()
    rows = load_server_batch()
    recovered_manual_p3 = lifecycle_reconcile_manual_p3_inbox(rows)
    if recovered_manual_p3:
        print(f"trail_worker: recovered manual P3 inbox acknowledgements={recovered_manual_p3}")
    rows, cancelled_grids_pruned = prune_cancelled_grid_rows(rows)
    cancelled_levels_pruned = prune_grid_level_history(rows)
    if cancelled_grids_pruned or cancelled_levels_pruned:
        save_server_batch(rows)
    discovery_clients: dict[str, tuple[Any, str, list[str]]] = {}
    if discover_positions:
        created = discover_position_grids(rows, discovery_clients)
        rows.extend(created)
        normalized = False
        for row in rows:
            if grid_row_recoverable_from_error(row) and row.get("target_position_value") != "0":
                row["target_position_value"] = "0"
                normalized = True
        if created or normalized:
            save_server_batch(rows)
        for row in created:
            audit_grid_action(
                "grid_created_from_position", network=row["network"], coin=row["coin"],
                grid_id=row["id"], gap_rate=row["gap_rate"],
            )
    lifecycle_prepare_economic_chain_ids(rows)
    active_trail_indexes = [
        index
        for index, row in enumerate(rows)
        if row.get("type") == "trail" and row.get("status") == "active"
    ]
    active_grid_indexes = [
        index
        for index, row in enumerate(rows)
        if grid_row_recoverable_from_error(row)
    ]
    random.shuffle(active_grid_indexes)
    if (
        not active_trail_indexes
        and not active_grid_indexes
        and not discover_positions
        and not lifecycle_manual_p3_inbox_has_pending()
    ):
        print("trail_worker: no active trail/grid orders")
        return

    mids_cache: dict[tuple[str, str], dict[str, Any]] = {}
    grid_cache: dict[str, Any] = {
        "rate_guard": RateGuard(),
        "p2_cutoff": p2_cutoff,
        "grid_rows": rows,
        "p2_durable_submissions": True,
        "p2_shared_leverage": True,
        "apply_fixed_grid_gap": discover_positions,
        "run_started_at": int(time.time()),
        "run_monotonic_started_at": time.monotonic(),
    }
    changed = lifecycle_initialize_p3_queue(rows, active_grid_indexes)
    chain_backfilled, chain_backfilled_by_status, chain_backfilled_by_coin = (
        lifecycle_backfill_economic_chain_ids(
            rows,
            active_grid_indexes,
            int(grid_cache["run_started_at"]),
        )
    )
    if chain_backfilled:
        save_server_batch(rows)
        audit_grid_action(
            "grid_economic_chain_id_backfill",
            count=chain_backfilled,
            by_status=chain_backfilled_by_status,
            by_coin=chain_backfilled_by_coin,
        )
        changed = False
    for index in active_trail_indexes:
        row = rows[index]
        try:
            grid_cache["api_stat_phase"] = "trail"
            grid_cache["api_stat_context"] = str(row.get("coin") or "-")
            network = str(row.get("network") or "mainnet")
            raw_coin = batch_row_raw_coin(row)
            dex = str(row.get("dex") or "")
            cache_key = (network, dex)
            if cache_key not in mids_cache:
                info, _exchange, account, _signer, _role = build_worker_clients(
                    grid_cache,
                    network,
                    float(row.get("timeout") or 20),
                    raw_coin,
                    need_exchange=False,
                )
                mids_cache[cache_key] = info.all_mids(dex)
                print(f"trail_worker: mids loaded {network}:{dex or 'default'} account={mask(account)}")
            mid_px = Decimal(str(mids_cache[cache_key][row["coin"]]))
            rows[index], row_changed = modify_trail_stop(row, mid_px, grid_cache)
            changed = changed or row_changed
            changed = save_worker_progress(rows, changed)
        except Exception as exc:
            transient_status = transient_error_status(exc)
            if transient_status is None:
                row["status"] = "error"
                row["error"] = str(exc)
            else:
                row["status"] = "active"
                row["last_error"] = str(exc)
                row["note"] = transient_note(transient_status)
                append_rate_limit_log(row, transient_status, exc)
            row["updated_at"] = int(time.time())
            rows[index] = row
            changed = True
            changed = save_worker_progress(rows, changed)

    def pump_p2_events() -> None:
        # The periodic worker already owns the batch lock. Drain only at
        # boundaries where no P3 pool or P5 pair is being iterated.
        from p2_stream_worker import inbox_path, process_one_locked
        from simple_hyper.p2_events import has_ready

        path = inbox_path()
        runtime = grid_cache.setdefault("p2_pump_runtime", {})
        deadline = time.monotonic() + 5
        for _ in range(3):
            outcome: dict[str, Any] = {}
            started = time.monotonic()
            try:
                processed = has_ready(path) and process_one_locked(
                    rows, sys.modules[__name__], path, outcome=outcome, runtime=runtime, cutoff=p2_cutoff
                )
            except Exception as exc:
                print(f"trail_worker: p2 inbox deferred={type(exc).__name__}")
                return
            if not processed:
                return
            grid_cache["p2_pump_count"] = int(grid_cache.get("p2_pump_count") or 0) + 1
            grid_cache["p2_pump_elapsed_ms"] = float(grid_cache.get("p2_pump_elapsed_ms") or 0) + (time.monotonic() - started) * 1000
            if outcome.get("refresh"):
                for name in ("open_orders", "user_states", "spot_user_states", "fills", "books", "mids",
                             "lifecycle_economic_chain_accounting", "lifecycle_economic_chain_fill_oids"):
                    grid_cache.pop(name, None)
                for info, _exchange, _account, _signer, _role in grid_cache.get("clients", {}).values():
                    clear_info_cache(info)
            if time.monotonic() >= deadline:
                return

    def process_grid_index(index: int, label: str) -> None:
        nonlocal changed
        row = rows[index]
        try:
            grid_cache["api_stat_context"] = str(row.get("coin") or "-")
            started_at = time.monotonic()
            rows[index], row_changed = maintain_grid(row, grid_cache)
            changed = changed or row_changed
            elapsed = time.monotonic() - started_at
            print(
                f"trail_worker: {label} {row.get('network', 'mainnet')}:{row.get('coin')} "
                f"open={len(grid_batch_open_oids(rows[index]))} elapsed={elapsed:.2f}s"
            )
            changed = save_worker_progress(rows, changed)

        except P2SubmissionUncertain as exc:
            grid_cache["p2_scan_failed"] = True
            print(f"trail_worker: {label} {row.get('coin')} {exc}")
            save_server_batch(rows)
            changed = False
        except Exception as exc:
            if grid_cache.get("grid_action_phase") == GRID_LIFECYCLE_PHASE_P2:
                grid_cache["p2_scan_failed"] = True
            transient_status = transient_error_status(exc)
            if transient_status is None:
                row["status"] = "error"
                row["error"] = str(exc)
            else:
                row["status"] = "active"
                row["last_error"] = str(exc)
                row["note"] = transient_note(transient_status)
                append_rate_limit_log(row, transient_status, exc)
            row["updated_at"] = int(time.time())
            rows[index] = row
            changed = True
            changed = save_worker_progress(rows, changed)

        if grid_cache["rate_guard"].tripped:
            save_server_batch(rows)
            raise WorkerRateLimited()

    p2_accounts = {
        (str(rows[i].get("network") or "mainnet"), str(rows[i].get("account") or "").lower())
        for i in active_grid_indexes
    }
    for phase in GRID_LIFECYCLE_PHASES:
        grid_cache["grid_action_phase"] = phase
        if phase == GRID_LIFECYCLE_PHASE_P2:
            from p2_stream_worker import inbox_path
            from simple_hyper.p2_events import scan_can_wait
            if scan_can_wait(inbox_path(), p2_accounts):
                print("trail_worker: p2 full scan deferred while stream is healthy")
                continue
        if phase == GRID_LIFECYCLE_PHASE_P3:
            if not lifecycle_p3_restore_allowed(grid_cache):
                if grid_cache.get("lifecycle_p1_cancelled"):
                    print("trail_worker: p3 restore skipped reason=p1_cancelled")
                    continue
                print(
                    "trail_worker: p3 restore skipped "
                    f"raw_deficit={raw_action_limit_deficit(grid_cache)} "
                    f"threshold={GRID_P3_MAX_RAW_DEFICIT}"
                )
                continue
            for index in sorted(active_grid_indexes):
                if lifecycle_p3_market_delisted(rows[index], grid_cache):
                    audit_grid_action(
                        "grid_p3_delisted_skipped",
                        coin=rows[index].get("coin"), grid_id=rows[index].get("id"),
                        pending_count=sum(
                            entry.get("status") in {GRID_MARGIN_STATUS, GRID_CHAIN_DEBT_STATUS}
                            for entry in rows[index].get("levels") or [] if isinstance(entry, dict)
                        ),
                        metadata_source="exchange_meta", is_delisted=True,
                    )
            pending_pool = lifecycle_p3_pending_pool(rows, sorted(active_grid_indexes), cache=grid_cache)
            grid_cache["lifecycle_p3_pending_pool"] = pending_pool
            for index, entry in pending_pool:
                if (
                    "lifecycle_p3_restore_budget" in grid_cache
                    and int(grid_cache.get("lifecycle_p3_restore_attempts") or 0)
                    >= int(grid_cache.get("lifecycle_p3_restore_budget") or 0)
                ):
                    break
                if int(grid_cache.get("lifecycle_p3_processed") or 0) >= GRID_P3_MAX_RESTORES_PER_RUN:
                    break
                grid_cache["lifecycle_p3_target"] = entry
                grid_cache["lifecycle_p3_processed"] = int(grid_cache.get("lifecycle_p3_processed") or 0) + 1
                process_grid_index(index, f"grid {phase}")
            grid_cache.pop("lifecycle_p3_target", None)
            grid_cache.pop("lifecycle_p3_pending_pool", None)
        else:
            # P5 only recenters queued P3 pairs; it has no active-order selection.
            for index in active_grid_indexes:
                process_grid_index(index, f"grid {phase}")
                # Keep emergency P0 and the P3 pool uninterrupted.
                if phase != GRID_LIFECYCLE_PHASE_P0:
                    pump_p2_events()
        if phase != GRID_LIFECYCLE_PHASE_P0:
            pump_p2_events()
        if phase == GRID_LIFECYCLE_PHASE_P2 and not grid_cache.get("p2_scan_failed"):
            from p2_stream_worker import inbox_path
            from simple_hyper.p2_events import mark_full_scan
            try:
                mark_full_scan(inbox_path(), p2_accounts)
            except Exception as exc:
                print(f"trail_worker: p2 scan marker deferred={type(exc).__name__}")
        if phase != GRID_LIFECYCLE_PHASE_P6:
            reconcile_cached_grid_open_orders(rows, active_grid_indexes, grid_cache)
        for info, _exchange, _account, _signer, _role in grid_cache.get("clients", {}).values():
            clear_info_cache(info)
        # Recompute state before each following phase. P2 now owns P5's
        # anomaly scan, so keep the P4 midpoint snapshot only for P4 itself.
        cache_names = ["books", "user_states", "spot_user_states", "fills"]
        if phase not in {GRID_LIFECYCLE_PHASE_P4, GRID_LIFECYCLE_PHASE_P8}:
            cache_names.append("mids")
        for cache_name in cache_names:
            grid_cache.pop(cache_name, None)
        # Keep our own open-order delta so a just-submitted child is not lost
        # before the exchange view catches up.

    # Refresh accounting lazily so exits include fills and P5 transfers from this run.
    grid_cache["grid_action_phase"] = "p9"
    grid_cache.pop("lifecycle_economic_chain_accounting", None)
    grid_cache.pop("lifecycle_economic_chain_fill_oids", None)
    p9_exited = lifecycle_p9_exit_closed_p3_orders(rows, active_grid_indexes, grid_cache)
    if p9_exited:
        changed = True
        print(f"trail_worker: p9 p3_natural_exits={p9_exited}")

    # Newly adopted orders enter the normal lifecycle next round.
    if discover_positions:
        p9_created_rows, p9_adopted = discover_untracked_open_order_grids(rows, discovery_clients)
        if p9_created_rows:
            rows.extend(p9_created_rows)
        if p9_created_rows or p9_adopted:
            changed = True
            print(
                f"trail_worker: p9 adopted={p9_adopted} "
                f"new_grids={len(p9_created_rows)}"
            )
    # Terminal requests are only materialized after every normal lifecycle
    # phase. P3 will see them on the next worker round, with no shared-state
    # write competing with a running worker.
    grid_cache["api_stat_context"] = "manual_p3_inbox"
    inbox_changed, inbox_applied, inbox_rejected, inbox_retries, inbox_details = (
        lifecycle_ingest_manual_p3_inbox(rows, grid_cache)
    )
    changed = changed or inbox_changed

    # P10 runs after all P0-P9 order and queue work. It only transfers available
    # perp collateral into an already-open isolated position; it sends no order.
    grid_cache["grid_action_phase"] = GRID_LIFECYCLE_PHASE_P10
    grid_cache["api_stat_context"] = "isolated_margin_topup"
    _p10_added, p10_changed = lifecycle_p10_topup_isolated_margin(
        rows, active_grid_indexes, grid_cache
    )
    changed = changed or p10_changed

    grid_cache["grid_action_phase"] = GRID_LIFECYCLE_PHASE_P11
    for key in ("mids", "user_states", "open_orders"):
        grid_cache.pop(key, None)
    for info, _exchange, _account, _signer, _role in grid_cache.get("clients", {}).values():
        clear_info_cache(info)
    for index in sorted(active_grid_indexes, key=lambda i: str(rows[i].get("coin") or "")):
        process_grid_index(index, "grid p11")
        pump_p2_events()
        if grid_cache.get("p11_executed"):
            break

    rows, pruned = prune_done_rows(rows)
    grid_history_pruned = prune_grid_level_history(rows)
    if changed or pruned or grid_history_pruned:
        save_server_batch(rows)
    try:
        inbox_settled = settle_requests(
            MANUAL_P3_INBOX_PATH,
            MANUAL_P3_INBOX_LOCK_PATH,
            applied_ids=inbox_applied,
            rejected=inbox_rejected,
            retry_errors=inbox_retries,
            now=int(time.time()),
        )
    except Exception as exc:
        inbox_settled = 0
        print(f"trail_worker: manual P3 inbox acknowledgement deferred: {type(exc).__name__}")
    for detail in inbox_details:
        try:
            audit_grid_action(
                "grid_manual_p3_inbox_imported",
                request_id=detail["request_id"],
                coin=detail["coin"],
                grid_id=detail["grid_id"],
                new_grid=detail["new_grid"],
                count=detail["count"],
                p3_queue_seq_start=detail["seq_start"],
                p3_queue_seq_end=detail["seq_end"],
                economic_chain_ids=detail["economic_chain_ids"],
            )
        except Exception as exc:
            print(f"trail_worker: manual P3 import audit write failed: {type(exc).__name__}")
    if inbox_applied or inbox_rejected or inbox_retries:
        print(
            "trail_worker: p9 manual_p3_inbox "
            f"imported={len(inbox_details)} recovered={len(inbox_applied) - len(inbox_details)} "
            f"rejected={len(inbox_rejected)} deferred={len(inbox_retries)} settled={inbox_settled}"
        )
    if grid_cache.get("p2_pump_count"):
        print(
            f"trail_worker: p2_pump count={grid_cache['p2_pump_count']} "
            f"elapsed_ms={grid_cache['p2_pump_elapsed_ms']:.1f}"
        )
    emit_worker_api_stats(grid_cache)


def main() -> None:
    from simple_hyper.p2_coordination import periodic_gate

    SERVER_BATCH_PATH.touch(exist_ok=True)
    with periodic_gate(SERVER_BATCH_PATH.parent / "p2-periodic.lock") as priority:
        if not priority:
            print("trail_worker: previous periodic run still active, skipping")
            return
        with server_batch_lock(blocking=True):
            try:
                run_once(discover_positions=True)
            except WorkerRateLimited:
                print("trail_worker: consecutive HTTP 429; checkpoint saved, ending round", flush=True)


if __name__ == "__main__":
    main()
