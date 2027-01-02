import json
import math
import tempfile
import time
import unittest
from argparse import Namespace
from copy import deepcopy
from decimal import Decimal
from pathlib import Path
from unittest.mock import Mock, patch

from hl_order import (
    GRID_TARGET_ORDERS_PER_SIDE,
    append_server_batch_or_cancel_orders,
    asset_requires_isolated_margin,
    build_grid_batch_row,
    build_grid_orders,
    cancel_order,
    ensure_no_duplicate_grid_batch,
    grid_avg_bounds,
    grid_avg_multiplier,
    grid_avg_size_pair,
    grid_avg_topup_params,
    grid_limit_display,
    grid_order_allowed_by_max,
    grid_order_should_reduce_only,
    format_grid_detail_rows,
    format_p3_queue_rows,
    format_server_batch_rows,
    grid_query_avg_summary,
    grid_account_legacy_pause_total,
    grid_query_rows,
    is_cumulative_action_limit_text as hl_order_is_cumulative_action_limit_text,
    is_auto_grid_gap,
    modify_grid_batch_order,
    print_account_metrics,
    order_result_is_retryable_action_limit,
    p2_dynamic_gap_multiplier,
    refresh_grid_row_strategy_params,
    reversed_grid_strategy_values,
    resolve_grid_spacing,
    save_server_batch,
    submit_with_action_limit_retry,
    spot_usdc_withdrawable,
    successful_cancel_oids,
    unified_account_leverage_from_snapshots,
    update_order_leverage,
    user_action_rate_limit_metrics,
)
from trail_worker import (
    GRID_P3_P7_DEFERRED_STATUS,
    GridActionBudgetUnavailable,
    WorkerApiProxy,
    active_grid_oids,
    action_limit_p1_budget_for_deficit,
    action_limit_p1_budget_for_headroom,
    action_limit_p1_budget_remaining,
    account_withdrawable_pause_active,
    account_withdrawable_pause_phase,
    account_withdrawable_reduce_only,
    claim_withdrawable_pause_entry,
    batch_row_raw_coin,
    build_grid_panic_reduce_order,
    build_grid_limit_chase_market_order,
    cancel_grid_entries_with_p1_budget,
    cancel_grid_entries,
    clear_stale_grid_margin_pauses,
    clear_grid_side_cap_entries,
    consume_action_limit_headroom,
    consume_action_limit_p1_budget,
    apply_grid_add_risk_brake,
    dense_grid_entries,
    defer_paused_grid_restore_if_crossing,
    enable_action_limit_p1_budget,
    emit_worker_api_stats,
    grid_panic_ratio,
    grid_panic_ratio_threshold,
    grid_row_recoverable_from_error,
    grid_active_cap_restore_allowed,
    grid_active_cap_pause_candidates,
    replacement_active_cap_submit_allowed,
    grid_limit_chase_direction,
    grid_position_opposes_limit_target,
    grid_margin_pause_active,
    grid_bypassed_replacement_margin_pause_candidates,
    grid_missing_recovery_allowed,
    grid_near_far_add_risk_allowed,
    grid_near_far_rebalance_pair,
    grid_order_status_is_cancelled,
    grid_order_status_partial_fill_size,
    find_current_position_from_state,
    is_cancel_terminal_race_text,
    is_cumulative_action_limit_text,
    is_min_order_value_error_text,
    grid_order_entry,
    grid_order_allowed_by_max_or_survival,
    grid_replacement_rebalance_pair,
    grid_reduce_only_capacity_available,
    grid_reduce_only_canceled_restore_without_reduce_only,
    grid_roe_add_risk_allowed,
    grid_roe_for_position_value,
    grid_latest_replacement_roe_allowed,
    grid_roe_pause_candidates,
    grid_roe_restore_allowed,
    grid_risk_density_pause_candidates,
    grid_risk_density_restore_allowed,
    grid_target_orders_per_side,
    grid_survival_slot_available,
    maintain_grid,
    lifecycle_active_price_too_close,
    lifecycle_birth_twin_orders,
    lifecycle_backfill_economic_chain_ids,
    lifecycle_limit_return_force_non_reduce_only,
    lifecycle_mark_deferred_or_discarded,
    lifecycle_materialize_birth_intent,
    lifecycle_migrate_oversized_p8_debts,
    lifecycle_prepare_economic_chain_ids,
    lifecycle_p3_pending_pool,
    lifecycle_p3_p7_projection,
    lifecycle_p3_failure_is_unknown,
    lifecycle_p3_restore_budget,
    lifecycle_p3_restore_allowed,
    lifecycle_accumulate_p8_partial_debt,
    lifecycle_process_p8,
    lifecycle_process_p5_restructure,
    lifecycle_p7_debt_value,
    lifecycle_p7_farthest_pair,
    lifecycle_p5_restructure_priority_indexes,
    lifecycle_p7_candidate,
    lifecycle_p9_order_score,
    lifecycle_reconcile_birth_intents,
    lifecycle_row_account_key,
    lifecycle_process_anomalies,
    lifecycle_p0_reduce_candidate,
    lifecycle_p0_reconcile_existing_chain_reductions,
    lifecycle_assign_p3_queue_seq_by_position,
    lifecycle_process_fills,
    lifecycle_p8_fill_size_for_chain,
    lifecycle_replacement_from_fill,
    lifecycle_submit_limit_chase,
    lifecycle_submit_order,
    lifecycle_terminal_candidate,
    lifecycle_fill_price_size,
    lifecycle_unified_account_leverage,
    new_economic_chain_id,
    lifecycle_context,
    migrate_grid_lifecycle,
    mark_missing_order_confirmed_open,
    mark_pending_cancel_confirmed_cancelled,
    mark_withdrawable_protected_restore_submitted,
    next_outward_grid_price,
    modify_trail_stop,
    move_grid_order_away_from_active,
    near_grid_orders_if_stale,
    next_depth_order,
    noncritical_grid_work_allowed,
    oldest_active_non_reduce_only_grid_entry,
    normalize_margin_paused_replacement,
    panic_reversal_order_from_reduce,
    limit_chase_replacement_order_from_market,
    pause_refresh_reduce_only_replacement,
    pause_reduce_only_canceled_entry,
    pause_grid_order_for_action_limit,
    pause_grid_margin_side,
    pause_grid_margin_side_entries,
    pending_cancel_rate,
    pending_cancel_overflow_candidates,
    prepare_grid_cancel_entries,
    pause_skipped_account_margin_replacement,
    paused_replacement_restore_entries_near_first,
    paused_only_grid_price_blocker,
    precheck_action_limit,
    prune_cancelled_grid_rows,
    prune_add_risk_brake_state,
    preserve_replacement_order,
    prune_grid_levels,
    regrid_dense_entries,
    reserve_grid_exchange_actions,
    raw_action_limit_deficit,
    record_worker_api_timing,
    replacement_order_from_fill,
    restore_pending_cancel_entries,
    run_once,
    run_grid_limit_chase_p3,
    skip_stale_grid_recovery,
    skip_unknown_oid_grid_recovery,
    submit_grid_panic_pair,
    submit_grid_order_entry,
    trim_excess_grid_entries,
    withdrawable_protected_paused_restore,
    withdrawable_protected_restore_submission_available,
    GRID_ACTION_LIMIT_PAUSE_STATUS,
    GRID_PENDING_CANCEL_STATUS,
    GRID_ROE_PAUSE_STATUS,
    GRID_ACTION_PHASE_P0,
    GRID_ACTION_PHASE_P1_WITHDRAWABLE,
    GRID_ACTION_PHASE_P2,
    GRID_CHAIN_DEBT_STATUS,
    GRID_LIFECYCLE_PHASE_P5,
    GRID_LIFECYCLE_PHASE_P6,
    GRID_LIFECYCLE_PHASE_P7,
    GRID_P8_REACCUMULATE_STATUS,
    GRID_MARGIN_STATUS,
    grid_entries_fit_within_max,
    grid_entries_near_first_per_side,
    grid_nearest_non_crossing_paused_entries,
    grid_entry_timestamp_ms,
)


class GridAvgTests(unittest.TestCase):
    def test_backfill_economic_chain_ids_is_fixed_width_stable_and_idempotent(self) -> None:
        existing = "old-chain-id-must-not-change"
        rows = [{
            "id": "grid-a",
            "coin": "BTC",
            "levels": [
                {"status": "active", "oid": 11},
                {
                    "status": GRID_CHAIN_DEBT_STATUS,
                    "birth_intent_cloid": "0xabc",
                    "p3_queue_seq": 7,
                },
                {
                    "status": GRID_CHAIN_DEBT_STATUS,
                    "birth_intent_cloid": "0xabc",
                    "p3_queue_seq": 70,
                },
                {"status": GRID_MARGIN_STATUS, "p9_source_oid": 22, "p3_queue_seq": 8},
                {"status": GRID_CHAIN_DEBT_STATUS, "p3_queue_seq": 9},
                {"status": "active", "oid": 33, "economic_chain_id": existing},
                {"status": "legacy_pause", "p3_queue_seq": 10},
            ],
        }]

        total, by_status, by_coin = lifecycle_backfill_economic_chain_ids(rows, [0], 123)

        self.assertEqual(total, 5)
        self.assertEqual(
            by_status,
            {"active": 1, GRID_CHAIN_DEBT_STATUS: 3, GRID_MARGIN_STATUS: 1},
        )
        self.assertEqual(by_coin, {"BTC": 5})
        generated = [entry["economic_chain_id"] for entry in rows[0]["levels"][:5]]
        self.assertEqual(len(set(generated)), 4)
        self.assertEqual(generated[1], generated[2])
        for chain_id in generated:
            self.assertRegex(chain_id, r"^C[0-9]{10}[A-Za-z]{4}$")
        self.assertEqual(rows[0]["levels"][5]["economic_chain_id"], existing)
        self.assertNotIn("economic_chain_id", rows[0]["levels"][6])
        self.assertEqual(rows[0]["economic_chain_id_backfilled_count"], 5)

        again = lifecycle_backfill_economic_chain_ids(rows, [0], 124)

        self.assertEqual(again, (0, {}, {}))
        self.assertEqual(rows[0]["economic_chain_id_backfilled_count"], 5)
        self.assertEqual(
            [entry["economic_chain_id"] for entry in rows[0]["levels"][:5]],
            generated,
        )

    def test_new_economic_chain_id_retries_only_this_run_duplicates(self) -> None:
        lifecycle_prepare_economic_chain_ids([])
        letters = list("AAAA" "AAAA" "BBBB")
        with (
            patch("trail_worker.time.time", return_value=1785580200),
            patch("trail_worker.secrets.choice", side_effect=letters),
        ):
            first = new_economic_chain_id()
            second = new_economic_chain_id()

        self.assertEqual(first, "C2608011830AAAA")
        self.assertEqual(second, "C2608011830BBBB")

    def test_finite_chain_migration_maps_active_to_zero_and_paused_to_legacy_one(self) -> None:
        row = {
            "levels": [
                {"side": "buy", "status": "active", "oid": 1, "replace_never_cancel": True},
                {"side": "sell", "status": "paused_margin", "oid": None},
                {"side": "buy", "status": "filled", "oid": 2, "fill": {"px": "99", "sz": "1"}},
                {
                    "side": "sell", "status": "filled", "oid": 3, "replacement_pending": True,
                    "fill": {"px": "101", "sz": "1"},
                },
            ],
            "target_orders_per_side": 16,
            "margin_pauses": {"buy": {}},
        }

        self.assertTrue(migrate_grid_lifecycle(row, 123))

        self.assertEqual(row["grid_lifecycle_version"], 2)
        self.assertEqual(row["levels"][0]["grid_leg"], 0)
        self.assertEqual(row["levels"][0]["iteration"], 0)
        self.assertEqual(row["levels"][0]["status"], "active")
        self.assertNotIn("replace_never_cancel", row["levels"][0])
        self.assertEqual(row["levels"][1]["grid_leg"], 1)
        self.assertEqual(row["levels"][1]["iteration"], 0)
        self.assertEqual(row["levels"][1]["status"], "legacy_pause")
        self.assertEqual(row["levels"][1]["legacy_pause_status"], "paused_margin")
        self.assertEqual(len(row["levels"]), 3)
        self.assertEqual(row["levels"][2]["oid"], 3)
        self.assertEqual(row["levels"][2]["iteration"], 0)
        self.assertTrue(row["levels"][2]["replacement_pending"])
        self.assertNotIn("target_orders_per_side", row)
        self.assertNotIn("margin_pauses", row)

    def test_finite_chain_migration_canonicalizes_legacy_position_modes_to_limit(self) -> None:
        cases = [
            ("abs", "0", "100", "-100", "100"),
            ("long", "50", "400", "50", "400"),
            ("short", "50", "400", "-400", "-50"),
        ]
        for mode, minimum, maximum, expected_minimum, expected_maximum in cases:
            with self.subTest(mode=mode):
                row = {
                    "grid_lifecycle_version": 2,
                    "position_limit_mode": mode,
                    "min_position_value": minimum,
                    "max_position_value": maximum,
                    "levels": [],
                }

                self.assertTrue(migrate_grid_lifecycle(row, 123))
                self.assertEqual(row["position_limit_mode"], "limit")
                self.assertEqual(row["min_position_value"], expected_minimum)
                self.assertEqual(row["max_position_value"], expected_maximum)
                self.assertFalse(migrate_grid_lifecycle(row, 124))

    def test_p2_does_not_turn_terminal_filled_history_into_chain_debt(self) -> None:
        historical = {
            "side": "buy", "is_buy": True, "status": "filled", "oid": 1,
            "grid_leg": 0, "fill": {"px": "100", "sz": "1"},
        }
        row = {"levels": [historical]}

        submitted, changed = lifecycle_process_fills(row, {}, {})

        self.assertEqual(submitted, 0)
        self.assertFalse(changed)
        self.assertEqual(row["levels"], [historical])

    def test_finite_chain_replacement_toggles_grid_leg_from_actual_fill(self) -> None:
        row = {"gap_rate": "0.01", "base_buy_size": "1", "base_sell_size": "1", "min_order_value": "10"}
        asset = {"szDecimals": 2, "maxLeverage": 20}
        source = {
            "side": "buy",
            "is_buy": True,
            "grid_leg": 0,
            "iteration": 4,
            "fill": {"px": "100", "sz": "0.4"},
        }

        first = lifecycle_replacement_from_fill(
            row, "BTC", asset, source, Decimal("0"), Decimal("0")
        )
        self.assertIsNotNone(first)
        self.assertEqual(first["side"], "sell")
        self.assertEqual(first["price"], "101")
        self.assertEqual(first["size"], "0.4")
        self.assertEqual(first["grid_leg"], 1)
        self.assertEqual(first["iteration"], 4)

        first["fill"] = {"px": "101", "sz": "0.4"}
        second = lifecycle_replacement_from_fill(
            row, "BTC", asset, first, Decimal("0"), Decimal("0")
        )
        self.assertIsNotNone(second)
        self.assertEqual(second["side"], "buy")
        self.assertEqual(second["grid_leg"], 0)
        self.assertEqual(second["iteration"], 4)

    def test_confirmed_resting_fill_uses_saved_limit_when_history_is_truncated(self) -> None:
        entry = {
            "oid": 123,
            "price": "100",
            "size": "0.4",
            "status": "filled",
            "replacement_pending": True,
            "last_submit_status": {"resting": {"oid": 123}},
        }

        self.assertEqual(
            lifecycle_fill_price_size(entry),
            (Decimal("100"), Decimal("0.4")),
        )

    def test_unconfirmed_crossing_fill_does_not_use_saved_limit(self) -> None:
        entry = {
            "oid": 123,
            "price": "100",
            "size": "0.4",
            "status": "filled",
            "replacement_pending": True,
            "last_submit_status": {"filled": {"oid": 123}},
        }

        self.assertEqual(
            lifecycle_fill_price_size(entry),
            (None, Decimal("0.4")),
        )

    def test_chain_exit_requires_confirmed_flat_nonnegative_pnl(self) -> None:
        unfinished = {"grid_leg": 1}
        unknown_completed = {"grid_leg": 0}

        self.assertEqual(lifecycle_mark_deferred_or_discarded(unfinished, 123, "Insufficient margin"), "margin")
        self.assertEqual(unfinished["status"], "margin")
        self.assertEqual(lifecycle_mark_deferred_or_discarded(unknown_completed, 123, "Insufficient margin"), "margin")
        self.assertEqual(unknown_completed["status"], "margin")

        confirmed_completed = {"grid_leg": 0, "economic_chain_id": "CHAIN-FLAT"}
        with (
            patch("trail_worker.lifecycle_chain_net_size", return_value=Decimal("0")),
            patch("trail_worker.lifecycle_chain_profit_for_exit", return_value=Decimal("0")),
        ):
            result = lifecycle_mark_deferred_or_discarded(
                confirmed_completed, 124, "Insufficient margin", {}, current_mid=Decimal("100")
            )
        self.assertEqual(result, "discarded")
        self.assertEqual(confirmed_completed["status"], "discarded")

        non_margin_debt = {"grid_leg": 1}
        self.assertEqual(
            lifecycle_mark_deferred_or_discarded(non_margin_debt, 125, "temporary network failure"),
            GRID_CHAIN_DEBT_STATUS,
        )
        self.assertEqual(non_margin_debt["status"], GRID_CHAIN_DEBT_STATUS)

    def test_finite_chain_terminal_candidate_excludes_reduce_only_and_uses_oldest(self) -> None:
        rows = [{
            "type": "grid", "status": "active", "network": "mainnet", "account": "0xabc", "dex": "",
            "levels": [
                {"side": "sell", "status": "active", "oid": 1, "grid_leg": 0, "reduce_only": True, "submitted_at": 1},
                {"side": "buy", "status": "active", "oid": 2, "grid_leg": 0, "reduce_only": False, "submitted_at": 3},
                {"side": "sell", "status": "active", "oid": 4, "grid_leg": 0, "reduce_only": False, "submitted_at": 4},
                {"side": "buy", "status": "active", "oid": 3, "grid_leg": 1, "reduce_only": False, "submitted_at": 2},
            ],
        }]

        def chain_net_size(entry: dict, _cache: dict) -> Decimal:
            return Decimal("1") if entry.get("grid_leg") == 1 else Decimal("0")

        with patch("trail_worker.lifecycle_chain_net_size", side_effect=chain_net_size):
            candidate = lifecycle_terminal_candidate(rows, "mainnet", "0xabc")

        self.assertIsNotNone(candidate)
        self.assertEqual(candidate[1]["oid"], 2)

    def test_finite_chain_terminal_candidate_returns_none_for_reduce_only_orders(self) -> None:
        rows = [{
            "type": "grid", "status": "active", "network": "mainnet", "account": "0xabc", "dex": "",
            "levels": [
                {"side": "buy", "status": "active", "oid": 1, "grid_leg": 0, "reduce_only": True, "submitted_at": 1},
                {"side": "sell", "status": "active", "oid": 2, "grid_leg": 0, "reduce_only": True, "submitted_at": 2},
            ],
        }]

        self.assertIsNone(lifecycle_terminal_candidate(rows, "mainnet", "0xabc"))

    def test_p10_never_cancel_order_is_excluded_from_p1(self) -> None:
        rows = [{
            "type": "grid", "status": "active", "network": "mainnet", "account": "0xabc",
            "levels": [{
                "side": "buy", "status": "active", "oid": 1, "grid_leg": 0,
                "reduce_only": False, "p10_never_cancel": True, "submitted_at": 1,
            }],
        }]

        self.assertIsNone(lifecycle_terminal_candidate(rows, "mainnet", "0xabc"))


    def test_cancelled_p6_preserves_legacy_pause_records(self) -> None:
        def run(withdrawable: Decimal) -> tuple[dict, int]:
            row = {
                "type": "grid", "status": "active", "grid_lifecycle_version": 2,
                "network": "mainnet", "account": "0xabc", "coin": "BTC",
                "gap_rate": "0.01",
                "levels": [
                    {"side": "buy", "is_buy": True, "status": "legacy_pause", "price": "99", "grid_leg": 1},
                    {"side": "sell", "is_buy": False, "status": "legacy_pause", "price": "102", "grid_leg": 1},
                ],
            }
            ctx = {
                "network": "mainnet", "account": "0xabc", "coin": "BTC",
                "asset": {"szDecimals": 2, "maxLeverage": 20}, "exchange": object(),
                "info": object(), "now": 123, "now_ms": 123000,
                "position_size": Decimal("0"), "position_value": Decimal("0"),
                "current_mid": Decimal("100"), "best_bid": Decimal("99.9"), "best_ask": Decimal("100.1"),
                "withdrawable": withdrawable, "liquidation_px": None,
                "open_orders": [], "open_oids": set(), "fills_by_oid": {},
            }

            with (
                patch("trail_worker.lifecycle_context", return_value=ctx),
                patch("trail_worker.lifecycle_submit_order") as submit_mock,
            ):
                maintain_grid(row, {"grid_action_phase": "p6_legacy_pause", "grid_rows": [row]})
            return row, submit_mock.call_count

        row, submits = run(Decimal("3.01"))
        self.assertEqual(submits, 0)
        self.assertEqual(row["legacy_pause_remaining"], 2)
        self.assertEqual(len(row["levels"]), 2)

    def test_finite_chain_account_quota_is_shared_across_dexes(self) -> None:
        default = {"account": "0xAbC", "dex": ""}
        xyz = {"account": "0xabc", "dex": "xyz"}

        self.assertEqual(
            lifecycle_row_account_key(default, "mainnet", "fallback"),
            lifecycle_row_account_key(xyz, "mainnet", "fallback"),
        )

    def test_terminal_candidate_requires_chain_accounting_then_selects_across_dexes(self) -> None:
        default = {
            "type": "grid", "status": "active", "network": "mainnet", "account": "0xabc", "dex": "",
            "levels": [{"status": "active", "side": "buy", "oid": 2, "grid_leg": 0, "reduce_only": False, "submitted_at": 3}],
        }
        xyz = {
            "type": "grid", "status": "active", "network": "mainnet", "account": "0xabc", "dex": "xyz",
            "levels": [{"status": "active", "side": "sell", "oid": 4, "grid_leg": 0, "reduce_only": False, "submitted_at": 1}],
        }

        rows = [default, xyz]
        self.assertIsNone(lifecycle_terminal_candidate(rows, "mainnet", "0xabc"))
        with patch("trail_worker.lifecycle_chain_net_size", return_value=Decimal("0")):
            candidate = lifecycle_terminal_candidate(rows, "mainnet", "0xabc")

        self.assertIs(candidate[0], xyz)
        self.assertEqual(candidate[1]["oid"], 4)

    def test_p1_waits_for_cross_dex_candidate_own_context(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.requests = []

            def bulk_cancel(self, requests):
                self.requests.extend(requests)
                return {
                    "status": "ok",
                    "response": {"data": {"statuses": ["success"]}},
                }

        ustech = {
            "type": "grid", "status": "active", "grid_lifecycle_version": 2,
            "network": "mainnet", "account": "0xabc", "dex": "mkts", "coin": "mkts:USTECH",
            "levels": [],
        }
        jpy_entry = {
            "side": "buy", "status": "active", "oid": 9, "grid_leg": 0,
            "reduce_only": False, "submitted_at": 1,
        }
        jpy = {
            "type": "grid", "status": "active", "grid_lifecycle_version": 2,
            "network": "mainnet", "account": "0xabc", "dex": "xyz", "coin": "xyz:JPY",
            "levels": [jpy_entry],
        }
        mkts_exchange = FakeExchange()
        xyz_exchange = FakeExchange()
        info = Mock()
        info.user_state.return_value = {"assetPositions": []}
        cache = {
            "grid_action_phase": "p1", "grid_rows": [ustech, jpy],
            "action_limit_headroom": 100,
        }

        def context_for(row, _cache):
            return {
                "network": "mainnet", "account": "0xabc", "coin": row["coin"],
                "asset": {"szDecimals": 2, "maxLeverage": 20},
                "exchange": mkts_exchange if row is ustech else xyz_exchange,
                "info": info, "dex": row["dex"], "now": 123, "now_ms": 123000,
                "position_size": Decimal("0"), "position_value": Decimal("0"),
                "current_mid": Decimal("100"), "best_bid": Decimal("99.9"),
                "best_ask": Decimal("100.1"), "withdrawable": Decimal("0.99"),
                "liquidation_px": None, "open_orders": [], "open_oids": {9},
                "fills_by_oid": {},
            }

        with (
            patch("trail_worker.lifecycle_chain_net_size", return_value=Decimal("0")),
            patch("trail_worker.lifecycle_context", side_effect=context_for),
        ):
            maintain_grid(ustech, cache)
            self.assertEqual(mkts_exchange.requests, [])
            self.assertEqual(cache["lifecycle_p1_accounts"], set())
            maintain_grid(jpy, cache)

        self.assertEqual(xyz_exchange.requests, [{"coin": "xyz:JPY", "oid": 9}])
        self.assertEqual(len(jpy["levels"]), 1)
        self.assertEqual(jpy_entry["status"], GRID_CHAIN_DEBT_STATUS)
        self.assertEqual(jpy_entry["p3_queue_reason"], "P1 撤单释放保证金，原单排队恢复")
        info.user_state.assert_called_once_with("0xabc", dex="xyz")
        self.assertTrue(cache["lifecycle_p1_cancelled"])

    def test_p1_live_context_threshold_direction_and_confirmed_cancel_only(self) -> None:
        for balance, position, success, expected_seq in (
            ("1", "-0.5", True, None),
            ("1.01", "-0.5", True, None),
            ("0.999", "-0.5", True, 3),
            ("0", "0.5", True, 10),
            ("0.5", None, True, 10),
            ("0.5", "-0.5", False, None),
            ("0.5", "invalid", True, None),
        ):
            with self.subTest(balance=balance, position=position, success=success):
                info, exchange = Mock(), Mock()
                info.meta.return_value = {"universe": [{"name": "BTC", "szDecimals": 5, "maxLeverage": 20}]}
                info.spot_user_state.return_value = {"balances": [{"token": 0, "total": balance, "hold": "0"}]}
                info.user_state.return_value = {"assetPositions": [] if position is None else [
                    {"position": {"coin": "BTC", "szi": position}}]}
                exchange.bulk_cancel.return_value = {"status": "ok", "response": {"data": {
                    "statuses": ["success" if success else {"error": "not cancelled"}]}}}
                entry = {"oid": 7, "status": "active", "side": "sell", "size": "0.01",
                         "price": "49000", "economic_chain_id": "chain-A", "grid_leg": 0}
                row = {"type": "grid", "status": "active", "grid_lifecycle_version": 2,
                       "coin": "BTC", "account": "acct", "position_size": "0",
                       "levels": [entry, {"status": GRID_CHAIN_DEBT_STATUS, "p3_queue_seq": 4},
                                  {"status": GRID_CHAIN_DEBT_STATUS, "p3_queue_seq": 9}]}
                cache = {"grid_action_phase": "p1", "grid_rows": [row], "action_limit_headroom": 20000}
                with (
                    patch("trail_worker.build_clients", return_value=(info, exchange, "acct", "signer", {})),
                    patch("trail_worker.precheck_action_limit"),
                    patch("trail_worker.lifecycle_chain_net_size", return_value=Decimal("0")),
                    patch("trail_worker.audit_grid_action"),
                ):
                    maintain_grid(row, cache)
                self.assertEqual(info.user_state.call_count, int(Decimal(balance) < 1))
                self.assertEqual(exchange.bulk_cancel.call_count, int(Decimal(balance) < 1 and position != "invalid"))
                self.assertEqual(entry.get("p3_queue_seq"), expected_seq)
                self.assertEqual(entry["status"], GRID_CHAIN_DEBT_STATUS if expected_seq else "active")
                self.assertEqual(entry["oid"], None if expected_seq else 7)
                self.assertEqual((entry["economic_chain_id"], entry["size"]), ("chain-A", "0.01"))
                self.assertEqual(lifecycle_p3_restore_allowed(cache), expected_seq is None)

    def test_raw_deficit_preserves_negative_headroom(self) -> None:
        self.assertEqual(raw_action_limit_deficit({"action_limit_headroom": 101}), -101)
        self.assertEqual(raw_action_limit_deficit({"action_limit_raw_deficit": 3, "action_limit_error": "hit"}), 3)

    def test_lifecycle_spacing_only_counts_active_orders(self) -> None:
        row = {
            "gap_rate": "0.01",
            "levels": [
                {"side": "buy", "status": "legacy_pause", "price": "99.5"},
                {"side": "buy", "status": "active", "price": "98"},
            ],
        }
        self.assertFalse(lifecycle_active_price_too_close(row, "buy", Decimal("100")))
        row["levels"][1]["price"] = "99.5"
        self.assertTrue(lifecycle_active_price_too_close(row, "buy", Decimal("100")))

    def test_p2_replaces_filled_leg_and_removes_source(self) -> None:
        class FakeInfo:
            def __init__(self):
                self.book_calls = 0

            def l2_snapshot(self, coin):
                self.book_calls += 1
                return {"levels": [[{"px": "99.9"}], [{"px": "100.1"}]]}

        class FakeExchange:
            def order(self, coin, is_buy, size, price, order_type, reduce_only=False):
                self.request = (coin, is_buy, size, price, order_type, reduce_only)
                return {"status": "ok", "response": {"data": {"statuses": [{"resting": {"oid": 22}}]}}}

        source = {
            "side": "buy", "is_buy": True, "status": "filled", "replacement_pending": True,
            "grid_leg": 0, "iteration": 0, "fill": {"px": "100", "sz": "0.4"}, "price": "99", "size": "0.4",
        }
        row = {"gap_rate": "0.01", "min_order_value": "10", "base_buy_size": "0.4", "base_sell_size": "0.4", "levels": [source]}
        exchange = FakeExchange()
        info = FakeInfo()
        ctx = {
            "network": "mainnet", "coin": "BTC", "asset": {"szDecimals": 2, "maxLeverage": 20}, "exchange": exchange,
            "now": 123, "position_size": Decimal("1"), "current_mid": Decimal("100"),
            "best_bid": None, "best_ask": None, "open_orders": [],
            "open_oids": set(), "fills_by_oid": {}, "info": info, "account": "0xabc",
        }

        count, changed = lifecycle_process_fills(row, ctx, {"action_limit_headroom": 100})

        self.assertTrue(changed)
        self.assertEqual(count, 1)
        self.assertEqual(len(row["levels"]), 1)
        child = row["levels"][0]
        self.assertEqual(child["grid_leg"], 1)
        self.assertEqual(child["iteration"], 1)
        self.assertEqual(child["side"], "sell")
        self.assertEqual(child["status"], "active")
        self.assertTrue(exchange.request[-1])
        self.assertEqual(info.book_calls, 1)

    def test_p2_periodic_clipped_close_uses_execution_and_preserves_chain(self):
        source = {"oid": 9, "side": "sell", "is_buy": False, "status": "active", "grid_leg": 1,
                  "economic_chain_id": "chain", "reduce_only": True, "size": "0.3", "price": "100"}
        row = {"gap_rate": "0.01", "min_order_value": "10", "levels": [source]}
        response = {"status": "order", "order": {"status": "filled", "statusTimestamp": 1001,
                    "order": {"oid": 9, "coin": "BTC", "side": "A", "origSz": "0.3",
                              "sz": "0", "reduceOnly": True}}}
        trade = {"oid": 9, "coin": "BTC", "side": "A", "tid": 23, "time": 1001, "px": "100",
                 "sz": "0.2", "startPosition": "0.2", "dir": "Close Long", "fee": "0.01"}
        ctx = {"network": "mainnet", "coin": "BTC", "asset": {"szDecimals": 2, "maxLeverage": 20},
               "now": 123, "position_size": Decimal("0"), "current_mid": Decimal("100"),
               "best_bid": None, "best_ask": None, "open_orders": [], "order_status_by_oid": {9: response},
               "open_oids": set(), "fills_by_oid": {}, "info": Mock(), "account": "a", "exchange": Mock()}
        cache = {"p2_durable_submissions": True}
        with patch("p2_stream_worker.local_ledger_fills", return_value=[trade]), \
             patch("p2_stream_worker.local_event_fills", return_value=[trade]), \
             patch("p2_stream_worker.shared_repair_fills") as repair, \
             patch("p2_stream_worker.record_fills_in_ledger") as ledger, \
             patch("trail_worker.lifecycle_chain_net_size_before_order", return_value=Decimal("0.3")), \
             patch("trail_worker.lifecycle_ensure_context_book"), patch("trail_worker.audit_grid_action"), \
             patch("trail_worker.lifecycle_submit_order", return_value="submitted") as submit:
            self.assertEqual(lifecycle_process_fills(row, ctx, cache), (1, True))
            self.assertEqual(lifecycle_process_fills(row, ctx, cache, {9}), (0, False))
        repair.assert_not_called()
        ledger.assert_called_once()
        self.assertEqual(ledger.call_args.args[2], [trade])
        submit.assert_called_once()
        child, = row["levels"]
        self.assertEqual((child["side"], child["size"], child["source_oid"]), ("buy", "0.2", 9))
        self.assertEqual(child["economic_chain_id"], "chain")
        self.assertEqual(child["grid_leg"], 1)  # Account flat does not imply chain flat.
        self.assertNotIn("p8_partial_debts", row)
        self.assertNotIn("partial_unfilled_size", source)

    def test_p2_replacement_keeps_bundle_chain_manifest(self) -> None:
        class FakeInfo:
            def l2_snapshot(self, coin):
                return {"levels": [[{"px": "99.9"}], [{"px": "100.1"}]]}

        class FakeExchange:
            def order(self, *args, **kwargs):
                return {"status": "ok", "response": {"data": {"statuses": [{"resting": {"oid": 33}}]}}}

        source = {
            "side": "buy", "is_buy": True, "status": "filled", "replacement_pending": True,
            "economic_chain_id": "chain-a", "grid_leg": 0, "iteration": 3,
            "fill": {"px": "100", "sz": "0.4"}, "price": "99", "size": "0.4",
            "p8_bundle_id": "bundle-1",
            "p8_chain_allocations": [
                {"economic_chain_id": "chain-a", "size": "0.15", "grid_leg": 0, "iteration": 2},
                {"economic_chain_id": "chain-b", "size": "0.25", "grid_leg": 0, "iteration": 5},
            ],
        }
        row = {
            "gap_rate": "0.01", "min_order_value": "10", "base_buy_size": "0.4",
            "base_sell_size": "0.4", "levels": [source],
        }
        ctx = {
            "network": "mainnet", "coin": "BTC", "asset": {"szDecimals": 2, "maxLeverage": 20},
            "exchange": FakeExchange(), "now": 123, "position_size": Decimal("1"),
            "position_value": Decimal("100"), "current_mid": Decimal("100"),
            "best_bid": None, "best_ask": None, "open_orders": [], "open_oids": set(),
            "fills_by_oid": {}, "info": FakeInfo(), "account": "0xabc",
        }

        count, changed = lifecycle_process_fills(row, ctx, {"action_limit_headroom": 100})

        self.assertTrue(changed)
        self.assertEqual(count, 1)
        child = row["levels"][0]
        self.assertEqual(child["p8_chain_allocations"][0]["economic_chain_id"], "chain-a")
        self.assertEqual(child["p8_chain_allocations"][1]["economic_chain_id"], "chain-b")
        self.assertEqual(
            sum(Decimal(item["size"]) for item in child["p8_chain_allocations"]),
            Decimal(child["size"]),
        )
        self.assertEqual(child["economic_chain_id"], "chain-a")
        self.assertEqual(
            lifecycle_p8_fill_size_for_chain(source, "chain-a"), Decimal("0.15")
        )

    def test_p2_reducing_buy_keeps_reduce_only_outside_legacy_limit(self) -> None:
        class FakeInfo:
            def l2_snapshot(self, coin):
                return {"levels": [[{"px": "119.9"}], [{"px": "120.1"}]]}

        class FakeExchange:
            def order(self, coin, is_buy, size, price, order_type, reduce_only=False):
                self.request = (coin, is_buy, size, price, order_type, reduce_only)
                return {"status": "ok", "response": {"data": {"statuses": [{"resting": {"oid": 22}}]}}}

        source = {
            "side": "sell", "is_buy": False, "status": "filled", "replacement_pending": True,
            "grid_leg": 0, "iteration": 0, "fill": {"px": "120", "sz": "0.1"},
            "price": "120", "size": "0.1",
        }
        row = {
            "gap_rate": "0.001", "min_order_value": "10",
            "position_limit_mode": "limit", "min_position_value": "200",
            "max_position_value": "500", "base_buy_size": "0.1", "base_sell_size": "0.1",
            "levels": [source],
        }
        exchange = FakeExchange()
        ctx = {
            "coin": "xyz:SPCX", "asset": {"szDecimals": 2, "maxLeverage": 20},
            "exchange": exchange, "now": 123, "position_size": Decimal("-0.23"),
            "position_value": Decimal("27.6"), "current_mid": Decimal("120"),
            "best_bid": None, "best_ask": None, "open_orders": [], "open_oids": set(),
            "fills_by_oid": {}, "info": FakeInfo(), "account": "0xabc",
        }

        count, changed = lifecycle_process_fills(row, ctx, {"action_limit_headroom": 100})

        self.assertTrue(changed)
        self.assertEqual(count, 1)
        child = row["levels"][0]
        self.assertEqual(child["side"], "buy")
        self.assertTrue(exchange.request[-1])
        self.assertTrue(child["reduce_only"])
        self.assertTrue(child["zero_target_reduce_only"])

    def test_limit_return_non_reduce_only_only_applies_toward_breached_range(self) -> None:
        row = {
            "position_limit_mode": "limit",
            "min_position_value": "200",
            "max_position_value": "500",
        }
        buy = {"is_buy": True}
        sell = {"is_buy": False}

        self.assertTrue(
            lifecycle_limit_return_force_non_reduce_only(
                row, buy, Decimal("-0.23"), Decimal("27.6")
            )
        )
        self.assertFalse(
            lifecycle_limit_return_force_non_reduce_only(
                row, sell, Decimal("-0.23"), Decimal("27.6")
            )
        )
        self.assertFalse(
            lifecycle_limit_return_force_non_reduce_only(
                row, sell, Decimal("2.5"), Decimal("250")
            )
        )

    def test_p2_iteration_counts_each_alo_submit_after_outward_rejects(self) -> None:
        class FakeExchange:
            def __init__(self):
                self.calls = 0

            def order(self, coin, is_buy, size, price, order_type, reduce_only=False):
                self.calls += 1
                if self.calls <= 2:
                    return {
                        "status": "ok",
                        "response": {"data": {"statuses": [{"error": "Post only order would have immediately matched"}]}},
                    }
                return {"status": "ok", "response": {"data": {"statuses": [{"resting": {"oid": 22}}]}}}

        source = {
            "side": "buy", "is_buy": True, "status": "filled", "replacement_pending": True,
            "grid_leg": 0, "iteration": 4, "fill": {"px": "100", "sz": "0.4"},
            "price": "99", "size": "0.4",
        }
        row = {
            "gap_rate": "0.01", "min_order_value": "10",
            "base_buy_size": "0.4", "base_sell_size": "0.4", "levels": [source],
        }
        exchange = FakeExchange()
        ctx = {
            "coin": "BTC", "asset": {"szDecimals": 2, "maxLeverage": 20}, "exchange": exchange,
            "now": 123, "position_size": Decimal("1"), "current_mid": Decimal("100"),
            "best_bid": Decimal("99.9"), "best_ask": Decimal("100.1"), "open_orders": [],
            "open_oids": set(), "fills_by_oid": {}, "info": object(), "account": "0xabc",
        }

        count, changed = lifecycle_process_fills(row, ctx, {"action_limit_headroom": 100})

        self.assertTrue(changed)
        self.assertEqual(count, 1)
        self.assertEqual(exchange.calls, 3)
        self.assertEqual(row["levels"][0]["iteration"], 7)

    def test_p1_p2_add_position_debt_gets_smallest_p3_seq(self) -> None:
        entry = {
            "side": "buy", "is_buy": True, "status": GRID_CHAIN_DEBT_STATUS,
            "grid_leg": 1,
        }
        row = {
            "levels": [
                {"status": GRID_CHAIN_DEBT_STATUS, "p3_queue_seq": 4},
                {"status": GRID_CHAIN_DEBT_STATUS, "p3_queue_seq": 9},
                entry,
            ]
        }
        cache = {"grid_rows": [row]}

        lifecycle_assign_p3_queue_seq_by_position(entry, cache, Decimal("1"), row)

        self.assertEqual(entry["p3_queue_seq"], 3)

    def test_p1_p2_flat_position_debt_gets_largest_p3_seq(self) -> None:
        entry = {
            "side": "buy", "is_buy": True, "status": GRID_CHAIN_DEBT_STATUS,
            "grid_leg": 1,
        }
        row = {
            "levels": [
                {"status": GRID_CHAIN_DEBT_STATUS, "p3_queue_seq": 4},
                {"status": GRID_CHAIN_DEBT_STATUS, "p3_queue_seq": 9},
                entry,
            ]
        }
        cache = {"grid_rows": [row]}

        lifecycle_assign_p3_queue_seq_by_position(entry, cache, Decimal("0"), row)

        self.assertEqual(entry["p3_queue_seq"], 10)

    def test_p5_cancelled_leg_one_moves_to_p3_queue_tail(self) -> None:
        class FakeInfo:
            def query_order_by_oid(self, account, oid):
                return {"order": {"status": "reduceOnlyCanceled"}}

        entry = grid_order_entry(
            {"gap_rate": "0.01", "min_order_value": "10", "base_buy_size": "1", "base_sell_size": "1"},
            "BTC", {"szDecimals": 2}, False, Decimal("101"), True, size=Decimal("1"), preserve_size=True,
        )
        entry.update({
            "status": "active", "oid": 9, "grid_leg": 1, "p3_queue_seq": 99,
            "economic_chain_id": "CHAIN-ORIGINAL",
        })
        prior_debt = {"status": GRID_CHAIN_DEBT_STATUS, "grid_leg": 1, "p3_queue_seq": 4}
        row = {
            "gap_rate": "0.01", "min_order_value": "10", "base_buy_size": "1", "base_sell_size": "1",
            "levels": [prior_debt, entry],
        }
        ctx = {
            "coin": "BTC", "asset": {"szDecimals": 2, "maxLeverage": 20}, "exchange": object(),
            "now": 123, "position_size": Decimal("1"), "current_mid": Decimal("100"),
            "best_bid": Decimal("99.9"), "best_ask": Decimal("100.1"), "open_orders": [],
            "open_oids": set(), "fills_by_oid": {},
            "info": FakeInfo(), "account": "0xabc",
        }

        count, changed = lifecycle_process_anomalies(row, ctx, {"action_limit_headroom": 200, "grid_rows": [row]})

        self.assertTrue(changed)
        self.assertEqual(count, 1)
        self.assertEqual(entry["status"], GRID_CHAIN_DEBT_STATUS)
        self.assertIsNone(entry["oid"])
        self.assertEqual(entry["p3_queue_seq"], 5)
        self.assertEqual(entry["grid_leg"], 1)
        self.assertEqual(row["levels"], [prior_debt, entry])

    def test_p5_cancelled_p10_leg_zero_returns_to_p3_instead_of_terminating(self) -> None:
        class FakeInfo:
            def query_order_by_oid(self, account, oid):
                return {"order": {"status": "canceled"}}

        entry = grid_order_entry(
            {"gap_rate": "0.01", "min_order_value": "10", "base_buy_size": "1", "base_sell_size": "1"},
            "BTC", {"szDecimals": 2}, False, Decimal("101"), False,
            size=Decimal("1"), preserve_size=True,
        )
        entry.update({
            "status": "active", "oid": 9, "grid_leg": 0,
            "economic_chain_id": "CHAIN-P10", "p10_replacement": True,
            "p10_never_cancel": True,
        })
        row = {"gap_rate": "0.01", "levels": [entry]}
        ctx = {
            "coin": "BTC", "asset": {"szDecimals": 2, "maxLeverage": 20},
            "exchange": object(), "now": 123, "position_size": Decimal("1"),
            "current_mid": Decimal("100"), "best_bid": Decimal("99.9"),
            "best_ask": Decimal("100.1"), "open_orders": [], "open_oids": set(),
            "fills_by_oid": {}, "info": FakeInfo(), "account": "0xabc",
        }

        count, changed = lifecycle_process_anomalies(
            row, ctx, {"action_limit_headroom": 200, "grid_rows": [row]}
        )

        self.assertTrue(changed)
        self.assertEqual(count, 1)
        self.assertEqual(entry["status"], GRID_CHAIN_DEBT_STATUS)
        self.assertIsNone(entry["oid"])
        self.assertTrue(entry["p10_never_cancel"])
        self.assertTrue(entry["p10_restore"])
        self.assertEqual(entry["p3_queue_seq"], 0)
        self.assertEqual(row["levels"], [entry])

    def test_p5_partial_leg_one_remainder_moves_to_p8(self) -> None:
        class FakeInfo:
            def query_order_by_oid(self, account, oid):
                return {
                    "status": "order",
                    "order": {
                        "order": {
                            "oid": oid,
                            "limitPx": "170.69",
                            "origSz": "0.07",
                            "sz": "0.01",
                        },
                        "status": "reduceOnlyCanceled",
                    },
                }

        entry = grid_order_entry(
            {"gap_rate": "0.01", "min_order_value": "10", "base_buy_size": "0.07", "base_sell_size": "0.07"},
            "xyz:SKHY", {"szDecimals": 2}, False, Decimal("170.69"), True,
            size=Decimal("0.07"), preserve_size=True,
        )
        entry.update({
            "status": "active", "oid": 9, "grid_leg": 1, "p3_queue_seq": 99,
            "economic_chain_id": "CHAIN-ORIGINAL",
        })
        row = {"gap_rate": "0.01", "levels": [entry]}
        ctx = {
            "coin": "xyz:SKHY", "asset": {"szDecimals": 2, "maxLeverage": 20}, "exchange": object(),
            "now": 123, "position_size": Decimal("1"), "current_mid": Decimal("170"),
            "best_bid": Decimal("169.9"), "best_ask": Decimal("170.1"), "open_orders": [],
            "open_oids": set(), "fills_by_oid": {9: {"oid": 9, "sz": "0.06", "px": "170.69"}},
            "info": FakeInfo(), "account": "0xabc",
        }

        count, changed = lifecycle_process_anomalies(row, ctx, {"action_limit_headroom": 200, "grid_rows": [row]})

        self.assertTrue(changed)
        self.assertEqual(count, 0)
        self.assertEqual(row["levels"], [])
        self.assertEqual(entry["status"], "filled")
        self.assertEqual(entry["filled_size"], "0.06")
        self.assertEqual(entry["confirmed_partial_filled_oid"], 9)
        self.assertEqual(entry["exchange_cancel_status"], "reduceOnlyCanceled")
        self.assertFalse(entry["replacement_pending"])
        self.assertEqual(entry["partial_chain_terminal_reason"], "partial_fill_remainder_moved_to_p8")
        self.assertEqual(row["p8_partial_debt_count"], 1)
        bucket = row["p8_partial_debts"][0]
        self.assertEqual(bucket["side"], "sell")
        self.assertEqual(bucket["size"], "0.01")
        self.assertEqual(bucket["weighted_avg_price"], "170.69")
        self.assertEqual(bucket["weighted_notional"], "1.7069")
        self.assertEqual(bucket["source_oids"], [9])

    def test_p5_resized_reduce_only_cancel_without_fill_uses_original_size_p3_tail(self) -> None:
        class FakeInfo:
            def query_order_by_oid(self, account, oid):
                return {
                    "status": "order",
                    "order": {
                        "order": {
                            "oid": oid,
                            "limitPx": "118.79",
                            "origSz": "0.10",
                            "sz": "0.08",
                        },
                        "status": "reduceOnlyCanceled",
                    },
                }

        entry = grid_order_entry(
            {"gap_rate": "0.01", "min_order_value": "10", "base_buy_size": "0.10", "base_sell_size": "0.10"},
            "xyz:SPCX", {"szDecimals": 2}, False, Decimal("118.79"), True,
            size=Decimal("0.10"), preserve_size=True,
        )
        entry.update({
            "status": "active", "oid": 9, "grid_leg": 1, "p3_queue_seq": 99,
            "economic_chain_id": "CHAIN-ORIGINAL",
        })
        row = {"gap_rate": "0.01", "levels": [entry]}
        ctx = {
            "coin": "xyz:SPCX", "asset": {"szDecimals": 2, "maxLeverage": 20}, "exchange": object(),
            "now": 123, "position_size": Decimal("1.91"), "current_mid": Decimal("109"),
            "best_bid": Decimal("108.99"), "best_ask": Decimal("109.01"), "open_orders": [],
            "open_oids": set(), "fills_by_oid": {}, "info": FakeInfo(), "account": "0xabc",
        }

        count, changed = lifecycle_process_anomalies(row, ctx, {"action_limit_headroom": 200})

        self.assertTrue(changed)
        self.assertEqual(count, 1)
        self.assertEqual(entry["status"], GRID_CHAIN_DEBT_STATUS)
        self.assertIsNone(entry["oid"])
        self.assertEqual(entry["size"], "0.1")
        self.assertEqual(entry["p3_queue_seq"], 0)
        self.assertEqual(entry["economic_chain_id"], "CHAIN-ORIGINAL")
        self.assertEqual(row["levels"], [entry])

    def test_p2_partial_leg_zero_below_ten_expands_to_submit(self) -> None:
        class FakeExchange:
            def __init__(self):
                self.calls = []

            def order(self, coin, is_buy, size, price, order_type, reduce_only=False):
                self.calls.append((coin, is_buy, size, price, order_type, reduce_only))
                return {"status": "ok", "response": {"data": {"statuses": [{"resting": {"oid": 22}}]}}}

        source = {
            "side": "sell", "is_buy": False, "status": "filled", "replacement_pending": True,
            "grid_leg": 0, "iteration": 4, "price": "170.69", "size": "0.07",
            "filled_size": "0.01", "confirmed_partial_filled_oid": 9,
            "last_submit_status": {"resting": {"oid": 9}},
        }
        row = {
            "gap_rate": "0.01", "min_order_value": "10", "sz_decimals": 2,
            "base_buy_size": "0.07", "base_sell_size": "0.07", "levels": [source],
        }
        ctx = {
            "coin": "xyz:SKHY", "asset": {"szDecimals": 2, "maxLeverage": 20},
            "exchange": FakeExchange(), "now": 124, "position_size": Decimal("0"),
            "current_mid": Decimal("170"), "best_bid": Decimal("169.9"),
            "best_ask": Decimal("170.1"), "open_orders": [], "open_oids": set(),
            "fills_by_oid": {}, "info": object(), "account": "0xabc",
        }

        count, changed = lifecycle_process_fills(row, ctx, {"action_limit_headroom": 200})

        self.assertTrue(changed)
        self.assertEqual(count, 1)
        self.assertEqual(len(row["levels"]), 1)
        child = row["levels"][0]
        self.assertIsNot(child, source)
        self.assertEqual(child["status"], "active")
        self.assertEqual(child["oid"], 22)
        self.assertEqual(child["size"], "0.06")
        self.assertGreaterEqual(Decimal(child["size"]) * Decimal(child["price"]), Decimal("10"))
        self.assertEqual(child["replacement_expanded_min_notional_from"], "0.01")
        self.assertEqual(child["replacement_expanded_min_notional_at"], "1.6898")
        self.assertEqual(child["replacement_min_notional"], "10")
        self.assertFalse(source["replacement_pending"])
        self.assertEqual(len(ctx["exchange"].calls), 1)
        self.assertEqual(str(ctx["exchange"].calls[0][2]), "0.06")

    def test_p2_partial_leg_one_remainder_moves_to_p8(self) -> None:
        class FakeInfo:
            def query_order_by_oid(self, account, oid):
                return {
                    "status": "order",
                    "order": {
                        "order": {"oid": oid, "origSz": "0.07", "sz": "0.01"},
                        "status": "reduceOnlyCanceled",
                    },
                }

        class NoSubmitExchange:
            def order(self, *args, **kwargs):
                raise AssertionError("partial leg-one fill must terminate")

        source = {
            "side": "sell", "is_buy": False, "status": "active", "oid": 9,
            "grid_leg": 1, "iteration": 4, "price": "170.69", "size": "0.07",
            "p8_bundle_id": "bundle-source",
            "p8_chain_allocations": [
                {"economic_chain_id": "CHAIN-A", "size": "0.03", "grid_leg": 1, "iteration": 4},
                {"economic_chain_id": "CHAIN-B", "size": "0.04", "grid_leg": 1, "iteration": 7},
            ],
            "last_submit_status": {"resting": {"oid": 9}},
        }
        row = {
            "gap_rate": "0.01", "min_order_value": "10", "sz_decimals": 2,
            "base_buy_size": "0.07", "base_sell_size": "0.07", "levels": [source],
        }
        ctx = {
            "coin": "xyz:SKHY", "asset": {"szDecimals": 2, "maxLeverage": 20},
            "exchange": NoSubmitExchange(), "now": 124, "position_size": Decimal("0"),
            "current_mid": Decimal("170"), "best_bid": Decimal("169.9"),
            "best_ask": Decimal("170.1"), "open_orders": [], "open_oids": set(),
            "fills_by_oid": {9: {"oid": 9, "px": "170.69", "sz": "0.06"}},
            "info": FakeInfo(), "account": "0xabc",
        }

        count, changed = lifecycle_process_fills(row, ctx, {"action_limit_headroom": 200})

        self.assertTrue(changed)
        self.assertEqual(count, 0)
        self.assertEqual(row["levels"], [])
        self.assertEqual(source["status"], "filled")
        self.assertEqual(source["filled_size"], "0.06")
        self.assertFalse(source["replacement_pending"])
        self.assertEqual(source["partial_chain_terminal_reason"], "partial_fill_remainder_moved_to_p8")
        self.assertEqual(row["p8_partial_debts"][0]["size"], "0.01")
        self.assertEqual(row["p8_partial_debts"][0]["weighted_notional"], "1.7069")
        self.assertEqual(
            {item["economic_chain_id"] for item in row["p8_partial_debts"][0]["allocations"]},
            {"CHAIN-A", "CHAIN-B"},
        )
        self.assertEqual(
            sum(Decimal(item["size"]) for item in row["p8_partial_debts"][0]["allocations"]),
            Decimal("0.01"),
        )

    def test_p2_resized_reduce_only_cancel_without_fill_waits_for_p5(self) -> None:
        class FakeInfo:
            def query_order_by_oid(self, account, oid):
                return {
                    "status": "order",
                    "order": {
                        "order": {"oid": oid, "origSz": "0.10", "sz": "0.04"},
                        "status": "reduceOnlyCanceled",
                    },
                }

        source = {
            "side": "sell", "is_buy": False, "status": "active", "oid": 9,
            "grid_leg": 1, "iteration": 1, "price": "118.17", "size": "0.10",
        }
        row = {"gap_rate": "0.01", "levels": [source]}
        ctx = {
            "coin": "xyz:SPCX", "asset": {"szDecimals": 2, "maxLeverage": 20},
            "exchange": object(), "now": 124, "position_size": Decimal("2.3"),
            "current_mid": Decimal("109"), "best_bid": Decimal("108.99"),
            "best_ask": Decimal("109.01"), "open_orders": [], "open_oids": set(),
            "fills_by_oid": {}, "info": FakeInfo(), "account": "0xabc",
        }

        count, changed = lifecycle_process_fills(row, ctx, {"action_limit_headroom": 200})

        self.assertFalse(changed)
        self.assertEqual(count, 0)
        self.assertEqual(source["status"], "active")
        self.assertEqual(source["size"], "0.10")

    def test_full_fill_with_zero_remainder_is_not_partial(self) -> None:
        order_status = {
            "status": "order",
            "order": {
                "order": {"oid": 9, "origSz": "0.10", "sz": "0.0", "limitPx": "100"},
                "status": "filled",
            },
        }

        self.assertIsNone(grid_order_status_partial_fill_size(order_status))

    def test_p2_repairs_persisted_full_fill_misclassified_as_partial(self) -> None:
        class FakeExchange:
            def __init__(self):
                self.request = None

            def order(self, coin, is_buy, size, price, order_type, reduce_only=False):
                self.request = (coin, is_buy, size, price, order_type, reduce_only)
                return {"status": "ok", "response": {"data": {"statuses": [{"resting": {"oid": 22}}]}}}

        source = {
            "side": "buy", "is_buy": True, "status": "filled", "oid": 9,
            "replacement_pending": True, "grid_leg": 1, "iteration": 5,
            "price": "100", "size": "0.10", "filled_size": "0.10",
            "confirmed_partial_filled_oid": 9, "exchange_cancel_status": "filled",
            "last_error": "partial leg-1 remainder could not enter P8",
            "last_submit_status": {"resting": {"oid": 9}},
        }
        row = {
            "gap_rate": "0.01", "min_order_value": "10", "sz_decimals": 2,
            "base_buy_size": "0.10", "base_sell_size": "0.10", "levels": [source],
        }
        exchange = FakeExchange()
        ctx = {
            "coin": "BTC", "asset": {"szDecimals": 2, "maxLeverage": 20},
            "exchange": exchange, "now": 124, "position_size": Decimal("1"),
            "current_mid": Decimal("100"), "best_bid": Decimal("99.9"),
            "best_ask": Decimal("100.1"), "open_orders": [], "open_oids": set(),
            "fills_by_oid": {}, "info": object(), "account": "0xabc",
        }

        count, changed = lifecycle_process_fills(row, ctx, {"action_limit_headroom": 200})

        self.assertTrue(changed)
        self.assertEqual(count, 1)
        self.assertEqual(len(row["levels"]), 1)
        child = row["levels"][0]
        self.assertIsNot(child, source)
        self.assertEqual(child["side"], "sell")
        self.assertEqual(child["price"], "101")
        self.assertEqual(child["size"], "0.1")
        self.assertEqual(child["grid_leg"], 0)
        self.assertEqual(child["status"], "active")
        self.assertEqual(source["confirmed_filled_oid"], 9)
        self.assertNotIn("confirmed_partial_filled_oid", source)
        self.assertFalse(source["replacement_pending"])
        self.assertNotIn("last_error", source)
        self.assertTrue(exchange.request[-1])

    def test_p8_combines_same_side_remainders_and_splits_above_ten(self) -> None:
        row = {
            "coin": "xyz:JPY", "gap_rate": "0.001", "sz_decimals": 2,
            "min_order_value": "10", "base_buy_size": "0.13", "base_sell_size": "0.13",
            "levels": [],
        }
        first = {"side": "buy", "oid": 101, "grid_leg": 1}
        second = {"side": "buy", "oid": 102, "grid_leg": 1}
        self.assertTrue(
            lifecycle_accumulate_p8_partial_debt(
                row, first, Decimal("0.08"), Decimal("163.85"), 100
            )
        )
        self.assertTrue(
            lifecycle_accumulate_p8_partial_debt(
                row, second, Decimal("0.08"), Decimal("163.81"), 101
            )
        )
        bucket = row["p8_partial_debts"][0]
        self.assertEqual(bucket["size"], "0.16")
        self.assertEqual(bucket["weighted_avg_price"], "163.83")
        self.assertEqual(bucket["weighted_notional"], "26.2128")

        promoted, changed = lifecycle_process_p8(
            row, 102, {"grid_rows": [row], "lifecycle_p3_next_seq": 7}
        )

        self.assertTrue(changed)
        self.assertEqual(promoted, 2)
        self.assertEqual(row["p8_partial_debt_count"], 1)
        self.assertEqual(len(row["levels"]), 2)
        self.assertEqual([debt["size"] for debt in row["levels"]], ["0.07", "0.07"])
        for index, debt in enumerate(row["levels"], start=1):
            self.assertEqual(debt["side"], "buy")
            self.assertEqual(debt["price"], "163.83")
            self.assertGreater(Decimal(debt["size"]) * Decimal(debt["price"]), Decimal("10"))
            self.assertEqual(debt["status"], GRID_CHAIN_DEBT_STATUS)
            self.assertEqual(debt["grid_leg"], 1)
            self.assertEqual(debt["birth_source"], "p8_partial_debt")
            self.assertTrue(debt["preserve_fill_size"])
            self.assertEqual(debt["p3_queue_seq"], -index)
            self.assertTrue(debt["p8_batch_source_oids"])
            self.assertEqual(debt["p8_batch_index"], index)
            self.assertEqual(debt["p8_batch_count"], 2)
            self.assertEqual(
                sum(Decimal(item["size"]) for item in debt["p8_chain_allocations"]),
                Decimal(debt["size"]),
            )
            self.assertTrue(all(item["economic_chain_id"] for item in debt["p8_chain_allocations"]))
        self.assertEqual(row["p8_partial_debts"][0]["size"], "0.02")
        self.assertEqual(row["p8_partial_debts"][0]["weighted_notional"], "3.2762")
        self.assertEqual(
            row["p8_partial_debts"][0]["allocations"][0]["economic_chain_id"],
            second["economic_chain_id"],
        )

    def test_p8_large_bucket_creates_exchange_valid_batches(self) -> None:
        row = {
            "coin": "HYPE", "gap_rate": "0.0005", "sz_decimals": 2,
            "min_order_value": "10", "base_buy_size": "0.22", "base_sell_size": "0.22",
            "levels": [],
            "p8_partial_debts": [{
                "side": "buy", "is_buy": True, "size": "33.09",
                "weighted_avg_price": "54.32447416137805983680870354",
                "weighted_notional": "1797.59685", "source_count": 188,
                "source_oids": [101, 102],
                "allocations": [{
                    "economic_chain_id": "large-chain",
                    "size": "33.09", "weighted_notional": "1797.59685",
                    "weighted_avg_price": "54.32447416137805983680870354",
                    "grid_leg": 1, "iteration": 3,
                    "source_count": 188, "source_oids": [101, 102],
                }],
            }],
        }

        promoted, changed = lifecycle_process_p8(
            row, 102, {"grid_rows": [row], "lifecycle_p3_next_seq": 7}
        )

        self.assertTrue(changed)
        self.assertEqual(promoted, 174)
        self.assertEqual(sum(Decimal(debt["size"]) for debt in row["levels"]), Decimal("33.06"))
        self.assertTrue(
            all(Decimal(debt["size"]) * Decimal(debt["price"]) > Decimal("10") for debt in row["levels"])
        )
        self.assertTrue(all(debt["p8_batch_count"] == 174 for debt in row["levels"]))
        self.assertEqual(row["levels"][0]["p8_chain_allocations"][0]["economic_chain_id"], "large-chain")
        self.assertEqual(row["levels"][0]["p8_chain_allocations"][0]["source_count"], 188)
        self.assertEqual(row["levels"][0]["p8_batch_source_oids"], [101, 102])
        self.assertEqual(row["p8_partial_debts"][0]["size"], "0.03")
        self.assertAlmostEqual(
            float(row["p8_partial_debts"][0]["weighted_notional"]),
            1.6297342248413417951,
            places=12,
        )
        self.assertEqual(
            sum(Decimal(debt["size"]) for debt in row["levels"])
            + Decimal(row["p8_partial_debts"][0]["size"]),
            Decimal("33.09"),
        )

    def test_p8_legacy_unattributed_bucket_is_preserved_without_promotion(self) -> None:
        row = {
            "coin": "BTC", "gap_rate": "0.01", "sz_decimals": 3,
            "min_order_value": "10", "base_buy_size": "1", "base_sell_size": "1",
            "levels": [],
            "p8_partial_debts": [{
                "side": "buy", "size": "0.2", "weighted_notional": "20",
                "weighted_avg_price": "100", "source_count": 4,
                "source_oids": [1, 2],
            }],
        }
        before = deepcopy(row["p8_partial_debts"])

        promoted, changed = lifecycle_process_p8(row, 200, {"grid_rows": [row]})

        self.assertEqual(promoted, 0)
        self.assertFalse(changed)
        self.assertEqual(row["p8_partial_debts"], before)
        self.assertEqual(row["levels"], [])

    def test_p8_legacy_oversized_debt_is_migrated_and_split(self) -> None:
        row = {
            "coin": "HYPE", "gap_rate": "0.0005", "sz_decimals": 2,
            "min_order_value": "10", "base_buy_size": "0.22", "base_sell_size": "0.22",
            "levels": [{
                "side": "buy", "is_buy": True, "status": GRID_MARGIN_STATUS,
                "oid": None, "grid_leg": 1, "birth_source": "p8_partial_debt",
                "size": "33.09", "price": "51.18", "p3_queue_seq": 6580,
                "economic_chain_id": "legacy-chain",
                "p8_weighted_notional": "1797.59685",
                "p8_weighted_avg_price": "54.32447416137805983680870354",
                "p8_source_count": 188, "p8_source_oids": [101, 102],
            }],
        }
        cache = {"grid_rows": [row], "lifecycle_p3_next_seq": 7000}

        migrated = lifecycle_migrate_oversized_p8_debts(row, 102, cache)

        self.assertEqual(migrated, 1)
        self.assertEqual(len(row["levels"]), 174)
        self.assertEqual(row["levels"][0]["p3_queue_seq"], 6580)
        self.assertTrue(all(order["status"] == GRID_MARGIN_STATUS for order in row["levels"]))
        self.assertTrue(
            all(Decimal(order["size"]) * Decimal(order["price"]) > Decimal("10") for order in row["levels"])
        )
        self.assertTrue(all(order["legacy_p8_migrated_at"] == 102 for order in row["levels"]))
        self.assertEqual(row["p8_partial_debts"][0]["size"], "0.03")
        self.assertEqual(row["p8_oversized_debt_migrated"], 1)

    def test_p8_keeps_equal_ten_and_separates_sides(self) -> None:
        row = {
            "coin": "BTC", "gap_rate": "0.01", "sz_decimals": 2,
            "min_order_value": "10", "base_buy_size": "1", "base_sell_size": "1",
            "levels": [],
        }
        lifecycle_accumulate_p8_partial_debt(
            row, {"side": "buy", "oid": 1, "economic_chain_id": "buy-chain"}, Decimal("1"), Decimal("10"), 100
        )
        lifecycle_accumulate_p8_partial_debt(
            row, {"side": "sell", "oid": 2, "economic_chain_id": "sell-chain"}, Decimal("0.5"), Decimal("10"), 100
        )

        promoted, changed = lifecycle_process_p8(row, 101, {"grid_rows": [row]})

        self.assertFalse(changed)
        self.assertEqual(promoted, 0)
        self.assertEqual(len(row["p8_partial_debts"]), 2)
        self.assertEqual(
            {bucket["side"]: bucket["weighted_notional"] for bucket in row["p8_partial_debts"]},
            {"buy": "10", "sell": "5"},
        )

    def test_p8_chain_accumulation_is_idempotent_by_source_oid(self) -> None:
        row = {"coin": "BTC", "levels": []}
        source = {
            "side": "buy", "oid": 55, "grid_leg": 1,
            "economic_chain_id": "chain-55", "size": "0.02",
        }

        self.assertTrue(lifecycle_accumulate_p8_partial_debt(row, source, Decimal("0.02"), Decimal("100"), 100))
        self.assertFalse(lifecycle_accumulate_p8_partial_debt(row, source, Decimal("0.02"), Decimal("100"), 101))
        bucket = row["p8_partial_debts"][0]
        self.assertEqual(bucket["size"], "0.02")
        self.assertEqual(bucket["weighted_notional"], "2")

    def test_p8_origin_below_ten_returns_without_exchange_submit(self) -> None:
        class NoSubmitExchange:
            def order(self, *args, **kwargs):
                raise AssertionError("sub-$10 P8 debt must return to its accumulator")

        row = {
            "coin": "BTC", "gap_rate": "0.01", "sz_decimals": 2,
            "min_order_value": "10", "base_buy_size": "1", "base_sell_size": "1",
            "levels": [],
        }
        order = grid_order_entry(
            row, "BTC", {"szDecimals": 2, "maxLeverage": 20}, True,
            Decimal("9"), False, size=Decimal("1"), preserve_size=True,
        )
        order.update({
            "status": GRID_CHAIN_DEBT_STATUS, "grid_leg": 1,
            "birth_source": "p8_partial_debt", "preserve_fill_size": True,
        })

        result = lifecycle_submit_order(
            NoSubmitExchange(), "BTC", order, 123, row,
            {"szDecimals": 2, "maxLeverage": 20}, Decimal("1"), Decimal("10"),
            Decimal("9.9"), Decimal("10.1"), set(), [], {}, search_outward=False,
        )

        self.assertEqual(result, GRID_P8_REACCUMULATE_STATUS)
        self.assertEqual(order["size"], "1")
        self.assertEqual(order["p8_reaccumulate_value"], "9")

    def test_minimum_value_rejected_leg_one_adds_one_step_then_stays_p3(self) -> None:
        class MinimumRejectExchange:
            def order(self, *args, **kwargs):
                raise RuntimeError(
                    "Failed to submit grid child order: Order must have minimum value of $10. asset=110024"
                )

        row = {
            "coin": "xyz:JPY", "gap_rate": "0.0002", "sz_decimals": 2,
            "min_order_value": "10", "base_buy_size": "0.1", "base_sell_size": "0.1",
            "levels": [],
        }
        order = grid_order_entry(
            row, "xyz:JPY", {"szDecimals": 2, "maxLeverage": 20}, False,
            Decimal("164.96"), False, size=Decimal("0.01"), preserve_size=True,
        )
        order.update({
            "status": GRID_CHAIN_DEBT_STATUS,
            "grid_leg": 1,
            "p3_queue_seq": 1687,
            "preserve_fill_size": True,
        })

        result = lifecycle_submit_order(
            MinimumRejectExchange(), "xyz:JPY", order, 123, row,
            {"szDecimals": 2, "maxLeverage": 20}, Decimal("-1"), Decimal("164"),
            Decimal("163.9"), Decimal("164.1"), set(), [], {}, search_outward=False,
        )

        self.assertEqual(result, GRID_CHAIN_DEBT_STATUS)
        self.assertEqual(order["status"], GRID_CHAIN_DEBT_STATUS)
        self.assertEqual(order["size"], "0.02")
        self.assertEqual(order["plan"]["size"], Decimal("0.02"))
        self.assertEqual(order["p3_queue_seq"], 1687)
        self.assertEqual(order["minimum_notional_step_retry_count"], 1)
        self.assertEqual(order["last_error"], "Failed to submit grid child order: Order must have minimum value of $10. asset=110024")

    def test_legacy_minimum_value_debts_are_not_auto_migrated_to_p6(self) -> None:
        error = "Failed to submit grid child order: Order must have minimum value of $10. asset=110024"
        row = {
            "coin": "xyz:JPY", "gap_rate": "0.0002", "sz_decimals": 2,
            "levels": [
                {
                    "side": "sell", "is_buy": False, "status": GRID_CHAIN_DEBT_STATUS,
                    "grid_leg": 1, "price": "164.96", "size": "0.01", "last_error": error,
                    "p3_queue_seq": 1687,
                },
                {
                    "side": "sell", "is_buy": False, "status": GRID_CHAIN_DEBT_STATUS,
                    "grid_leg": 1, "price": "165", "size": "0.02", "last_error": error,
                    "p3_queue_seq": 1688,
                },
                {
                    "side": "buy", "is_buy": True, "status": GRID_CHAIN_DEBT_STATUS,
                    "grid_leg": 1, "price": "160", "size": "0.01", "last_error": "temporary error",
                    "p3_queue_seq": 1689,
                },
            ],
        }

        row.update(type="grid", status="active", grid_lifecycle_version=2)
        maintained, _changed = maintain_grid(
            row,
            {"grid_rows": [row], "grid_action_phase": GRID_LIFECYCLE_PHASE_P6, "now": 123},
        )

        self.assertEqual(len(maintained["levels"]), 3)
        self.assertEqual(
            [entry["p3_queue_seq"] for entry in maintained["levels"]], [1687, 1688, 1689]
        )
        self.assertFalse(maintained.get("p8_partial_debts"))
        self.assertNotIn("p8_min_reject_migrated", maintained)

    def test_p3_minimum_value_reject_stays_independent_with_incremented_size(self) -> None:
        class MinimumRejectExchange:
            def order(self, *args, **kwargs):
                raise RuntimeError("minTradeNtlRejected")

        row = {
            "type": "grid", "status": "active", "grid_lifecycle_version": 2,
            "network": "mainnet", "account": "0xabc", "coin": "xyz:JPY",
            "position_limit_mode": "limit", "min_position_value": "-100",
            "max_position_value": "100", "gap_rate": "0.0002", "sz_decimals": 2,
            "min_order_value": "10", "base_buy_size": "0.1", "base_sell_size": "0.1",
            "levels": [],
        }
        debt = grid_order_entry(
            row, "xyz:JPY", {"szDecimals": 2, "maxLeverage": 20}, False,
            Decimal("164.96"), False, size=Decimal("0.01"), preserve_size=True,
        )
        debt.update({
            "status": GRID_CHAIN_DEBT_STATUS, "grid_leg": 1, "p3_queue_seq": 1687,
            "preserve_fill_size": True,
        })
        row["levels"].append(debt)
        ctx = {
            "network": "mainnet", "account": "0xabc", "coin": "xyz:JPY",
            "asset": {"szDecimals": 2, "maxLeverage": 20}, "exchange": MinimumRejectExchange(),
            "info": object(), "now": 123, "now_ms": 123000,
            "position_size": Decimal("-1"), "position_value": Decimal("-164"),
            "position_leverage": Decimal("20"), "current_mid": Decimal("164"),
            "best_bid": Decimal("163.9"), "best_ask": Decimal("164.1"),
            "withdrawable": Decimal("2"), "liquidation_px": None,
            "open_orders": [], "open_oids": set(), "fills_by_oid": {},
        }
        cache = {
            "grid_rows": [row], "grid_action_phase": "p3",
            "lifecycle_p3_target": debt, "action_limit_headroom": 20000,
        }

        with patch("trail_worker.lifecycle_context", return_value=ctx):
            maintained, changed = maintain_grid(row, cache)

        self.assertTrue(changed)
        self.assertEqual(maintained["levels"], [debt])
        self.assertEqual(debt["status"], GRID_CHAIN_DEBT_STATUS)
        self.assertEqual(debt["size"], "0.02")
        self.assertEqual(debt["p3_queue_seq"], 1687)
        self.assertFalse(maintained.get("p8_partial_debts"))

    def test_p3_moves_sub_ten_p8_origin_back_to_accumulator(self) -> None:
        class NoSubmitExchange:
            def order(self, *args, **kwargs):
                raise AssertionError("sub-$10 P8 debt must not reach the exchange")

        row = {
            "type": "grid", "status": "active", "grid_lifecycle_version": 2,
            "network": "mainnet", "account": "0xabc", "coin": "BTC",
            "position_limit_mode": "limit", "min_position_value": "-100",
            "max_position_value": "100", "gap_rate": "0.01", "sz_decimals": 2,
            "min_order_value": "10", "base_buy_size": "1", "base_sell_size": "1",
            "levels": [],
        }
        debt = grid_order_entry(
            row, "BTC", {"szDecimals": 2, "maxLeverage": 20}, True,
            Decimal("9"), False, size=Decimal("1"), preserve_size=True,
        )
        debt.update({
            "status": GRID_CHAIN_DEBT_STATUS, "grid_leg": 1, "p3_queue_seq": 3,
            "birth_source": "p8_partial_debt", "preserve_fill_size": True,
            "p8_source_oids": [101, 102], "p8_source_count": 2,
        })
        row["levels"].append(debt)
        ctx = {
            "network": "mainnet", "account": "0xabc", "coin": "BTC",
            "asset": {"szDecimals": 2, "maxLeverage": 20}, "exchange": NoSubmitExchange(),
            "info": object(), "now": 123, "now_ms": 123000,
            "position_size": Decimal("1"), "position_value": Decimal("10"),
            "position_leverage": Decimal("20"), "current_mid": Decimal("10"),
            "best_bid": Decimal("9.9"), "best_ask": Decimal("10.1"),
            "withdrawable": Decimal("2"), "liquidation_px": None,
            "open_orders": [], "open_oids": set(), "fills_by_oid": {},
        }
        cache = {
            "grid_rows": [row], "grid_action_phase": "p3",
            "lifecycle_p3_target": debt, "action_limit_headroom": 20000,
        }

        with patch("trail_worker.lifecycle_context", return_value=ctx):
            maintained, changed = maintain_grid(row, cache)

        self.assertTrue(changed)
        self.assertEqual(maintained["levels"], [])
        self.assertEqual(maintained["p8_partial_debt_count"], 1)
        bucket = maintained["p8_partial_debts"][0]
        self.assertEqual(bucket["size"], "1")
        self.assertEqual(bucket["weighted_notional"], "9")
        self.assertEqual(bucket["source_oids"], [101, 102])

    def test_p5_queue_does_not_depend_on_exchange_submit(self) -> None:
        class FakeInfo:
            def query_order_by_oid(self, account, oid):
                return {"order": {"status": "reduceOnlyCanceled"}}

        class FailingExchange:
            def order(self, *args, **kwargs):
                raise RuntimeError("temporary exchange failure")

        entry = grid_order_entry(
            {"gap_rate": "0.01", "min_order_value": "10", "base_buy_size": "1", "base_sell_size": "1"},
            "BTC", {"szDecimals": 2}, False, Decimal("101"), True, size=Decimal("1"), preserve_size=True,
        )
        entry.update({"status": "active", "oid": 9, "grid_leg": 1})
        row = {"gap_rate": "0.01", "levels": [entry]}
        ctx = {
            "coin": "BTC", "asset": {"szDecimals": 2, "maxLeverage": 20}, "exchange": FailingExchange(),
            "now": 123, "position_size": Decimal("1"), "current_mid": Decimal("100"),
            "best_bid": Decimal("99.9"), "best_ask": Decimal("100.1"), "open_orders": [],
            "open_oids": set(), "fills_by_oid": {}, "info": FakeInfo(), "account": "0xabc",
        }

        count, changed = lifecycle_process_anomalies(row, ctx, {"action_limit_headroom": 200})

        self.assertTrue(changed)
        self.assertEqual(count, 1)
        self.assertEqual(entry["status"], GRID_CHAIN_DEBT_STATUS)
        self.assertIsNone(entry["oid"])
        self.assertEqual(entry["p3_queue_seq"], 0)

    def test_p4_reduce_market_ignores_low_withdrawable_and_births_leg_one_gtc_order(self) -> None:
        class FakeExchange:
            def __init__(self):
                self.calls = []

            def _slippage_price(self, coin, is_buy, slippage, mid):
                return 100

            def order(self, coin, is_buy, size, price, order_type, reduce_only=False, cloid=None):
                self.calls.append((is_buy, order_type, reduce_only))
                if len(self.calls) == 1:
                    return {"status": "ok", "response": {"data": {"statuses": [{"filled": {"oid": 1, "avgPx": "100", "totalSz": "0.6"}}]}}}
                return {"status": "ok", "response": {"data": {"statuses": [{"resting": {"oid": 2}}]}}}

        row = {
            "position_limit_mode": "limit", "min_position_value": "-100", "max_position_value": "150",
            "gap_rate": "0.01", "min_order_value": "10", "base_buy_size": "0.3", "base_sell_size": "0.3",
            "levels": [],
        }
        exchange = FakeExchange()
        ctx = {
            "withdrawable": Decimal("0"), "position_size": Decimal("2"), "position_value": Decimal("200"),
            "exchange": exchange, "coin": "BTC", "asset": {"szDecimals": 2, "maxLeverage": 20},
            "current_mid": Decimal("100"), "best_bid": Decimal("99.9"), "best_ask": Decimal("100.1"),
            "now": 123, "open_orders": [],
        }

        changed = lifecycle_submit_limit_chase(row, ctx, {"action_limit_headroom": 200})

        self.assertTrue(changed)
        self.assertEqual(len(row["levels"]), 2)
        near, far = row["levels"]
        self.assertEqual([near["birth_slot"], far["birth_slot"]], ["near", "far"])
        self.assertEqual([near["size"], far["size"]], ["0.3", "0.3"])
        self.assertEqual([near["price"], far["price"]], ["98", "97"])
        self.assertTrue(all(birth["grid_leg"] == 1 for birth in row["levels"]))
        self.assertTrue(all(birth["birth_source"] == "limit_chase" for birth in row["levels"]))
        self.assertTrue(
            all(birth["plan"]["order_type"] == {"limit": {"tif": "Gtc"}} for birth in row["levels"])
        )
        self.assertTrue(exchange.calls[0][2])

    def test_p4_reduce_reaches_limit_boundary_once_then_splits_actual_fill(self) -> None:
        class FakeExchange:
            def __init__(self):
                self.calls = []

            def _slippage_price(self, coin, is_buy, slippage, mid):
                return 100

            def order(self, coin, is_buy, size, price, order_type, reduce_only=False, cloid=None):
                self.calls.append((is_buy, Decimal(str(size)), order_type, reduce_only))
                if len(self.calls) == 1:
                    return {
                        "status": "ok",
                        "response": {"data": {"statuses": [{"filled": {
                            "oid": 1, "avgPx": "100", "totalSz": str(size),
                        }}]}},
                    }
                return {
                    "status": "ok",
                    "response": {"data": {"statuses": [{"resting": {"oid": len(self.calls)}}]}},
                }

        row = {
            "position_limit_mode": "limit",
            "min_position_value": "-100",
            "max_position_value": "150",
            "gap_rate": "0.01",
            "min_order_value": "10",
            "base_buy_size": "0.3",
            "base_sell_size": "0.3",
            "levels": [],
        }
        exchange = FakeExchange()
        ctx = {
            "withdrawable": Decimal("0"),
            "position_size": Decimal("5"),
            "position_value": Decimal("500"),
            "exchange": exchange,
            "coin": "BTC",
            "asset": {"szDecimals": 2, "maxLeverage": 20},
            "current_mid": Decimal("100"),
            "best_bid": Decimal("99.9"),
            "best_ask": Decimal("100.1"),
            "now": 123,
            "open_orders": [],
        }

        changed = lifecycle_submit_limit_chase(row, ctx, {"action_limit_headroom": 200})

        self.assertTrue(changed)
        self.assertEqual(exchange.calls[0][1], Decimal("3.5"))
        self.assertTrue(exchange.calls[0][3])
        self.assertEqual(len(row["levels"]), 11)
        self.assertEqual(sum(Decimal(entry["size"]) for entry in row["levels"]), Decimal("3.5"))
        self.assertEqual(row["levels"][0]["birth_slot"], "near")
        self.assertEqual(row["levels"][-1]["birth_slot"], "far10")
        self.assertTrue(all(entry["birth_source"] == "limit_chase" for entry in row["levels"]))

    def test_p4_add_risk_path_is_absent(self) -> None:
        class UnexpectedExchange:
            def _slippage_price(self, *args, **kwargs):
                raise AssertionError("reduction-only P4 must not build an add-risk market order")

            def order(self, *args, **kwargs):
                raise AssertionError("reduction-only P4 must not submit an add-risk action")

        row = {
            "position_limit_mode": "limit", "min_position_value": "100", "max_position_value": "150",
            "gap_rate": "0.01", "min_order_value": "10", "base_buy_size": "0.3", "base_sell_size": "0.3",
            "levels": [],
        }
        ctx = {
            "withdrawable": Decimal("4"), "position_size": Decimal("0.5"), "position_value": Decimal("50"),
            "position_leverage": Decimal("10"),
            "exchange": UnexpectedExchange(), "coin": "BTC", "asset": {"szDecimals": 2, "maxLeverage": 20},
            "current_mid": Decimal("100"), "best_bid": Decimal("99.9"), "best_ask": Decimal("100.1"),
            "now": 123, "open_orders": [],
        }

        self.assertFalse(lifecycle_submit_limit_chase(row, ctx, {"action_limit_headroom": 200}))
        self.assertEqual(row["levels"], [])

    def test_p4_allows_multiple_grid_births_in_one_worker_round(self) -> None:
        rows = [
            {
                "type": "grid", "status": "active", "grid_lifecycle_version": 2,
                "network": "mainnet", "account": "0xabc", "coin": coin, "levels": [],
            }
            for coin in ("BTC", "ETH")
        ]
        ctx = {
            "network": "mainnet", "account": "0xabc",
            "asset": {"szDecimals": 2, "maxLeverage": 20}, "exchange": object(),
            "info": object(), "now": 123, "now_ms": 123000,
            "position_size": Decimal("1"), "position_value": Decimal("200"),
            "current_mid": Decimal("100"), "best_bid": Decimal("99.9"), "best_ask": Decimal("100.1"),
            "withdrawable": Decimal("10"), "liquidation_px": None,
            "open_orders": [], "open_oids": set(), "fills_by_oid": {},
        }
        cache = {
            "grid_action_phase": "p4",
            "grid_rows": rows,
            "action_limit_headroom": 200,
        }

        with (
            patch("trail_worker.lifecycle_context", side_effect=[
                {**ctx, "coin": "BTC"},
                {**ctx, "coin": "ETH"},
            ]),
            patch("trail_worker.lifecycle_p4_zero_target_reduce", return_value=("enqueued", True)) as submit_mock,
        ):
            for row in rows:
                maintain_grid(row, cache)

        self.assertEqual(submit_mock.call_count, 2)
        self.assertNotIn("lifecycle_p4_birth_used", cache)
        self.assertEqual(
            [cache["grid_lifecycle_counters"][id(row)]["p4_births"] for row in rows],
            [1, 1],
        )

    def test_p4_timeout_reconciles_cloid_fill_into_leg_one(self) -> None:
        class TimeoutExchange:
            def _slippage_price(self, coin, is_buy, slippage, mid):
                return 100

            def order(self, *args, **kwargs):
                raise TimeoutError("write response timed out")

        row = {
            "position_limit_mode": "limit", "min_position_value": "-100", "max_position_value": "150",
            "gap_rate": "0.01", "min_order_value": "10", "base_buy_size": "0.3", "base_sell_size": "0.3",
            "levels": [],
        }
        ctx = {
            "withdrawable": Decimal("6"), "position_size": Decimal("2"), "position_value": Decimal("200"),
            "exchange": TimeoutExchange(), "coin": "BTC", "asset": {"szDecimals": 2, "maxLeverage": 20},
            "current_mid": Decimal("100"), "best_bid": Decimal("99.9"), "best_ask": Decimal("100.1"),
            "now": 123, "open_orders": [],
        }
        with patch("trail_worker.save_server_batch") as save_mock:
            self.assertTrue(lifecycle_submit_limit_chase(row, ctx, {"action_limit_headroom": 200, "grid_rows": [row]}))
        self.assertTrue(save_mock.called)
        self.assertEqual(row["birth_market_intents"][0]["status"], "awaiting_reconcile")
        chain_id = row["birth_market_intents"][0]["economic_chain_id"]
        cloid = row["birth_market_intents"][0]["cloid"]
        self.assertRegex(chain_id, r"^C[0-9]{10}[A-Za-z]{4}$")
        self.assertNotEqual(chain_id, cloid)

        class FakeInfo:
            def query_order_by_cloid(self, account, cloid):
                return {
                    "status": "order",
                    "order": {"order": {"oid": 77}, "status": "filled", "statusTimestamp": 124000},
                }

        class RecoveryExchange:
            def order(self, coin, is_buy, size, price, order_type, reduce_only=False):
                return {"status": "ok", "response": {"data": {"statuses": [{"resting": {"oid": 88}}]}}}

        reconcile_ctx = {
            **ctx,
            "info": FakeInfo(), "account": "0xabc", "exchange": RecoveryExchange(), "now": 124,
            "fills_by_oid": {77: {"oid": 77, "px": "100", "sz": "0.6"}},
        }
        self.assertTrue(lifecycle_reconcile_birth_intents(row, reconcile_ctx, {"action_limit_headroom": 200}))
        self.assertNotIn("birth_market_intents", row)
        self.assertEqual(len(row["levels"]), 2)
        self.assertEqual([entry["birth_slot"] for entry in row["levels"]], ["near", "far"])
        self.assertTrue(all(entry["grid_leg"] == 1 for entry in row["levels"]))
        self.assertTrue(all(entry["status"] == "active" for entry in row["levels"]))
        self.assertTrue(all(entry["birth_source"] == "limit_chase" for entry in row["levels"]))
        self.assertEqual(
            [entry["economic_chain_id"] for entry in row["levels"]],
            [f"{chain_id}_1", f"{chain_id}_2"],
        )
        self.assertTrue(all(entry["economic_chain_root_id"] == chain_id for entry in row["levels"]))
        self.assertEqual(
            [entry["economic_chain_branch"] for entry in row["levels"]],
            [1, 2],
        )
        self.assertTrue(all(entry["birth_intent_cloid"] == cloid for entry in row["levels"]))

    def test_birth_intent_recovery_completes_missing_far_twin_without_duplicate_near(self) -> None:
        class FakeExchange:
            def __init__(self):
                self.calls = 0

            def order(self, *args, **kwargs):
                self.calls += 1
                return {
                    "status": "ok",
                    "response": {"data": {"statuses": [{"resting": {"oid": 88}}]}},
                }

        cloid = "0xabc"
        existing_near = {
            "side": "sell",
            "is_buy": False,
            "status": "active",
            "oid": 77,
            "price": "102",
            "limit_px": "102",
            "size": "0.3",
            "birth_slot": "near",
            "birth_intent_cloid": cloid,
            "grid_leg": 1,
        }
        intent = {
            "cloid": cloid,
            "source": "panic",
            "market_is_buy": True,
        }
        row = {
            "gap_rate": "0.01",
            "min_order_value": "10",
            "base_buy_size": "0.3",
            "base_sell_size": "0.3",
            "levels": [existing_near],
            "birth_market_intents": [intent],
        }
        exchange = FakeExchange()
        ctx = {
            "coin": "BTC",
            "asset": {"szDecimals": 2, "maxLeverage": 20},
            "exchange": exchange,
            "now": 124,
            "position_size": Decimal("-3.4"),
            "current_mid": Decimal("100"),
            "best_bid": Decimal("99.9"),
            "best_ask": Decimal("100.1"),
            "open_orders": [],
        }

        self.assertTrue(
            lifecycle_materialize_birth_intent(
                row,
                ctx,
                {"action_limit_headroom": 200},
                intent,
                Decimal("100"),
                Decimal("0.6"),
            )
        )

        self.assertNotIn("birth_market_intents", row)
        self.assertEqual(exchange.calls, 1)
        self.assertEqual([entry["birth_slot"] for entry in row["levels"]], ["near", "far"])
        self.assertEqual([entry["size"] for entry in row["levels"]], ["0.3", "0.3"])
        self.assertEqual(
            [entry["economic_chain_id"] for entry in row["levels"]],
            [cloid, cloid],
        )

    def test_p0_promotes_oldest_reducing_p3_chain_and_reuses_its_identity(self) -> None:
        class FakeExchange:
            def _slippage_price(self, coin, is_buy, slippage, reference_price):
                return reference_price

        row = {
            "type": "grid", "status": "active", "grid_lifecycle_version": 2,
            "gap_rate": "0.01", "sz_decimals": 2,
            "levels": [
                {
                    "side": "buy", "is_buy": True, "size": "0.3", "price": "99",
                    "status": "chain_debt", "p3_queue_seq": 3,
                    "economic_chain_id": "existing-chain-3", "grid_leg": 1,
                },
                {
                    "side": "buy", "is_buy": True, "size": "0.2", "price": "98",
                    "status": "margin", "p3_queue_seq": 8,
                    "economic_chain_id": "existing-chain-8", "grid_leg": 1,
                },
            ],
        }
        ctx = {
            "network": "mainnet", "account": "0xabc", "coin": "BTC",
            "asset": {"szDecimals": 2, "maxLeverage": 20}, "exchange": FakeExchange(),
            "info": object(), "now": 123, "now_ms": 123000,
            "position_size": Decimal("-1"), "position_value": Decimal("-100"),
            "current_mid": Decimal("100"), "best_bid": Decimal("99.9"), "best_ask": Decimal("100.1"),
            "withdrawable": Decimal("10"), "liquidation_px": Decimal("120"),
            "open_orders": [], "open_oids": set(), "fills_by_oid": {},
        }
        submitted_orders = []

        def fake_submit(exchange, coin, order, now, submitted_row, cache, cloid=None, audit_source="panic"):
            self.assertIsNotNone(cloid)
            submitted_orders.append(order)
            order.update({
                "status": "filled", "oid": 777,
                "filled_avg_px": "100", "filled_size": "0.1",
                "last_submit_status": {"filled": {"oid": 777, "avgPx": "100", "totalSz": "0.1"}},
            })
            return True

        with (
            patch("trail_worker.lifecycle_context", return_value=ctx),
            patch("trail_worker.lifecycle_p0_pool_reduce", side_effect=__import__("trail_worker").lifecycle_p0_trigger_existing_chain_reduce),
            patch("trail_worker.lifecycle_reconcile_birth_intents", return_value=False),
            patch("trail_worker.grid_panic_ratio", return_value=Decimal("0")),
            patch("trail_worker.grid_panic_ratio_threshold", return_value=Decimal("1")),
            patch("trail_worker.submit_grid_panic_reduce", side_effect=fake_submit) as submit_mock,
            patch("trail_worker.save_server_batch"),
        ):
            updated, changed = maintain_grid(
                row, {"grid_action_phase": "p0", "grid_rows": [row], "action_limit_headroom": 200}
            )

        self.assertTrue(changed)
        self.assertEqual(submit_mock.call_count, 1)
        self.assertEqual(submitted_orders[0]["size"], "0.3")
        self.assertTrue(submitted_orders[0]["reduce_only"])
        self.assertEqual(submitted_orders[0]["plan"]["order_type"], {"limit": {"tif": "Ioc"}})
        promoted = next(entry for entry in updated["levels"] if entry.get("economic_chain_id") == "existing-chain-3")
        self.assertEqual(promoted["status"], "filled")
        self.assertTrue(promoted["replacement_pending"])
        self.assertEqual(promoted["economic_chain_id"], "existing-chain-3")
        self.assertEqual(promoted["filled_size"], "0.1")
        remainder = [entry for entry in updated["levels"] if entry.get("economic_chain_id") == "existing-chain-3" and entry is not promoted]
        self.assertEqual(len(remainder), 1)
        self.assertEqual(remainder[0]["size"], "0.2")
        self.assertEqual(remainder[0]["p3_queue_seq"], 3)
        self.assertNotIn("birth_market_intents", updated)

    def test_p0_skips_under_minimum_chain_and_selects_oldest_eligible_chain(self) -> None:
        row = {
            "levels": [
                {
                    "side": "sell", "is_buy": False, "size": "0.3",
                    "status": "chain_debt", "p3_queue_seq": 1,
                    "economic_chain_id": "under-minimum",
                },
                {
                    "side": "sell", "is_buy": False, "size": "0.34",
                    "status": "chain_debt", "p3_queue_seq": 5,
                    "economic_chain_id": "eligible-later",
                },
                {
                    "side": "sell", "is_buy": False, "size": "0.36",
                    "status": "margin", "p3_queue_seq": 8,
                    "economic_chain_id": "eligible-last",
                },
            ],
        }

        entry, source = lifecycle_p0_reduce_candidate(
            row, Decimal("0.9"), Decimal("29.7"), set(), Decimal("29.704")
        )

        self.assertEqual(source, "p3")
        self.assertEqual(entry["economic_chain_id"], "eligible-later")

    def test_p0_min_trade_notional_rejection_restores_original_chain_and_seq(self) -> None:
        row = {
            "type": "grid", "status": "active", "grid_lifecycle_version": 2,
            "network": "mainnet", "account": "0xabc", "coin": "xyz:SOXL",
            "levels": [
                {
                    "side": "sell", "is_buy": False, "size": "0.3",
                    "status": "p0_market_pending", "economic_chain_id": "source-chain",
                    "p0_market_intent": {
                        "cloid": "0x00000000000000000000000000000001",
                        "stage": "awaiting_reconcile", "source": "p3",
                        "side": "sell", "size": "0.3", "limit_px": "29.704",
                        "original_status": "chain_debt", "original_seq": 123,
                        "p3_queue_seq": 123, "created_at": 100,
                    },
                },
            ],
        }
        class FakeInfo:
            def query_order_by_cloid(self, account, cloid):
                return {"order": {"status": "minTradeNtlRejected"}}

        ctx = {
            "row": row, "cache": {}, "info": FakeInfo(), "account": "0xabc",
            "coin": "xyz:SOXL",
            "now": 200, "position_size": Decimal("0.9"),
        }

        with (
            patch("trail_worker.audit_grid_action"),
            patch("trail_worker.persist_lifecycle_intent"),
        ):
            changed = lifecycle_p0_reconcile_existing_chain_reductions(
                row, ctx, ctx["cache"]
            )

        self.assertTrue(changed)
        restored = row["levels"][0]
        self.assertEqual(restored["status"], "chain_debt")
        self.assertEqual(restored["p3_queue_seq"], 123)
        self.assertEqual(restored["economic_chain_id"], "source-chain")
        self.assertNotIn("p0_market_intent", restored)

    def test_p0_old_filled_and_unknown_intents_do_not_block_other_chains(self) -> None:
        class FakeExchange:
            def _slippage_price(self, coin, is_buy, slippage, reference_price):
                return reference_price

        class FakeInfo:
            def query_order_by_cloid(self, account, cloid):
                raise TimeoutError()

        filled = {
            "side": "buy", "size": "0.3", "status": "filled", "oid": 777,
            "replacement_pending": True, "economic_chain_id": "filled-chain",
            "p0_market_intent": {"stage": "filled", "oid": 777},
        }
        unknown = {
            "side": "buy", "size": "0.3", "status": "p0_market_pending",
            "economic_chain_id": "unknown-chain",
            "p0_market_intent": {
                "stage": "awaiting_reconcile", "cloid": "0x00000000000000000000000000000001",
            },
        }
        available = {
            "side": "buy", "is_buy": True, "size": "0.3", "price": "99",
            "status": "chain_debt", "p3_queue_seq": 5,
            "economic_chain_id": "available-chain",
        }
        row = {
            "type": "grid", "status": "active", "grid_lifecycle_version": 2,
            "gap_rate": "0.01", "sz_decimals": 2,
            "levels": [filled, unknown, available],
        }
        ctx = {
            "network": "mainnet", "account": "0xabc", "coin": "BTC",
            "asset": {"szDecimals": 2, "maxLeverage": 20},
            "exchange": FakeExchange(), "info": FakeInfo(), "now": 123,
            "now_ms": 123000, "position_size": Decimal("-1"),
            "position_value": Decimal("-100"), "current_mid": Decimal("100"),
            "best_bid": Decimal("99.9"), "best_ask": Decimal("100.1"),
            "withdrawable": Decimal("10"), "liquidation_px": Decimal("120"),
            "open_orders": [], "open_oids": set(), "fills_by_oid": {},
        }
        def fake_submit(exchange, coin, order, now, submitted_row, cache, **kwargs):
            order.update({"status": "filled", "oid": 778, "filled_avg_px": "100",
                          "filled_size": "0.3",
                          "last_submit_status": {"filled": {"oid": 778, "avgPx": "100", "totalSz": "0.3"}}})
            self.assertEqual(order["economic_chain_id"], "available-chain")
            return True

        cache = {"grid_action_phase": "p0", "grid_rows": [row], "action_limit_headroom": 200}
        with (
            patch("trail_worker.lifecycle_context", return_value=ctx),
            patch("trail_worker.lifecycle_p0_pool_reduce", side_effect=__import__("trail_worker").lifecycle_p0_trigger_existing_chain_reduce),
            patch("trail_worker.lifecycle_reconcile_birth_intents", return_value=False),
            patch("trail_worker.grid_panic_ratio", return_value=Decimal("0.5")),
            patch("trail_worker.grid_panic_ratio_threshold", return_value=Decimal("1")),
            patch("trail_worker.submit_grid_panic_reduce", side_effect=fake_submit) as submit,
            patch("trail_worker.persist_lifecycle_intent"),
            patch("trail_worker.audit_grid_action"),
        ):
            maintain_grid(row, cache)
        self.assertEqual(submit.call_count, 1)
        self.assertTrue(filled["replacement_pending"])
        self.assertEqual(filled["p0_market_intent"]["stage"], "filled")
        self.assertEqual(unknown["p0_market_intent"]["stage"], "awaiting_reconcile")

    def test_p0_active_fallback_cancels_farthest_reduction_and_keeps_size(self) -> None:
        class FakeExchange:
            def __init__(self):
                self.cancelled = []

            def _slippage_price(self, coin, is_buy, slippage, reference_price):
                return reference_price

            def bulk_cancel(self, requests):
                self.cancelled.extend(requests)
                return {"status": "ok", "response": {"data": {"statuses": ["success"]}}}

        exchange = FakeExchange()
        row = {
            "type": "grid", "status": "active", "grid_lifecycle_version": 2,
            "network": "mainnet", "account": "0xabc", "coin": "BTC",
            "gap_rate": "0.01", "sz_decimals": 2,
            "levels": [
                {"side": "sell", "is_buy": False, "size": "0.4", "price": "105", "status": "active", "oid": 1, "economic_chain_id": "near-chain"},
                {"side": "sell", "is_buy": False, "size": "0.25", "price": "120", "status": "active", "oid": 2, "economic_chain_id": "far-chain"},
            ],
        }
        ctx = {
            "network": "mainnet", "account": "0xabc", "coin": "BTC",
            "asset": {"szDecimals": 2, "maxLeverage": 20}, "exchange": exchange,
            "info": object(), "now": 123, "now_ms": 123000,
            "position_size": Decimal("1"), "position_value": Decimal("100"),
            "current_mid": Decimal("100"), "best_bid": Decimal("99.9"), "best_ask": Decimal("100.1"),
            "withdrawable": Decimal("10"), "liquidation_px": Decimal("80"),
            "open_orders": [], "open_oids": {1, 2}, "fills_by_oid": {},
        }
        submitted_orders = []

        def fake_submit(_exchange, _coin, order, _now, _row, _cache, cloid=None, audit_source="panic"):
            submitted_orders.append(order)
            order.update({
                "status": "filled", "oid": 778, "filled_avg_px": "100", "filled_size": "0.25",
                "last_submit_status": {"filled": {"oid": 778, "avgPx": "100", "totalSz": "0.25"}},
            })
            return True

        with (
            patch("trail_worker.lifecycle_context", return_value=ctx),
            patch("trail_worker.lifecycle_p0_pool_reduce", side_effect=__import__("trail_worker").lifecycle_p0_trigger_existing_chain_reduce),
            patch("trail_worker.lifecycle_reconcile_birth_intents", return_value=False),
            patch("trail_worker.grid_panic_ratio", return_value=Decimal("0.5")),
            patch("trail_worker.grid_panic_ratio_threshold", return_value=Decimal("1")),
            patch("trail_worker.submit_grid_panic_reduce", side_effect=fake_submit),
            patch("trail_worker.save_server_batch"),
        ):
            updated, changed = maintain_grid(
                row, {"grid_action_phase": "p0", "grid_rows": [row], "action_limit_headroom": 200}
            )

        self.assertTrue(changed)
        self.assertEqual(exchange.cancelled, [{"coin": "BTC", "oid": 2}])
        self.assertEqual(submitted_orders[0]["size"], "0.25")
        self.assertTrue(submitted_orders[0]["reduce_only"])
        self.assertEqual(
            next(entry for entry in updated["levels"] if entry.get("economic_chain_id") == "far-chain")["status"],
            "filled",
        )
        self.assertEqual(
            next(entry for entry in updated["levels"] if entry.get("economic_chain_id") == "near-chain")["status"],
            "active",
        )

    def test_p0_protects_opposite_inventory_without_p10_dispatch(self) -> None:
        class FakeExchange:
            def _slippage_price(self, coin, is_buy, slippage, reference_price):
                return reference_price

        row = {
            "type": "grid", "status": "active", "grid_lifecycle_version": 2,
            "network": "mainnet", "account": "0xabc", "coin": "BTC",
            "position_limit_mode": "limit",
            "min_position_value": "150", "max_position_value": "250",
            "levels": [],
        }
        ctx = {
            "network": "mainnet", "account": "0xabc", "coin": "BTC",
            "asset": {"szDecimals": 2, "maxLeverage": 20}, "exchange": FakeExchange(),
            "info": object(), "now": 123, "now_ms": 123000,
            "position_size": Decimal("-1"), "position_value": Decimal("100"),
            "current_mid": Decimal("100"), "best_bid": Decimal("99.9"), "best_ask": Decimal("100.1"),
            "withdrawable": Decimal("10"), "liquidation_px": Decimal("120"),
            "open_orders": [], "open_oids": set(), "fills_by_oid": {},
        }
        cache = {
            "grid_action_phase": "p0", "grid_rows": [row], "action_limit_headroom": 200,
        }

        with (
            patch("trail_worker.lifecycle_context", return_value=ctx),
            patch("trail_worker.lifecycle_p0_pool_reduce", return_value=True) as pool_reduce,
            patch("trail_worker.lifecycle_reconcile_birth_intents", return_value=False),
            patch("trail_worker.grid_panic_ratio", return_value=Decimal("0")),
            patch("trail_worker.grid_panic_ratio_threshold", return_value=Decimal("100")),
            patch("trail_worker.audit_grid_action") as audit_mock,
        ):
            updated, changed = maintain_grid(row, cache)
            cache["grid_action_phase"] = "p10"
            _updated, p10_changed = maintain_grid(row, cache)

        self.assertFalse(p10_changed)
        self.assertNotIn("p10_status", updated)
        self.assertNotIn("p0_wrong_direction_waiting_for_p10", updated)
        self.assertIn(
            ("mainnet", "0xabc", "BTC"),
            cache.get("lifecycle_p0_attempted_coins", set()),
        )
        pool_reduce.assert_called_once()
        audit_mock.assert_not_called()

    def test_p2_runs_p5_anomaly_scan_under_original_deficit_gate(self) -> None:
        row = {
            "type": "grid", "status": "active", "grid_lifecycle_version": 2,
            "network": "mainnet", "account": "0xabc", "coin": "BTC", "levels": [],
        }
        ctx = {
            "network": "mainnet", "account": "0xabc", "coin": "BTC",
            "asset": {"szDecimals": 2, "maxLeverage": 20}, "exchange": object(),
            "info": object(), "now": 123, "now_ms": 123000,
            "position_size": Decimal("0"), "position_value": Decimal("0"),
            "current_mid": Decimal("100"), "best_bid": Decimal("99.9"), "best_ask": Decimal("100.1"),
            "withdrawable": Decimal("10"), "liquidation_px": None,
            "open_orders": [], "open_oids": set(), "fills_by_oid": {},
        }
        cache = {"grid_action_phase": "p2", "action_limit_raw_deficit": -101}
        with (
            patch("trail_worker.lifecycle_context", return_value=ctx),
            patch("trail_worker.lifecycle_process_fills", return_value=(0, False)),
            patch("trail_worker.lifecycle_process_anomalies", return_value=(1, True)) as anomaly_scan,
        ):
            _updated, changed = maintain_grid(row, cache)
        self.assertTrue(changed)
        anomaly_scan.assert_called_once_with(row, ctx, cache)
        self.assertEqual(
            cache["grid_lifecycle_counters"][id(row)]["p2_anomalies_recovered"], 1
        )

    def test_p6_dispatches_partial_debt_accumulator(self) -> None:
        row = {"type": "grid", "status": "active", "levels": []}
        with patch("trail_worker.maintain_grid_p8", return_value=(row, True)) as accumulate:
            updated, changed = maintain_grid(row, {"grid_action_phase": "p6"})
        self.assertTrue(changed)
        self.assertIs(updated, row)
        accumulate.assert_called_once_with(row, {"grid_action_phase": "p6"})

    def test_p0_wrong_direction_only_applies_to_opposite_sign(self) -> None:
        long_row = {
            "position_limit_mode": "limit",
            "min_position_value": "150", "max_position_value": "250",
        }
        short_row = {
            "position_limit_mode": "limit",
            "min_position_value": "-250", "max_position_value": "-150",
        }
        crossing_row = {
            "position_limit_mode": "limit",
            "min_position_value": "-50", "max_position_value": "50",
        }

        self.assertTrue(
            grid_position_opposes_limit_target(
                long_row, Decimal("-1"), Decimal("100")
            )
        )
        self.assertFalse(
            grid_position_opposes_limit_target(
                long_row, Decimal("1"), Decimal("100")
            )
        )
        self.assertTrue(
            grid_position_opposes_limit_target(
                short_row, Decimal("1"), Decimal("100")
            )
        )
        self.assertFalse(
            grid_position_opposes_limit_target(
                short_row, Decimal("-1"), Decimal("100")
            )
        )
        self.assertFalse(
            grid_position_opposes_limit_target(
                crossing_row, Decimal("-1"), Decimal("100")
            )
        )
        self.assertFalse(
            grid_position_opposes_limit_target(
                long_row, Decimal("0"), Decimal("0")
            )
        )

    def test_p0_attempt_blocks_new_p4_and_p10_for_coin_in_same_worker_round(self) -> None:
        class FakeExchange:
            def _slippage_price(self, coin, is_buy, slippage, reference_price):
                return reference_price

        row = {
            "type": "grid", "status": "active", "grid_lifecycle_version": 2,
            "network": "mainnet", "account": "0xabc", "coin": "BTC",
            "gap_rate": "0.01", "sz_decimals": 2,
            "levels": [{
                "side": "buy", "is_buy": True, "size": "0.3", "price": "99",
                "status": "chain_debt", "p3_queue_seq": 3,
                "economic_chain_id": "existing-chain", "grid_leg": 1,
            }],
        }
        ctx = {
            "network": "mainnet", "account": "0xabc", "coin": "BTC",
            "asset": {"szDecimals": 2, "maxLeverage": 20}, "exchange": FakeExchange(),
            "info": object(), "now": 123, "now_ms": 123000,
            "position_size": Decimal("-1"), "position_value": Decimal("-100"),
            "current_mid": Decimal("100"), "best_bid": Decimal("99.9"), "best_ask": Decimal("100.1"),
            "withdrawable": Decimal("10"), "liquidation_px": Decimal("120"),
            "open_orders": [], "open_oids": set(), "fills_by_oid": {},
        }
        cache = {
            "grid_action_phase": "p0", "grid_rows": [row], "action_limit_headroom": 200,
        }

        with (
            patch("trail_worker.lifecycle_context", return_value=ctx),
            patch("trail_worker.lifecycle_reconcile_birth_intents", return_value=False),
            patch("trail_worker.grid_panic_ratio", return_value=Decimal("0")),
            patch("trail_worker.grid_panic_ratio_threshold", return_value=Decimal("1")),
            patch("trail_worker.submit_grid_panic_reduce", side_effect=TimeoutError("unknown result")),
            patch("trail_worker.lifecycle_p4_zero_target_reduce") as p4_submit,
            patch("trail_worker.audit_grid_action") as audit_mock,
            patch("trail_worker.save_server_batch"),
        ):
            maintain_grid(row, cache)
            attempt_key = ("mainnet", "0xabc", "BTC")
            self.assertIn(attempt_key, cache["lifecycle_p0_attempted_coins"])
            self.assertEqual(cache["grid_lifecycle_counters"][id(row)]["p0_attempted"], 1)

            cache["grid_action_phase"] = "p4"
            maintain_grid(row, cache)
            cache["grid_action_phase"] = "p10"
            maintain_grid(row, cache)

        p4_submit.assert_not_called()
        self.assertIn(
            "grid_p4_after_p0_skipped",
            [call.args[0] for call in audit_mock.call_args_list],
        )

    def test_retired_p10_phase_does_not_reconcile_legacy_intent(self) -> None:
        row = {
            "type": "grid", "status": "active", "grid_lifecycle_version": 2,
            "network": "mainnet", "account": "0xabc", "coin": "BTC",
            "levels": [],
            "p10_promotion_intent": {"cloid": "0x1", "status": "awaiting_reconcile"},
        }
        ctx = {
            "network": "mainnet", "account": "0xabc", "coin": "BTC",
            "asset": {"szDecimals": 2, "maxLeverage": 20}, "exchange": object(),
            "info": object(), "now": 123, "now_ms": 123000,
            "position_size": Decimal("1"), "position_value": Decimal("100"),
            "current_mid": Decimal("100"), "best_bid": Decimal("99.9"), "best_ask": Decimal("100.1"),
            "withdrawable": Decimal("10"), "liquidation_px": Decimal("80"),
            "open_orders": [], "open_oids": set(), "fills_by_oid": {},
        }
        cache = {
            "grid_action_phase": "p10", "grid_rows": [row], "action_limit_headroom": 200,
            "lifecycle_p0_attempted_coins": {("mainnet", "0xabc", "BTC")},
        }

        with patch("trail_worker.lifecycle_context", return_value=ctx):
            _updated, changed = maintain_grid(row, cache)

        self.assertEqual(
            row["p10_promotion_intent"],
            {"cloid": "0x1", "status": "awaiting_reconcile"},
        )
        self.assertIn("p10_promotion_intent", row)

    def test_spot_usdc_withdrawable_matches_worker_total_minus_hold(self) -> None:
        self.assertEqual(
            spot_usdc_withdrawable(
                {
                    "balances": [
                        {"token": 0, "coin": "USDC", "total": "123.45", "hold": "23.4"},
                    ]
                }
            ),
            Decimal("100.05"),
        )
        self.assertEqual(
            spot_usdc_withdrawable(
                {"balances": [{"token": 0, "coin": "USDC", "total": "5", "hold": "8"}]}
            ),
            Decimal("0"),
        )
        self.assertIsNone(spot_usdc_withdrawable({"balances": []}))

    def test_withdrawable_reduce_only_starts_below_five(self) -> None:
        self.assertTrue(account_withdrawable_reduce_only(Decimal("4.99")))
        self.assertFalse(account_withdrawable_reduce_only(Decimal("5")))
        self.assertFalse(account_withdrawable_reduce_only(Decimal("9.99")))
        self.assertFalse(account_withdrawable_reduce_only(Decimal("50")))
        self.assertFalse(account_withdrawable_reduce_only(None))

    def test_withdrawable_pause_remains_active_below_ten(self) -> None:
        self.assertTrue(account_withdrawable_pause_active(Decimal("4.99")))
        self.assertTrue(account_withdrawable_pause_active(Decimal("5")))
        self.assertTrue(account_withdrawable_pause_active(Decimal("9.99")))
        self.assertFalse(account_withdrawable_pause_active(Decimal("10")))
        self.assertFalse(account_withdrawable_pause_active(None))

    def test_withdrawable_pause_phase_escalates_at_five_and_zero(self) -> None:
        self.assertEqual(account_withdrawable_pause_phase(Decimal("0")), GRID_ACTION_PHASE_P0)
        self.assertEqual(
            account_withdrawable_pause_phase(Decimal("0.01")),
            GRID_ACTION_PHASE_P1_WITHDRAWABLE,
        )
        self.assertEqual(
            account_withdrawable_pause_phase(Decimal("4.99")),
            GRID_ACTION_PHASE_P1_WITHDRAWABLE,
        )
        self.assertEqual(account_withdrawable_pause_phase(Decimal("5")), GRID_ACTION_PHASE_P2)
        self.assertEqual(account_withdrawable_pause_phase(Decimal("9.99")), GRID_ACTION_PHASE_P2)
        self.assertIsNone(account_withdrawable_pause_phase(Decimal("10")))
        self.assertIsNone(account_withdrawable_pause_phase(None))

    def test_withdrawable_protection_allows_every_paused_type_on_reduce_side(self) -> None:
        paused_statuses = {
            "paused_max",
            "paused_limit",
            "paused_margin",
            "paused_reduce_capacity",
            "paused_action_limit",
            "paused_replacement",
            "paused_risk_density",
            "paused_roe",
            "paused_active_cap",
            "paused_withdrawable",
        }

        for status in paused_statuses:
            with self.subTest(status=status):
                self.assertTrue(
                    withdrawable_protected_paused_restore(
                        {"side": "sell", "is_buy": False, "status": status},
                        Decimal("1"),
                        True,
                    )
                )
        self.assertFalse(
            withdrawable_protected_paused_restore(
                {"side": "buy", "is_buy": True, "status": "paused_withdrawable"},
                Decimal("1"),
                True,
            )
        )
        self.assertFalse(
            withdrawable_protected_paused_restore(
                {"side": "sell", "is_buy": False, "status": "paused_withdrawable"},
                Decimal("1"),
                False,
            )
        )

    def test_withdrawable_protected_reduce_only_capacity_uses_real_position_not_limit_floor(self) -> None:
        row = {
            "position_limit_mode": "limit",
            "min_position_value": "150",
            "max_position_value": "500",
            "levels": [
                {
                    "side": "sell",
                    "is_buy": False,
                    "status": "active",
                    "oid": 1,
                    "price": "100",
                    "size": "0.4",
                    "reduce_only": False,
                }
            ],
        }
        order = {
            "side": "sell",
            "is_buy": False,
            "price": "100",
            "size": "0.6",
            "reduce_only": True,
        }

        self.assertFalse(
            grid_reduce_only_capacity_available(
                row,
                order,
                Decimal("1"),
                Decimal("200"),
            )
        )
        self.assertTrue(
            grid_reduce_only_capacity_available(
                row,
                order,
                Decimal("1"),
                Decimal("200"),
                withdrawable_protected_restore=True,
            )
        )
        order["size"] = "0.61"
        self.assertFalse(
            grid_reduce_only_capacity_available(
                row,
                order,
                Decimal("1"),
                Decimal("200"),
                withdrawable_protected_restore=True,
            )
        )

    def test_withdrawable_protected_restore_quota_is_shared_across_action_phases(self) -> None:
        cache = {}

        self.assertTrue(
            withdrawable_protected_restore_submission_available(
                cache, "mainnet", "0xabc", "xyz:SPCX", "sell"
            )
        )
        mark_withdrawable_protected_restore_submitted(
            cache, "mainnet", "0xabc", "xyz:SPCX", "sell"
        )
        self.assertFalse(
            withdrawable_protected_restore_submission_available(
                cache, "mainnet", "0xabc", "xyz:SPCX", "sell"
            )
        )
        self.assertTrue(
            withdrawable_protected_restore_submission_available(
                cache, "mainnet", "0xabc", "xyz:SPCX", "buy"
            )
        )

    def test_limit_chase_direction_uses_signed_limit_bounds_without_reduce_only_assumptions(self) -> None:
        row = {
            "position_limit_mode": "limit",
            "min_position_value": "100",
            "max_position_value": "500",
        }

        self.assertTrue(grid_limit_chase_direction(row, Decimal("1"), Decimal("50")))
        self.assertFalse(grid_limit_chase_direction(row, Decimal("1"), Decimal("550")))
        self.assertIsNone(grid_limit_chase_direction(row, Decimal("1"), Decimal("100")))
        self.assertIsNone(grid_limit_chase_direction(row, Decimal("1"), Decimal("500")))
        self.assertIsNone(
            grid_limit_chase_direction(
                {**row, "position_limit_mode": "abs"},
                Decimal("1"),
                Decimal("550"),
            )
        )

    def test_withdrawable_pause_selects_oldest_active_non_reduce_only_order_across_account(self) -> None:
        account = "0xAbC"
        protected = {
            "side": "buy",
            "status": "active",
            "oid": 1,
            "reduce_only": False,
            "replace_never_cancel": True,
        }
        reduce_only = {"side": "sell", "status": "active", "oid": 2, "reduce_only": True}
        paused = {"side": "buy", "status": "paused_active_cap", "oid": 3, "reduce_only": False}
        oldest_eligible = {
            "side": "sell",
            "status": "active",
            "oid": "8",
            "timestamp": 1000,
            "reduce_only": False,
        }
        newer_eligible = {
            "side": "buy",
            "status": "active",
            "oid": 4,
            "timestamp": 2000,
            "reduce_only": False,
        }
        other_account = {"side": "buy", "status": "active", "oid": 0, "reduce_only": False}
        first_row = {
            "type": "grid",
            "status": "active",
            "network": "mainnet",
            "account": account,
            "levels": [protected, reduce_only, paused, newer_eligible],
        }
        second_row = {
            "type": "grid",
            "status": "active",
            "network": "mainnet",
            "account": account.lower(),
            "levels": [oldest_eligible],
        }
        rows = [
            first_row,
            second_row,
            {
                "type": "grid",
                "status": "active",
                "network": "mainnet",
                "account": "0xdef",
                "levels": [other_account],
            },
        ]

        self.assertEqual(
            oldest_active_non_reduce_only_grid_entry(rows, "mainnet", account),
            (second_row, oldest_eligible),
        )

    def test_withdrawable_pause_timestamp_falls_back_to_submitted_at(self) -> None:
        self.assertEqual(grid_entry_timestamp_ms({"timestamp": 123456}), 123456)
        self.assertEqual(grid_entry_timestamp_ms({"submitted_at": 123}), 123000)
        self.assertIsNone(grid_entry_timestamp_ms({}))

        account = "0xabc"
        timestamped = {
            "side": "buy",
            "status": "active",
            "oid": 20,
            "timestamp": 2000,
            "reduce_only": False,
        }
        legacy_older = {
            "side": "sell",
            "status": "active",
            "oid": 30,
            "submitted_at": 1,
            "reduce_only": False,
        }
        missing_time = {
            "side": "buy",
            "status": "active",
            "oid": 1,
            "reduce_only": False,
        }
        row = {
            "type": "grid",
            "status": "active",
            "network": "mainnet",
            "account": account,
            "levels": [timestamped, legacy_older, missing_time],
        }

        self.assertEqual(
            oldest_active_non_reduce_only_grid_entry([row], "mainnet", account),
            (row, legacy_older),
        )

    def test_withdrawable_pause_is_claimed_once_per_account_per_run(self) -> None:
        account = "0xabc"
        first_row = {
            "type": "grid",
            "status": "active",
            "network": "mainnet",
            "account": account,
            "levels": [
                {
                    "side": "buy",
                    "status": "active",
                    "oid": 9,
                    "timestamp": 9000,
                    "reduce_only": False,
                }
            ],
        }
        second_entry = {
            "side": "sell",
            "status": "active",
            "oid": 4,
            "timestamp": 4000,
            "reduce_only": False,
        }
        second_row = {
            "type": "grid",
            "status": "active",
            "network": "mainnet",
            "account": account,
            "levels": [second_entry],
        }
        rows = [first_row, second_row]
        cache = {}

        self.assertIsNone(claim_withdrawable_pause_entry(first_row, rows, "mainnet", account, cache))
        self.assertIs(
            claim_withdrawable_pause_entry(second_row, rows, "mainnet", account, cache),
            second_entry,
        )
        self.assertIsNone(claim_withdrawable_pause_entry(second_row, rows, "mainnet", account, cache))

    def test_reverse_grid_strategy_negates_signed_limit_and_avg(self) -> None:
        lower, upper, avg = reversed_grid_strategy_values(
            {
                "position_limit_mode": "limit",
                "min_position_value": "-25",
                "max_position_value": "500",
                "avg": "50",
            }
        )

        self.assertEqual(lower, Decimal("-500"))
        self.assertEqual(upper, Decimal("25"))
        self.assertEqual(avg, Decimal("-50"))

    def test_reverse_grid_strategy_preserves_missing_avg(self) -> None:
        lower, upper, avg = reversed_grid_strategy_values(
            {
                "position_limit_mode": "limit",
                "min_position_value": "-300",
                "max_position_value": "0",
                "avg": None,
            }
        )

        self.assertEqual(lower, Decimal("0"))
        self.assertEqual(upper, Decimal("300"))
        self.assertIsNone(avg)

    def test_reverse_grid_command_persists_reversed_limit_and_avg(self) -> None:
        row = {
            "type": "grid",
            "status": "active",
            "network": "mainnet",
            "account": "0xabc",
            "coin": "xyz:SPCX",
            "position_limit_mode": "limit",
            "min_position_value": "-25",
            "max_position_value": "500",
            "avg": "50",
            "trend": "0",
            "gap": "0.5%",
            "gap_rate": "0.005",
            "levels": [],
        }
        args = Namespace(
            network="mainnet",
            grid_reverse=True,
            grid_position_limit_mode=None,
            grid_position_min_value=None,
            grid_position_limit_value=None,
            grid_min=None,
            gap=None,
            trend=None,
            grid_avg=None,
            explain=False,
            dry_run=False,
        )

        with patch("hl_order.load_server_batch", return_value=[row]), \
             patch("hl_order.current_position_size_value", return_value=(Decimal("0"), Decimal("0"))), \
             patch("hl_order.refresh_grid_row_strategy_params"), \
             patch("hl_order.save_server_batch") as save_batch, \
             patch("hl_order.print_grid_batch_status"):
            modify_grid_batch_order(
                args,
                exchange=object(),
                info=object(),
                account="0xabc",
                coin="xyz:SPCX",
                dex="xyz",
                asset={},
                max_leverage=5,
                current_mid=Decimal("1"),
                slippage=Decimal("0.05"),
                price_rate=None,
            )

        self.assertEqual(row["position_limit_mode"], "limit")
        self.assertEqual(row["min_position_value"], "-500")
        self.assertEqual(row["max_position_value"], "25")
        self.assertEqual(row["avg"], "-50")
        self.assertEqual(row["note"], "reversed grid limit and avg; existing orders kept")
        save_batch.assert_called_once()

    def test_grid_modify_add_shifts_limit_and_existing_avg(self) -> None:
        row = {
            "type": "grid",
            "status": "active",
            "network": "mainnet",
            "account": "0xabc",
            "coin": "BTC",
            "position_limit_mode": "limit",
            "min_position_value": "-300",
            "max_position_value": "300",
            "avg": "50",
            "trend": "0",
            "gap": "0.5%",
            "gap_rate": "0.005",
            "levels": [],
        }
        args = Namespace(
            network="mainnet",
            grid_reverse=False,
            grid_add="10",
            grid_position_limit_mode=None,
            grid_position_min_value=None,
            grid_position_limit_value=None,
            grid_min=None,
            gap=None,
            trend=None,
            grid_avg=None,
            explain=False,
            dry_run=False,
        )

        with patch("hl_order.load_server_batch", return_value=[row]), \
             patch("hl_order.current_position_size_value", return_value=(Decimal("0"), Decimal("0"))), \
             patch("hl_order.refresh_grid_row_strategy_params"), \
             patch("hl_order.save_server_batch") as save_batch, \
             patch("hl_order.print_grid_batch_status"):
            modify_grid_batch_order(
                args,
                exchange=object(),
                info=object(),
                account="0xabc",
                coin="BTC",
                dex="",
                asset={},
                max_leverage=5,
                current_mid=Decimal("1"),
                slippage=Decimal("0.05"),
                price_rate=None,
            )

        self.assertEqual(row["min_position_value"], "-290")
        self.assertEqual(row["max_position_value"], "310")
        self.assertEqual(row["avg"], "60")
        save_batch.assert_called_once()

    def test_grid_modify_add_negative_shifts_limit_without_creating_avg(self) -> None:
        row = {
            "type": "grid",
            "status": "active",
            "network": "mainnet",
            "account": "0xabc",
            "coin": "BTC",
            "position_limit_mode": "limit",
            "min_position_value": "-300",
            "max_position_value": "300",
            "avg": None,
            "trend": "0",
            "gap": "0.5%",
            "gap_rate": "0.005",
            "levels": [],
        }
        args = Namespace(
            network="mainnet",
            grid_reverse=False,
            grid_add="-10",
            grid_position_limit_mode=None,
            grid_position_min_value=None,
            grid_position_limit_value=None,
            grid_min=None,
            gap=None,
            trend=None,
            grid_avg=None,
            explain=False,
            dry_run=False,
        )

        with patch("hl_order.load_server_batch", return_value=[row]), \
             patch("hl_order.current_position_size_value", return_value=(Decimal("0"), Decimal("0"))), \
             patch("hl_order.refresh_grid_row_strategy_params"), \
             patch("hl_order.save_server_batch"), \
             patch("hl_order.print_grid_batch_status"):
            modify_grid_batch_order(
                args,
                exchange=object(),
                info=object(),
                account="0xabc",
                coin="BTC",
                dex="",
                asset={},
                max_leverage=5,
                current_mid=Decimal("1"),
                slippage=Decimal("0.05"),
                price_rate=None,
            )

        self.assertEqual(row["min_position_value"], "-310")
        self.assertEqual(row["max_position_value"], "290")
        self.assertIsNone(row["avg"])

    def test_grid_target_is_sixteen_and_migrates_old_defaults(self) -> None:
        self.assertEqual(GRID_TARGET_ORDERS_PER_SIDE, 16)
        self.assertEqual(grid_target_orders_per_side({"target_orders_per_side": 5}), 16)
        self.assertEqual(grid_target_orders_per_side({"target_orders_per_side": 10}), 16)
        self.assertEqual(grid_target_orders_per_side({"target_orders_per_side": 12}), 12)

    def test_batch_persist_failure_cancels_submitted_orders(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.requests = []

            def bulk_cancel(self, requests: list[dict]) -> dict:
                self.requests.append(requests)
                return {"status": "ok", "response": {"data": {"statuses": ["success", "success"]}}}

        exchange = FakeExchange()
        with patch("hl_order.append_server_batch", side_effect=OSError("disk full")):
            with self.assertRaisesRegex(RuntimeError, "submitted orders were cancelled"):
                append_server_batch_or_cancel_orders({}, exchange, "BTC", {22, 11})

        self.assertEqual(exchange.requests, [[{"coin": "BTC", "oid": 11}, {"coin": "BTC", "oid": 22}]])

    def test_batch_persist_failure_reports_unconfirmed_orders(self) -> None:
        class FakeExchange:
            def bulk_cancel(self, requests: list[dict]) -> dict:
                return {
                    "status": "ok",
                    "response": {"data": {"statuses": ["success", {"error": "order was already filled"}]}},
                }

        with patch("hl_order.append_server_batch", side_effect=OSError("disk full")):
            with self.assertRaisesRegex(RuntimeError, r"orders may still be active: \[22\].*already filled"):
                append_server_batch_or_cancel_orders({}, FakeExchange(), "BTC", {11, 22})

    def test_user_action_rate_limit_metrics_formats_deficit(self) -> None:
        class FakeInfo:
            def post(self, path: str, payload: dict) -> dict:
                if path != "/info" or payload.get("type") != "userRateLimit":
                    raise AssertionError("unexpected userRateLimit request")
                return {"nRequestsUsed": 209725, "nRequestsCap": 207711}

        self.assertEqual(
            user_action_rate_limit_metrics(FakeInfo(), "0xabc"),
            {"nRequestsUsed": "209725", "nRequestsCap": "207711", "deficit": "2014"},
        )

    def test_worker_api_proxy_records_phase_context_latency_count_and_errors(self) -> None:
        class FakeInfo:
            def user_state(self, account, dex=""):
                return {"account": account, "dex": dex}

            def all_mids(self, dex=""):
                raise RuntimeError("temporary info failure")

        cache = {
            "grid_action_phase": "p1_paused_replacement",
            "api_stat_context": "mkts:USTECH",
        }
        proxy = WorkerApiProxy(FakeInfo(), cache, "info")

        with patch("trail_worker.time.monotonic", side_effect=[1.0, 1.125, 2.0, 2.5]):
            self.assertEqual(proxy.user_state("acct", dex="mkts"), {"account": "acct", "dex": "mkts"})
            with self.assertRaisesRegex(RuntimeError, "temporary info failure"):
                proxy.all_mids("mkts")

        user_state = cache["api_stats"]["p1_paused_replacement|mkts:USTECH|info.user_state"]
        all_mids = cache["api_stats"]["p1_paused_replacement|mkts:USTECH|info.all_mids"]
        self.assertEqual(user_state["count"], 1)
        self.assertEqual(user_state["errors"], 0)
        self.assertEqual(user_state["total_ms"], 125.0)
        self.assertEqual(all_mids["count"], 1)
        self.assertEqual(all_mids["errors"], 1)
        self.assertEqual(all_mids["max_ms"], 500.0)

    def test_worker_api_proxy_hard_times_out_user_fills_read(self) -> None:
        class SlowInfo:
            def user_fills_by_time(self, account, start_ms, end_ms):
                time.sleep(0.2)
                return []

        cache = {"grid_action_phase": "p1", "api_stat_context": "XYZ100"}
        proxy = WorkerApiProxy(SlowInfo(), cache, "info")

        with (
            patch("trail_worker.GRID_USER_FILLS_HARD_TIMEOUT_SECONDS", 0.02),
            self.assertRaisesRegex(TimeoutError, "info.user_fills_by_time hard timeout after 0.02s"),
        ):
            proxy.user_fills_by_time("acct", 1, 2)

        timing = cache["api_stats"]["p1|XYZ100|info.user_fills_by_time"]
        self.assertEqual(timing["count"], 1)
        self.assertEqual(timing["errors"], 1)

    def test_worker_api_proxy_does_not_hard_timeout_exchange_writes(self) -> None:
        class FakeExchange:
            def order(self):
                return {"status": "ok"}

        proxy = WorkerApiProxy(FakeExchange(), {}, "exchange")
        with patch("trail_worker.worker_api_hard_timeout") as timeout_mock:
            self.assertEqual(proxy.order(), {"status": "ok"})
        timeout_mock.assert_not_called()

    def test_emit_worker_api_stats_writes_jsonl_and_prints_top_calls(self) -> None:
        cache = {
            "run_started_at": 100,
            "run_monotonic_started_at": 10.0,
            "grid_action_phase": "p0",
            "api_stat_context": "BTC",
        }
        record_worker_api_timing(cache, "info", "user_state", 0.25)
        record_worker_api_timing(cache, "exchange", "order", 0.75, error=True)

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "trail-api-timing.jsonl"
            with (
                patch("trail_worker.API_TIMING_LOG_PATH", path),
                patch("trail_worker.time.monotonic", return_value=12.0),
                patch("trail_worker.time.time", return_value=123),
                patch("builtins.print") as print_mock,
            ):
                payload = emit_worker_api_stats(cache)

            self.assertIsNotNone(payload)
            saved = json.loads(path.read_text(encoding="utf-8"))
            self.assertEqual(saved["request_count"], 2)
            self.assertEqual(saved["error_count"], 1)
            self.assertEqual(saved["api_total_ms"], 1000.0)
            self.assertEqual(saved["run_elapsed_ms"], 2000.0)
            self.assertEqual(saved["methods"][0]["method"], "exchange.order")
            self.assertEqual(saved["methods"][0]["context"], "BTC")
            self.assertIn("requests=2", print_mock.call_args.args[0])

    def test_precheck_action_limit_blocks_p1_when_used_reaches_cap(self) -> None:
        class FakeInfo:
            def __init__(self) -> None:
                self.calls = 0

            def post(self, path: str, payload: dict) -> dict:
                self.calls += 1
                if path != "/info" or payload.get("type") != "userRateLimit":
                    raise AssertionError("unexpected userRateLimit request")
                return {"nRequestsUsed": 209689, "nRequestsCap": 207702}

        info = FakeInfo()
        cache: dict = {}
        with patch("trail_worker.random.random", return_value=0.99):
            error = precheck_action_limit(info, "0xabc", cache, "mainnet", 123)

        self.assertIn("deficit=1987", error or "")
        self.assertEqual(cache["action_limit_error"], error)
        self.assertEqual(cache["action_limit_at"], 123)
        self.assertEqual(action_limit_p1_budget_remaining(cache), 0)
        self.assertFalse(cache.get("action_limit_p1_enabled", False))
        enable_action_limit_p1_budget(cache)
        self.assertTrue(cache["action_limit_p1_enabled"])
        consume_action_limit_p1_budget(cache)
        self.assertEqual(action_limit_p1_budget_remaining(cache), 0)
        self.assertEqual(info.calls, 1)
        self.assertEqual(precheck_action_limit(info, "0xabc", cache, "mainnet", 124), error)
        self.assertEqual(info.calls, 1)

    def test_action_limit_p1_budget_for_deficit_edges_and_probability(self) -> None:
        self.assertEqual(action_limit_p1_budget_for_deficit(0), 1)
        self.assertEqual(action_limit_p1_budget_for_deficit(1), 1)
        self.assertEqual(action_limit_p1_budget_for_deficit(2), 1)
        with patch("trail_worker.random.random", return_value=0.99):
            self.assertEqual(action_limit_p1_budget_for_deficit(3), 0)
        with patch("trail_worker.random.random", return_value=0):
            self.assertEqual(action_limit_p1_budget_for_deficit(1779), 1)
        with patch("trail_worker.random.random", return_value=0.99):
            self.assertEqual(action_limit_p1_budget_for_deficit(1779), 0)

    def test_action_limit_p1_budget_for_headroom_leaves_one_request(self) -> None:
        self.assertEqual(action_limit_p1_budget_for_headroom(0), 1)
        self.assertEqual(action_limit_p1_budget_for_headroom(1), 1)
        self.assertEqual(action_limit_p1_budget_for_headroom(2), 1)
        self.assertEqual(action_limit_p1_budget_for_headroom(100), 99)

    @patch("trail_worker.lifecycle_p3_restore_allowed", new=lambda _cache: True)
    def test_run_once_scans_all_grids_by_global_action_phase(self) -> None:
        rows = [
            {
                "type": "grid",
                "status": "active",
                "coin": "BTC",
                "levels": [{"status": GRID_CHAIN_DEBT_STATUS}],
            },
            {
                "type": "grid",
                "status": "active",
                "coin": "ETH",
                "levels": [{"status": GRID_CHAIN_DEBT_STATUS}],
            },
        ]
        calls = []

        def fake_maintain_grid(row: dict, cache: dict) -> tuple[dict, bool]:
            calls.append((row["coin"], cache.get("grid_action_phase")))
            return row, False

        with (
            patch("trail_worker.load_server_batch", return_value=rows),
            patch("trail_worker.maintain_grid", side_effect=fake_maintain_grid),
            patch("trail_worker.random.shuffle", side_effect=lambda indexes: indexes.reverse()),
            patch("trail_worker.prune_done_rows", return_value=(rows, False)),
            patch("trail_worker.prune_grid_level_history", return_value=False),
            patch("trail_worker.save_server_batch") as save_server_batch,
        ):
            run_once()

        self.assertEqual(
            calls,
            [
                ("ETH", "p0"),
                ("BTC", "p0"),
                ("ETH", "p1"),
                ("BTC", "p1"),
                ("ETH", "p2"),
                ("BTC", "p2"),
                ("ETH", "p3"),
                ("BTC", "p3"),
                ("ETH", "p4"),
                ("BTC", "p4"),
                ("ETH", "p5"),
                ("BTC", "p5"),
                ("ETH", "p6"),
                ("BTC", "p6"),
                ("ETH", "p7"),
                ("BTC", "p7"),
                ("ETH", "p8"),
                ("BTC", "p8"),
                ("BTC", "p11"),
                ("ETH", "p11"),
            ],
        )
        save_server_batch.assert_called_once()

    def test_lifecycle_p3_pending_pool_uses_descending_sequence_across_grids(self) -> None:
        eth_first = {"status": GRID_CHAIN_DEBT_STATUS, "id": "eth-first", "p3_queue_seq": 0}
        eth_second = {"status": "margin", "id": "eth-second", "p3_queue_seq": 1}
        btc_first = {"status": GRID_CHAIN_DEBT_STATUS, "id": "btc-first", "p3_queue_seq": 2}
        rows = [
            {"levels": [btc_first, {"status": "active"}]},
            {"levels": [eth_first, {"status": "filled"}, eth_second]},
        ]

        pool = lifecycle_p3_pending_pool(rows, [1, 0])

        self.assertEqual(
            [(index, entry["id"]) for index, entry in pool],
            [(0, "btc-first"), (1, "eth-second"), (1, "eth-first")],
        )
        self.assertEqual([eth_first["p3_queue_seq"], eth_second["p3_queue_seq"], btc_first["p3_queue_seq"]], [0, 1, 2])
        # The snapshot is fixed even if a deferred entry gets a newer sequence.
        eth_first["p3_queue_seq"] = 3
        self.assertEqual([entry["id"] for _, entry in pool], ["btc-first", "eth-second", "eth-first"])
        self.assertEqual(lifecycle_p3_pending_pool(rows, [0, 1])[0][1]["id"], "eth-first")

    def test_lifecycle_p3_restore_budget_uses_strict_withdrawable_ladder(self) -> None:
        cases = [
            (None, 0),
            (Decimal("1"), 0),
            (Decimal("1.0001"), 1),
            (Decimal("2"), 1),
            (Decimal("2.0001"), 2),
            (Decimal("10"), 9),
            (Decimal("10.0001"), 10),
            (Decimal("100"), 10),
        ]

        for withdrawable, expected in cases:
            with self.subTest(withdrawable=withdrawable):
                self.assertEqual(lifecycle_p3_restore_budget(withdrawable), expected)

    def test_p3_snapshots_withdrawable_budget_once_per_worker_phase(self) -> None:
        def make_row(coin: str) -> dict:
            return {
                "type": "grid", "status": "active", "grid_lifecycle_version": 2,
                "network": "mainnet", "account": "0xabc", "coin": coin, "gap_rate": "0.01",
                "levels": [{
                    "side": "buy", "is_buy": True, "status": GRID_CHAIN_DEBT_STATUS,
                    "grid_leg": 1, "oid": None, "price": "60", "size": "1",
                }],
            }

        def make_ctx(coin: str, withdrawable: str) -> dict:
            return {
                "network": "mainnet", "account": "0xabc", "coin": coin,
                "asset": {"szDecimals": 2}, "exchange": object(), "info": object(),
                "now": 123, "now_ms": 123000, "position_size": Decimal("0"),
                "position_value": Decimal("0"), "current_mid": Decimal("100"),
                "best_bid": Decimal("99"), "best_ask": Decimal("101"),
                "withdrawable": Decimal(withdrawable), "liquidation_px": None,
                "open_orders": [], "open_oids": set(), "fills_by_oid": {},
            }

        rows = [make_row("BTC"), make_row("ETH"), make_row("SOL")]
        cache = {
            "grid_action_phase": "p3", "action_limit_raw_deficit": -20000,
            "grid_rows": rows,
        }
        submitted = []

        def fake_submit(_exchange, coin, entry, *_args, **_kwargs):
            submitted.append(coin)
            entry["status"] = "active"
            return "submitted"

        with (
            patch("trail_worker.lifecycle_context", side_effect=[
                make_ctx("BTC", "2.1"), make_ctx("ETH", "10.1"), make_ctx("SOL", "10.1"),
            ]),
            patch("trail_worker.lifecycle_submit_order", side_effect=fake_submit),
        ):
            for row in rows:
                cache["lifecycle_p3_target"] = row["levels"][0]
                maintain_grid(row, cache)

        self.assertEqual(cache["lifecycle_p3_restore_budget"], 2)
        self.assertEqual(cache["lifecycle_p3_restore_attempts"], 2)
        self.assertEqual(submitted, ["BTC", "ETH"])

    def test_p3_p9_projection_defers_when_new_order_would_be_cancelled(self) -> None:
        existing = {
            "side": "buy", "status": "active", "oid": 10,
            "price": "80", "size": "1", "reduce_only": False,
        }
        candidate = {
            "side": "buy", "status": GRID_CHAIN_DEBT_STATUS,
            "price": "60", "size": "1", "reduce_only": False,
        }
        row = {
            "type": "grid", "status": "active", "network": "mainnet",
            "account": "0xabc", "coin": "BTC", "lifecycle_mid": "100",
            "lifecycle_leverage": "10", "levels": [existing, candidate],
        }

        projection = lifecycle_p3_p7_projection(
            [row], "mainnet", "0xabc", row, candidate,
            Decimal("100"), Decimal("1.1"),
        )

        self.assertTrue(projection["self_cancel"])
        self.assertEqual(projection["candidate_score"], Decimal("2.4"))
        self.assertEqual(projection["competing_score"], Decimal("1.6"))
        self.assertEqual(projection["projected_withdrawable"], Decimal("-4.9"))

    def test_p3_p9_projection_allows_replacing_a_worse_existing_order(self) -> None:
        existing = {
            "side": "buy", "status": "active", "oid": 10,
            "price": "60", "size": "1", "reduce_only": False,
        }
        candidate = {
            "side": "buy", "status": GRID_CHAIN_DEBT_STATUS,
            "price": "80", "size": "1", "reduce_only": False,
        }
        row = {
            "type": "grid", "status": "active", "network": "mainnet",
            "account": "0xabc", "coin": "BTC", "lifecycle_mid": "100",
            "lifecycle_leverage": "10", "levels": [existing, candidate],
        }

        projection = lifecycle_p3_p7_projection(
            [row], "mainnet", "0xabc", row, candidate,
            Decimal("100"), Decimal("1.1"),
        )

        self.assertFalse(projection["self_cancel"])
        self.assertEqual(projection["candidate_score"], Decimal("1.6"))
        self.assertEqual(projection["competing_score"], Decimal("2.4"))

    def test_p3_p9_projection_allows_exact_tie_to_replace_older_order(self) -> None:
        existing = {
            "side": "buy", "status": "active", "oid": 10,
            "price": "80", "size": "1", "reduce_only": False,
        }
        candidate = {
            "side": "buy", "status": GRID_CHAIN_DEBT_STATUS,
            "price": "80", "size": "1", "reduce_only": False,
        }
        row = {
            "type": "grid", "status": "active", "network": "mainnet",
            "account": "0xabc", "coin": "BTC", "lifecycle_mid": "100",
            "lifecycle_leverage": "10", "levels": [existing, candidate],
        }

        projection = lifecycle_p3_p7_projection(
            [row], "mainnet", "0xabc", row, candidate,
            Decimal("100"), Decimal("1.1"),
        )

        self.assertFalse(projection["self_cancel"])
        self.assertEqual(projection["candidate_score"], projection["competing_score"])

    def test_p3_p9_projection_never_defers_protected_p10_reverse(self) -> None:
        candidate = {
            "side": "buy", "status": GRID_CHAIN_DEBT_STATUS,
            "price": "60", "size": "1", "reduce_only": False,
            "p10_never_cancel": True,
        }
        row = {
            "type": "grid", "status": "active", "network": "mainnet",
            "account": "0xabc", "coin": "BTC", "lifecycle_mid": "100",
            "lifecycle_leverage": "10", "levels": [candidate],
        }

        projection = lifecycle_p3_p7_projection(
            [row], "mainnet", "0xabc", row, candidate,
            Decimal("100"), Decimal("1.1"),
        )

        self.assertFalse(projection["self_cancel"])
        self.assertEqual(projection["projected_withdrawable"], Decimal("-4.9"))

    def test_p3_p9_prediction_preserves_queue_sequence_without_attempt(self) -> None:
        first = {
            "side": "buy", "is_buy": True, "status": GRID_CHAIN_DEBT_STATUS,
            "grid_leg": 1, "price": "60", "size": "1", "p3_queue_seq": 3,
        }
        second = {
            "side": "sell", "is_buy": False, "status": GRID_CHAIN_DEBT_STATUS,
            "grid_leg": 1, "price": "110", "size": "1", "p3_queue_seq": 4,
        }
        row = {
            "type": "grid", "status": "active", "grid_lifecycle_version": 2,
            "network": "mainnet", "account": "0xabc", "coin": "BTC",
            "gap_rate": "0.01", "levels": [first, second],
        }
        ctx = {
            "network": "mainnet", "account": "0xabc", "coin": "BTC",
            "asset": {"szDecimals": 2}, "exchange": object(), "info": object(),
            "now": 123, "now_ms": 123000, "position_size": Decimal("0"),
            "position_value": Decimal("0"), "current_mid": Decimal("100"),
            "best_bid": Decimal("99"), "best_ask": Decimal("101"),
            "withdrawable": Decimal("2.1"), "liquidation_px": None,
            "open_orders": [], "open_oids": set(), "fills_by_oid": {},
        }

        cache = {
            "grid_rows": [row], "grid_action_phase": "p3",
            "action_limit_raw_deficit": -20000, "lifecycle_p3_target": first,
        }
        with (
            patch("trail_worker.lifecycle_context", return_value=ctx),
            patch(
                "trail_worker.lifecycle_submit_order",
                return_value=GRID_P3_P7_DEFERRED_STATUS,
            ),
        ):
            maintain_grid(row, cache)

        self.assertEqual(first["p3_queue_seq"], 3)
        self.assertEqual([entry["side"] for entry in row["levels"]], ["buy", "sell"])
        self.assertNotIn("p9_restore_not_before", first)
        self.assertEqual(cache["lifecycle_p3_restore_attempts"], 0)

    def test_p3_forces_protected_p10_debt_to_non_reduce_only(self) -> None:
        debt = {
            "side": "sell", "is_buy": False, "status": GRID_CHAIN_DEBT_STATUS,
            "grid_leg": 0, "oid": None, "price": "110", "size": "1",
            "p10_replacement": True, "p10_restore": True,
            "p10_never_cancel": True,
        }
        row = {
            "type": "grid", "status": "active", "grid_lifecycle_version": 2,
            "network": "mainnet", "account": "0xabc", "coin": "BTC",
            "gap_rate": "0.01", "levels": [debt],
        }
        ctx = {
            "network": "mainnet", "account": "0xabc", "coin": "BTC",
            "asset": {"szDecimals": 2}, "exchange": object(), "info": object(),
            "now": 123, "now_ms": 123000, "position_size": Decimal("1"),
            "position_value": Decimal("100"), "current_mid": Decimal("100"),
            "best_bid": Decimal("99"), "best_ask": Decimal("101"),
            "withdrawable": Decimal("2"), "liquidation_px": None,
            "open_orders": [], "open_oids": set(), "fills_by_oid": {},
        }

        with (
            patch("trail_worker.lifecycle_context", return_value=ctx),
            patch("trail_worker.lifecycle_submit_order", return_value="submitted") as submit_mock,
        ):
            maintain_grid(row, {
                "grid_rows": [row], "grid_action_phase": "p3",
                "action_limit_raw_deficit": -20000, "lifecycle_p3_target": debt,
            })

        self.assertTrue(submit_mock.call_args.kwargs["force_non_reduce_only"])

    def test_p3_clears_zero_target_direction_guard_for_nonreducing_position(self) -> None:
        debt = {
            "side": "buy", "is_buy": True, "status": GRID_CHAIN_DEBT_STATUS,
            "grid_leg": 1, "oid": None, "price": "90", "size": "1",
            "reduce_only": True, "zero_target_reduce_only": True,
            "plan": {"reduce_only": True},
        }
        row = {
            "type": "grid", "status": "active", "grid_lifecycle_version": 2,
            "network": "mainnet", "account": "0xabc", "coin": "BTC",
            "gap_rate": "0.01", "levels": [debt],
        }
        ctx = {
            "network": "mainnet", "account": "0xabc", "coin": "BTC",
            "asset": {"szDecimals": 2}, "exchange": object(), "info": object(),
            "now": 123, "now_ms": 123000, "position_size": Decimal("1"),
            "position_value": Decimal("100"), "current_mid": Decimal("100"),
            "best_bid": Decimal("99"), "best_ask": Decimal("101"),
            "withdrawable": Decimal("2"), "liquidation_px": None,
            "open_orders": [], "open_oids": set(), "fills_by_oid": {},
        }

        with (
            patch("trail_worker.lifecycle_context", return_value=ctx),
            patch("trail_worker.lifecycle_submit_order", return_value="submitted") as submit_mock,
        ):
            maintain_grid(row, {
                "grid_rows": [row], "grid_action_phase": "p3",
                "action_limit_raw_deficit": -20000, "lifecycle_p3_target": debt,
            })

        self.assertEqual(submit_mock.call_count, 1)
        self.assertNotIn("zero_target_reduce_only", debt)
        self.assertFalse(debt["reduce_only"])
        self.assertFalse(debt["plan"]["reduce_only"])
        self.assertEqual(debt["p3_zero_target_direction_override_at"], 123)

    def test_p3_failed_entry_moves_to_the_tail_of_its_grid_queue(self) -> None:
        row = {
            "type": "grid", "status": "active", "grid_lifecycle_version": 2,
            "network": "mainnet", "account": "0xabc", "coin": "BTC", "gap_rate": "0.01",
            "levels": [
                {"side": "buy", "is_buy": True, "status": GRID_CHAIN_DEBT_STATUS, "grid_leg": 1, "oid": None, "price": "60", "size": "1"},
                {"side": "sell", "is_buy": False, "status": GRID_CHAIN_DEBT_STATUS, "grid_leg": 1, "oid": None, "price": "110", "size": "1"},
            ],
        }
        ctx = {
            "network": "mainnet", "account": "0xabc", "coin": "BTC", "asset": {"szDecimals": 2},
            "exchange": object(), "info": object(), "now": 123, "now_ms": 123000,
            "position_size": Decimal("0"), "position_value": Decimal("0"), "current_mid": Decimal("100"),
            "best_bid": Decimal("99"), "best_ask": Decimal("101"), "withdrawable": Decimal("6"),
            "liquidation_px": None, "open_orders": [], "open_oids": set(), "fills_by_oid": {},
        }

        def fake_submit(_exchange, _coin, entry, *_args, **_kwargs):
            entry["status"] = GRID_CHAIN_DEBT_STATUS
            entry["last_error"] = "unexpected parser failure"
            return GRID_CHAIN_DEBT_STATUS

        with (
            patch("trail_worker.lifecycle_context", return_value=ctx),
            patch("trail_worker.lifecycle_submit_order", side_effect=fake_submit),
        ):
            maintain_grid(row, {
                "grid_action_phase": "p3",
                "action_limit_raw_deficit": -20000,
                "lifecycle_p3_target": row["levels"][0],
            })

        self.assertEqual([entry["side"] for entry in row["levels"]], ["sell", "buy"])

    def test_p3_known_retryable_failure_keeps_queue_position(self) -> None:
        self.assertFalse(lifecycle_p3_failure_is_unknown({"last_error": "Insufficient margin"}))
        self.assertFalse(lifecycle_p3_failure_is_unknown({"last_error": "temporary network timeout"}))
        self.assertFalse(lifecycle_p3_failure_is_unknown({"last_error": "Post only order would immediately match"}))
        self.assertTrue(lifecycle_p3_failure_is_unknown({"last_error": "unexpected parser failure"}))

    def test_p3_reduce_only_failure_retries_without_reduce_only(self) -> None:
        row = {
            "gap_rate": "0.01", "base_buy_size": "1", "base_sell_size": "1",
            "min_order_value": "10", "levels": [],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        order = grid_order_entry(
            row, "BTC", asset, False, Decimal("110"), True,
            size=Decimal("1"), preserve_size=True,
        )

        class FakeExchange:
            def __init__(self) -> None:
                self.reduce_only_calls = []

            def order(self, coin, is_buy, size, price, order_type, *, reduce_only=False):
                self.reduce_only_calls.append(reduce_only)
                if reduce_only:
                    raise RuntimeError("Reduce only order would increase position")
                return {"status": "ok", "response": {"data": {"statuses": [
                    {"resting": {"oid": 99}},
                ]}}}

        exchange = FakeExchange()
        result = lifecycle_submit_order(
            exchange, "BTC", order, 100, row, asset,
            Decimal("1"), Decimal("100"), None, None, set(), [],
            {"action_limit_headroom": 20}, search_outward=False,
            allow_non_reduce_only_fallback=True,
        )

        self.assertEqual(result, "submitted")
        self.assertEqual(exchange.reduce_only_calls, [True, False])
        self.assertFalse(order["reduce_only"])
        self.assertEqual(order["oid"], 99)

    def test_p3_reduce_only_capacity_fallback_happens_before_submit(self) -> None:
        row = {
            "gap_rate": "0.01",
            "base_buy_size": "1",
            "base_sell_size": "1",
            "min_order_value": "10",
            "levels": [
                {
                    "side": "sell",
                    "is_buy": False,
                    "status": "active",
                    "oid": 10,
                    "price": "110",
                    "size": "0.25",
                    "reduce_only": True,
                }
            ],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        order = grid_order_entry(
            row, "BTC", asset, False, Decimal("120"), True,
            size=Decimal("1"), preserve_size=True,
        )

        class FakeExchange:
            def __init__(self) -> None:
                self.reduce_only_calls = []

            def order(self, coin, is_buy, size, price, order_type, *, reduce_only=False):
                self.reduce_only_calls.append(reduce_only)
                return {"status": "ok", "response": {"data": {"statuses": [
                    {"resting": {"oid": 99}},
                ]}}}

        exchange = FakeExchange()
        result = lifecycle_submit_order(
            exchange, "BTC", order, 100, row, asset,
            Decimal("0.5"), Decimal("55"), None, None, set(), [],
            {"action_limit_headroom": 20, "grid_action_phase": "p3"},
            search_outward=False,
        )

        self.assertEqual(result, "submitted")
        self.assertEqual(exchange.reduce_only_calls, [False])
        self.assertFalse(order["reduce_only"])
        self.assertEqual(order["p3_reduce_only_capacity_requested_size"], "1")
        self.assertEqual(order["p3_reduce_only_capacity_reserved_size"], "0.25")
        self.assertEqual(order["p3_reduce_only_capacity_available_size"], "0.25")

    def test_p5_queue_only_leaves_active_farthest_pair_untouched(self) -> None:
        row = {
            "gap_rate": "0.01",
            "sz_decimals": 2,
            "levels": [
                {"side": "buy", "is_buy": True, "status": "active", "grid_leg": 1, "oid": 1, "price": "60", "size": "0.20", "reduce_only": True, "economic_chain_id": "BUYCHAIN01"},
                {"side": "buy", "is_buy": True, "status": "active", "grid_leg": 1, "oid": 2, "price": "90", "size": "3", "reduce_only": False},
                {"side": "sell", "is_buy": False, "status": "active", "grid_leg": 1, "oid": 3, "price": "110", "size": "0.25", "reduce_only": False, "economic_chain_id": "SELLCHAIN1"},
                {"side": "sell", "is_buy": False, "status": "active", "grid_leg": 1, "oid": 4, "price": "105", "size": "5", "reduce_only": True},
            ],
        }
        row["levels"].extend(
            [
                {"side": "buy", "status": "active", "grid_leg": 0, "oid": 100 + index, "price": str(70 + index), "size": "1"}
                for index in range(9)
            ]
            + [
                {"side": "sell", "status": "active", "grid_leg": 0, "oid": 200 + index, "price": str(101 + index), "size": "1"}
                for index in range(9)
            ]
        )

        class FakeExchange:
            def __init__(self) -> None:
                self.calls = 0

            def bulk_cancel(self, requests):
                self.calls += 1
                return {"status": "ok", "response": {"data": {"statuses": [
                    "success",
                    "success",
                ]}}}

        exchange = FakeExchange()
        pair = lifecycle_p7_farthest_pair(row)
        self.assertEqual((pair[0]["oid"], pair[1]["oid"]), (1, 3))
        ctx = {
            "network": "mainnet", "account": "0xabc", "coin": "BTC", "dex": "",
            "now": 100, "withdrawable": Decimal("4"), "current_mid": Decimal("100"),
            "open_oids": {1, 3}, "exchange": exchange,
            "asset": {"szDecimals": 2},
        }
        cache = {"action_limit_raw_deficit": -101, "grid_action_phase": "p5"}
        changed, created = lifecycle_process_p5_restructure(row, ctx, cache)

        self.assertFalse(changed)
        self.assertEqual(created, 0)
        self.assertEqual(exchange.calls, 0)
        self.assertNotIn("p7_restructure_intent", row)
        self.assertEqual([(entry["oid"], entry["status"]) for entry in row["levels"] if entry.get("oid") in {1, 3}], [(1, "active"), (3, "active")])

    def test_p5_queue_only_does_not_attempt_partial_cancel_of_active_pair(self) -> None:
        row = {
            "gap_rate": "0.01", "levels": [
                {"side": "buy", "is_buy": True, "status": "active", "grid_leg": 1, "oid": 1, "price": "60", "size": "2", "reduce_only": False},
                {"side": "sell", "is_buy": False, "status": "active", "grid_leg": 1, "oid": 2, "price": "110", "size": "2", "reduce_only": True},
            ],
        }
        row["levels"].extend(
            [
                {"side": "buy", "status": "active", "grid_leg": 0, "oid": 300 + index, "price": str(70 + index), "size": "1"}
                for index in range(10)
            ]
            + [
                {"side": "sell", "status": "active", "grid_leg": 0, "oid": 400 + index, "price": str(100 + index), "size": "1"}
                for index in range(10)
            ]
        )

        class FakeExchange:
            def __init__(self) -> None:
                self.calls = 0

            def bulk_cancel(self, requests):
                self.calls += 1
                return {"status": "ok", "response": {"data": {"statuses": [
                    "success",
                    {"error": "temporary network failure"},
                ]}}}

        exchange = FakeExchange()
        ctx = {
            "network": "mainnet", "account": "0xabc", "coin": "BTC",
            "now": 100, "withdrawable": Decimal("4"), "current_mid": Decimal("100"),
            "open_oids": {1, 2}, "exchange": exchange,
            "asset": {"szDecimals": 2},
        }
        changed, created = lifecycle_process_p5_restructure(row, ctx, {"action_limit_raw_deficit": -101})

        self.assertFalse(changed)
        self.assertEqual(created, 0)
        self.assertEqual(exchange.calls, 0)
        self.assertEqual([entry["status"] for entry in row["levels"]], ["active"] * len(row["levels"]))

    def test_p7_requires_more_than_five_active_orders_per_side(self) -> None:
        row = {
            "levels": [
                *[
                    {"side": "buy", "status": "active", "grid_leg": 1, "oid": index, "price": str(60 + index), "size": "1"}
                    for index in range(5)
                ],
                *[
                    {"side": "sell", "status": "active", "grid_leg": 1, "oid": 100 + index, "price": str(110 + index), "size": "1"}
                    for index in range(6)
                ],
            ],
        }
        self.assertIsNone(lifecycle_p7_farthest_pair(row))

        row["levels"].append({"side": "buy", "status": "active", "grid_leg": 1, "oid": 99, "price": "70", "size": "1"})
        pair = lifecycle_p7_farthest_pair(row)
        self.assertIsNotNone(pair)
        self.assertEqual((pair[0]["oid"], pair[1]["oid"]), (0, 105))

    def test_p10_never_cancel_order_is_excluded_from_p7_counts_and_pair(self) -> None:
        row = {
            "levels": [
                *[
                    {"side": "buy", "status": "active", "grid_leg": 1, "oid": index,
                     "price": str(60 + index), "size": "1"}
                    for index in range(5)
                ],
                {"side": "buy", "status": "active", "grid_leg": 1, "oid": 99,
                 "price": "50", "size": "1", "p10_never_cancel": True},
                *[
                    {"side": "sell", "status": "active", "grid_leg": 1, "oid": 100 + index,
                     "price": str(110 + index), "size": "1"}
                    for index in range(6)
                ],
            ],
        }

        self.assertIsNone(lifecycle_p7_farthest_pair(row))

    def test_p7_skips_a_pair_until_both_orders_are_ten_minutes_old(self) -> None:
        row = {
            "levels": [
                *[
                    {
                        "side": "buy", "status": "active", "grid_leg": 1,
                        "oid": index, "price": str(60 + index), "size": "1",
                        "submitted_at": 500,
                    }
                    for index in range(6)
                ],
                *[
                    {
                        "side": "sell", "status": "active", "grid_leg": 1,
                        "oid": 100 + index, "price": str(110 + index), "size": "1",
                        "submitted_at": 500,
                    }
                    for index in range(6)
                ],
            ],
        }

        self.assertIsNone(lifecycle_p7_farthest_pair(row, now=1099))
        pair = lifecycle_p7_farthest_pair(row, now=1100)
        self.assertEqual((pair[0]["oid"], pair[1]["oid"]), (0, 105))

        for entry in row["levels"]:
            entry.pop("submitted_at")
        self.assertEqual(
            (lifecycle_p7_farthest_pair(row, now=501)[0]["oid"],
             lifecycle_p7_farthest_pair(row, now=501)[1]["oid"]),
            (0, 105),
        )

    def test_p7_prioritizes_coin_by_balanced_leg1_debt_value(self) -> None:
        def make_row(coin: str, leverage: str, size: str, min_order_value: str) -> dict:
            return {
                "coin": coin,
                "lifecycle_max_leverage": leverage,
                "min_order_value": min_order_value,
                "levels": [
                    *[
                        {"side": "buy", "status": "active", "grid_leg": 1, "oid": index, "price": str(60 + index), "size": size}
                        for index in range(6)
                    ],
                    *[
                        {"side": "sell", "status": "active", "grid_leg": 1, "oid": 100 + index, "price": str(110 + index), "size": size}
                        for index in range(6)
                    ],
                ],
            }

        btc = make_row("BTC", "20", "1", "10")
        eth = make_row("ETH", "10", "2", "10")

        self.assertEqual(lifecycle_p7_debt_value(btc), Decimal("3"))
        self.assertEqual(lifecycle_p7_debt_value(eth), Decimal("12"))
        self.assertEqual(lifecycle_p5_restructure_priority_indexes([btc, eth], [0, 1]), [1, 0])

    def test_p5_queue_claim_is_per_coin_not_account_wide(self) -> None:
        def make_row(coin: str) -> dict:
            return {
                "coin": coin,
                "levels": [
                    {
                        "side": "buy", "status": GRID_CHAIN_DEBT_STATUS,
                        "grid_leg": 1, "p3_queue_seq": 8, "price": "90", "size": "0.2",
                        "economic_chain_id": f"{coin}-buy-chain",
                    },
                    {
                        "side": "sell", "status": GRID_CHAIN_DEBT_STATUS,
                        "grid_leg": 1, "p3_queue_seq": 7, "price": "110", "size": "0.2",
                        "economic_chain_id": f"{coin}-sell-chain",
                    },
                ],
            }

        accounting = {}
        for coin in ("BTC", "ETH"):
            for side in ("buy", "sell"):
                accounting[f"{coin}-{side}-chain"] = {
                    "net_size": Decimal("0"), "cash_flow": Decimal("0"),
                    "fees": Decimal("0"), "debt_transfer_net": Decimal("0"),
                    "last_fill_ms": 0,
                }
        cache = {
            "action_limit_raw_deficit": -101,
            "lifecycle_economic_chain_accounting": accounting,
        }

        def run(coin: str) -> tuple[bool, int, dict]:
            row = make_row(coin)
            ctx = {
                "network": "mainnet", "account": "0xabc", "coin": coin,
                "withdrawable": Decimal("4"), "current_mid": Decimal("105"),
                "asset": {"szDecimals": 2}, "now": 100,
            }
            changed, count = lifecycle_process_p5_restructure(row, ctx, cache)
            return changed, count, row

        first_changed, first_count, first_row = run("BTC")
        second_changed, second_count, second_row = run("ETH")

        self.assertTrue(first_changed)
        self.assertTrue(second_changed)
        self.assertEqual((first_count, second_count), (2, 2))
        self.assertEqual([entry["price"] for entry in first_row["levels"]], ["95", "115"])
        self.assertEqual([entry["price"] for entry in second_row["levels"]], ["95", "115"])

    def test_p5_reprices_one_queued_pair_per_coin_and_preserves_metadata(self) -> None:
        def make_row(coin: str) -> dict:
            return {
                "coin": coin,
                "levels": [
                    {
                        "side": "buy", "status": GRID_CHAIN_DEBT_STATUS,
                        "grid_leg": 1, "p3_queue_seq": 8, "price": "90", "size": "0.2",
                        "economic_chain_id": f"{coin}-buy-chain",
                    },
                    {
                        "side": "sell", "status": GRID_CHAIN_DEBT_STATUS,
                        "grid_leg": 1, "p3_queue_seq": 7, "price": "110", "size": "0.2",
                        "economic_chain_id": f"{coin}-sell-chain",
                    },
                ],
            }

        accounting = {}
        for coin in ("BTC", "ETH"):
            for side in ("buy", "sell"):
                accounting[f"{coin}-{side}-chain"] = {
                    "net_size": Decimal("0"), "cash_flow": Decimal("0"),
                    "fees": Decimal("0"), "debt_transfer_net": Decimal("0"),
                    "last_fill_ms": 0,
                }
        cache = {
            "action_limit_raw_deficit": -101,
            "lifecycle_economic_chain_accounting": accounting,
        }
        snapshots = []
        for coin in ("BTC", "ETH"):
            row = make_row(coin)
            before = [
                (entry["p3_queue_seq"], entry["size"], entry["economic_chain_id"])
                for entry in row["levels"]
            ]
            ctx = {
                "network": "mainnet", "account": "0xabc", "coin": coin,
                "withdrawable": Decimal("4"), "current_mid": Decimal("105"),
                "asset": {"szDecimals": 2}, "now": 100,
            }
            changed, count = lifecycle_process_p5_restructure(row, ctx, cache)
            self.assertTrue(changed)
            self.assertEqual(count, 2)
            self.assertEqual([entry["price"] for entry in row["levels"]], ["95", "115"])
            self.assertEqual(
                [
                    (entry["p3_queue_seq"], entry["size"], entry["economic_chain_id"])
                    for entry in row["levels"]
                ],
                before,
            )
            self.assertEqual(
                [entry["p5_last_restructured_at"] for entry in row["levels"]],
                [100, 100],
            )
            snapshots.append(row)

        repeated, count = lifecycle_process_p5_restructure(
            snapshots[0],
            {
                "network": "mainnet", "account": "0xabc", "coin": "BTC",
                "withdrawable": Decimal("4"), "current_mid": Decimal("106"),
                "asset": {"szDecimals": 2}, "now": 100,
            },
            cache,
        )
        self.assertFalse(repeated)
        self.assertEqual(count, 0)

        cache["lifecycle_p5_queued_claims"].discard(("mainnet", "0xabc", "BTC"))
        within_cooldown, count = lifecycle_process_p5_restructure(
            snapshots[0],
            {
                "network": "mainnet", "account": "0xabc", "coin": "BTC",
                "withdrawable": Decimal("4"), "current_mid": Decimal("106"),
                "asset": {"szDecimals": 2}, "now": 100 + 24 * 60 * 60 - 1,
            },
            cache,
        )
        self.assertFalse(within_cooldown)
        self.assertEqual(count, 0)
        self.assertEqual([entry["price"] for entry in snapshots[0]["levels"]], ["95", "115"])

        at_cooldown_boundary, count = lifecycle_process_p5_restructure(
            snapshots[0],
            {
                "network": "mainnet", "account": "0xabc", "coin": "BTC",
                "withdrawable": Decimal("4"), "current_mid": Decimal("106"),
                "asset": {"szDecimals": 2}, "now": 100 + 24 * 60 * 60,
            },
            cache,
        )
        self.assertTrue(at_cooldown_boundary)
        self.assertEqual(count, 2)
        self.assertEqual([entry["price"] for entry in snapshots[0]["levels"]], ["96", "116"])

    def test_p9_scores_margin_times_relative_mid_deviation_across_account(self) -> None:
        btc_order = {
            "side": "buy", "status": "active", "grid_leg": 0,
            "oid": 1, "price": "60", "size": "1", "reduce_only": False,
        }
        eth_order = {
            "side": "sell", "status": "active", "grid_leg": 1,
            "oid": 2, "price": "120", "size": "1", "reduce_only": False,
        }
        ignored_reduce_only = {
            "side": "sell", "status": "active", "grid_leg": 1,
            "oid": 3, "price": "200", "size": "10", "reduce_only": True,
        }
        btc = {
            "type": "grid", "status": "active", "network": "mainnet",
            "account": "0xabc", "coin": "BTC", "lifecycle_mid": "100",
            "lifecycle_leverage": "10", "levels": [btc_order],
        }
        eth = {
            "type": "grid", "status": "active", "network": "mainnet",
            "account": "0xabc", "coin": "ETH", "lifecycle_mid": "100",
            "lifecycle_leverage": "20", "levels": [eth_order, ignored_reduce_only],
        }

        self.assertEqual(
            lifecycle_p9_order_score(btc, btc_order),
            (Decimal("2.4"), Decimal("6"), Decimal("0.4")),
        )
        candidate = lifecycle_p7_candidate([eth, btc], "mainnet", "0xabc")

        self.assertIs(candidate[0], btc)
        self.assertIs(candidate[1], btc_order)
        self.assertEqual(candidate[2:], (Decimal("2.4"), Decimal("6"), Decimal("0.4")))

    def test_p10_never_cancel_order_is_excluded_from_p9(self) -> None:
        protected = {
            "side": "buy", "status": "active", "grid_leg": 0,
            "oid": 1, "price": "60", "size": "1", "reduce_only": False,
            "p10_never_cancel": True,
        }
        row = {
            "type": "grid", "status": "active", "network": "mainnet",
            "account": "0xabc", "coin": "BTC", "lifecycle_mid": "100",
            "lifecycle_leverage": "10", "levels": [protected],
        }

        self.assertIsNone(lifecycle_p7_candidate([row], "mainnet", "0xabc"))

    def test_p7_below_one_cancels_highest_score_and_appends_original_leg_to_p3_tail(self) -> None:
        prior_debt = {
            "side": "sell", "status": GRID_CHAIN_DEBT_STATUS,
            "grid_leg": 1, "p3_queue_seq": 4,
        }
        candidate = {
            "side": "buy", "is_buy": True, "status": "active", "grid_leg": 0,
            "oid": 9, "price": "60", "size": "1", "reduce_only": False,
            "submitted_at": 50,
        }
        row = {
            "type": "grid", "status": "active", "grid_lifecycle_version": 2,
            "network": "mainnet", "account": "0xabc", "coin": "BTC",
            "gap_rate": "0.01", "lifecycle_mid": "100", "lifecycle_leverage": "10",
            "levels": [candidate, prior_debt],
        }

        class FakeExchange:
            def __init__(self) -> None:
                self.calls = 0

            def bulk_cancel(self, requests):
                self.calls += 1
                self.requests = requests
                return {"status": "ok", "response": {"data": {"statuses": ["success"]}}}

        exchange = FakeExchange()
        ctx = {
            "network": "mainnet", "account": "0xabc", "coin": "BTC",
            "now": 100, "now_ms": 100000, "withdrawable": Decimal("0.99"),
            "current_mid": Decimal("100"), "open_oids": {9}, "exchange": exchange,
        }
        cache = {
            "grid_action_phase": GRID_LIFECYCLE_PHASE_P7,
            "grid_rows": [row], "action_limit_headroom": 10,
        }

        with patch("trail_worker.lifecycle_context", return_value=ctx):
            maintained, changed = maintain_grid(row, cache)

        self.assertTrue(changed)
        self.assertEqual(exchange.calls, 1)
        self.assertEqual(exchange.requests, [{"coin": "BTC", "oid": 9}])
        self.assertEqual(candidate["status"], GRID_CHAIN_DEBT_STATUS)
        self.assertIsNone(candidate["oid"])
        self.assertEqual(candidate["grid_leg"], 0)
        self.assertEqual(candidate["p3_queue_seq"], 3)
        self.assertTrue(candidate["p9_restore"])
        self.assertNotIn("p9_restore_not_before", candidate)
        self.assertGreaterEqual(candidate["p9_cancel_confirmed_at"], 100)
        self.assertEqual(candidate["p9_score"], "2.4")
        self.assertEqual(maintained["levels"], [prior_debt, candidate])

        retry_result = lifecycle_mark_deferred_or_discarded(
            candidate, 101, "temporary network failure"
        )
        self.assertEqual(retry_result, GRID_CHAIN_DEBT_STATUS)
        self.assertEqual(candidate["grid_leg"], 0)

    def test_p9_does_not_trigger_at_exactly_one(self) -> None:
        entry = {
            "side": "buy", "status": "active", "grid_leg": 1,
            "oid": 9, "price": "60", "size": "1", "reduce_only": False,
        }
        row = {
            "type": "grid", "status": "active", "grid_lifecycle_version": 2,
            "network": "mainnet", "account": "0xabc", "coin": "BTC",
            "gap_rate": "0.01", "lifecycle_mid": "100", "lifecycle_leverage": "10",
            "levels": [entry],
        }

        class NoCancelExchange:
            def bulk_cancel(self, requests):
                raise AssertionError("withdrawable=1 must not trigger P9")

        ctx = {
            "network": "mainnet", "account": "0xabc", "coin": "BTC",
            "now": 100, "now_ms": 100000, "withdrawable": Decimal("1"),
            "current_mid": Decimal("100"), "open_oids": {9},
            "exchange": NoCancelExchange(),
        }
        with patch("trail_worker.lifecycle_context", return_value=ctx):
            _maintained, _changed = maintain_grid(
                row,
                {"grid_action_phase": GRID_LIFECYCLE_PHASE_P7, "grid_rows": [row]},
            )

        self.assertEqual(entry["status"], "active")
        self.assertEqual(entry["oid"], 9)

    def test_p9_claim_uses_persisted_account_when_cross_dex_row_runs_first(self) -> None:
        stored_account = "0xstored"
        xyz = {
            "type": "grid", "status": "active", "grid_lifecycle_version": 2,
            "network": "mainnet", "account": stored_account, "coin": "xyz:SKHY",
            "gap_rate": "0.01", "lifecycle_mid": "130", "lifecycle_leverage": "10",
            "levels": [],
        }
        hype_entry = {
            "side": "buy", "status": "active", "grid_leg": 1,
            "oid": 9, "price": "53", "size": "1", "reduce_only": False,
        }
        hype = {
            "type": "grid", "status": "active", "grid_lifecycle_version": 2,
            "network": "mainnet", "account": stored_account, "coin": "HYPE",
            "gap_rate": "0.01", "lifecycle_mid": "55", "lifecycle_leverage": "10",
            "levels": [hype_entry],
        }

        class FakeExchange:
            def __init__(self) -> None:
                self.calls = 0

            def bulk_cancel(self, requests):
                self.calls += 1
                return {"status": "ok", "response": {"data": {"statuses": ["success"]}}}

        exchange = FakeExchange()
        cache = {
            "grid_action_phase": GRID_LIFECYCLE_PHASE_P7,
            "grid_rows": [xyz, hype], "action_limit_headroom": 10,
        }
        xyz_ctx = {
            "network": "mainnet", "account": "0xdex-context", "coin": "xyz:SKHY",
            "now": 100, "now_ms": 100000, "withdrawable": Decimal("2"),
            "current_mid": Decimal("130"), "open_oids": set(), "exchange": exchange,
        }
        hype_ctx = {
            "network": "mainnet", "account": stored_account, "coin": "HYPE",
            "now": 100, "now_ms": 100000, "withdrawable": Decimal("0"),
            "current_mid": Decimal("55"), "open_oids": {9}, "exchange": exchange,
        }

        with patch("trail_worker.lifecycle_context", return_value=xyz_ctx):
            maintain_grid(xyz, cache)
        with patch("trail_worker.lifecycle_context", return_value=hype_ctx):
            maintain_grid(hype, cache)

        self.assertEqual(exchange.calls, 1)
        self.assertEqual(hype_entry["status"], GRID_CHAIN_DEBT_STATUS)
        self.assertTrue(hype_entry["p9_restore"])

    @patch("trail_worker.lifecycle_p3_restore_allowed", new=lambda _cache: True)
    def test_run_once_processes_p3_pending_pool_one_entry_at_a_time(self) -> None:
        rows = [
            {
                "type": "grid",
                "status": "active",
                "coin": "BTC",
                "levels": [{"status": GRID_CHAIN_DEBT_STATUS, "id": "btc"}],
            },
            {
                "type": "grid",
                "status": "active",
                "coin": "ETH",
                "levels": [
                    {"status": GRID_CHAIN_DEBT_STATUS, "id": "eth-first"},
                    {"status": "margin", "id": "eth-second"},
                ],
            },
        ]
        p3_targets = []

        def fake_maintain_grid(row: dict, cache: dict) -> tuple[dict, bool]:
            if cache.get("grid_action_phase") == "p3":
                p3_targets.append((row["coin"], cache["lifecycle_p3_target"]["id"]))
            return row, False

        with (
            patch("trail_worker.load_server_batch", return_value=rows),
            patch("trail_worker.maintain_grid", side_effect=fake_maintain_grid),
            patch("trail_worker.random.shuffle", side_effect=lambda indexes: indexes.reverse()),
            patch("trail_worker.prune_done_rows", return_value=(rows, False)),
            patch("trail_worker.prune_grid_level_history", return_value=False),
            patch("trail_worker.save_server_batch"),
        ):
            run_once()

        self.assertEqual(
            p3_targets,
            [("ETH", "eth-second"), ("ETH", "eth-first"), ("BTC", "btc")],
        )

    @patch("trail_worker.lifecycle_p3_restore_allowed", new=lambda _cache: True)
    def test_run_once_limits_p3_pending_pool_to_ten_entries_per_round(self) -> None:
        levels = [
            {"status": GRID_CHAIN_DEBT_STATUS, "id": f"debt-{index}"}
            for index in range(12)
        ]
        rows = [{"type": "grid", "status": "active", "coin": "BTC", "levels": levels}]
        p3_targets = []

        def fake_maintain_grid(row: dict, cache: dict) -> tuple[dict, bool]:
            if cache.get("grid_action_phase") == "p3":
                p3_targets.append(cache["lifecycle_p3_target"]["id"])
            return row, False

        with (
            patch("trail_worker.load_server_batch", return_value=rows),
            patch("trail_worker.maintain_grid", side_effect=fake_maintain_grid),
            patch("trail_worker.random.shuffle"),
            patch("trail_worker.prune_done_rows", return_value=(rows, False)),
            patch("trail_worker.prune_grid_level_history", return_value=False),
            patch("trail_worker.save_server_batch"),
        ):
            run_once()

        self.assertEqual(p3_targets, [f"debt-{index}" for index in range(11, 1, -1)])

    @patch("trail_worker.lifecycle_p3_restore_allowed", new=lambda _cache: True)
    def test_run_once_stops_p3_scan_when_snapshotted_budget_is_spent(self) -> None:
        levels = [
            {"status": GRID_CHAIN_DEBT_STATUS, "id": f"debt-{index}"}
            for index in range(5)
        ]
        rows = [{"type": "grid", "status": "active", "coin": "BTC", "levels": levels}]
        p3_targets = []

        def fake_maintain_grid(row: dict, cache: dict) -> tuple[dict, bool]:
            if cache.get("grid_action_phase") == "p3":
                p3_targets.append(cache["lifecycle_p3_target"]["id"])
                cache.setdefault("lifecycle_p3_restore_budget", 2)
                cache["lifecycle_p3_restore_attempts"] = len(p3_targets)
            return row, False

        with (
            patch("trail_worker.load_server_batch", return_value=rows),
            patch("trail_worker.maintain_grid", side_effect=fake_maintain_grid),
            patch("trail_worker.random.shuffle"),
            patch("trail_worker.prune_done_rows", return_value=(rows, False)),
            patch("trail_worker.prune_grid_level_history", return_value=False),
            patch("trail_worker.save_server_batch"),
        ):
            run_once()

        self.assertEqual(p3_targets, ["debt-4", "debt-3"])

    @patch("trail_worker.lifecycle_p3_restore_allowed", new=lambda _cache: True)
    def test_run_once_refreshes_position_and_market_caches_between_action_phases(self) -> None:
        rows = [{"type": "grid", "status": "active", "coin": "BTC", "levels": []}]
        seen = []

        class FakeInfo:
            def __init__(self) -> None:
                self.clear_calls = 0

            def clear_cache(self) -> None:
                self.clear_calls += 1

        info = FakeInfo()

        def fake_maintain_grid(row: dict, cache: dict) -> tuple[dict, bool]:
            seen.append((
                cache.get("grid_action_phase"),
                cache.get("user_states"),
                cache.get("mids"),
                cache.get("action_limit_p1_budget_remaining"),
            ))
            cache["user_states"] = {"stale": True}
            cache["account_margin_ratios"] = {"stale": True}
            cache["open_orders"] = {"stale": True}
            cache["fills"] = {"stale": True}
            cache.setdefault("mids", {})["shared"] = True
            cache.setdefault("action_limit_p1_budget_remaining", 3)
            cache.setdefault("clients", {})["shared"] = (info, None, "account", None, None)
            return row, False

        with (
            patch("trail_worker.load_server_batch", return_value=rows),
            patch("trail_worker.maintain_grid", side_effect=fake_maintain_grid),
            patch("trail_worker.random.shuffle"),
            patch("trail_worker.prune_done_rows", return_value=(rows, False)),
            patch("trail_worker.prune_grid_level_history", return_value=False),
        ):
            run_once()

        self.assertEqual(seen[0], ("p0", None, None, None))
        self.assertEqual(seen[1], ("p1", None, None, 3))
        first_p5 = next(item for item in seen if item[0] == "p5")
        first_p6 = next(item for item in seen if item[0] == "p6")
        self.assertEqual(first_p5[:3], ("p5", None, {"shared": True}))
        self.assertEqual(first_p6[:3], ("p6", None, None))
        self.assertEqual(seen[-1][:3], ("p11", None, None))
        self.assertEqual(info.clear_calls, 10)

    def test_lifecycle_context_fetches_only_phase_required_data_and_keeps_asset_metadata(self) -> None:
        class FakeInfo:
            def __init__(self) -> None:
                self.calls = {
                    "meta": 0,
                    "mids": 0,
                    "book": 0,
                    "state": 0,
                    "spot": 0,
                    "open": 0,
                    "fills": 0,
                    "rate": 0,
                }

            def post(self, path, payload):
                self.calls["rate"] += 1
                return {"nRequestsUsed": 0, "nRequestsCap": 1000}

            def meta(self, dex=""):
                self.calls["meta"] += 1
                return {"universe": [{"name": "BTC", "szDecimals": 2, "maxLeverage": 20}]}

            def all_mids(self, dex=""):
                self.calls["mids"] += 1
                return {"BTC": "100"}

            def l2_snapshot(self, coin):
                self.calls["book"] += 1
                return {"levels": [[{"px": "99"}], [{"px": "101"}]]}

            def user_state(self, account, dex=""):
                self.calls["state"] += 1
                return {"assetPositions": []}

            def spot_user_state(self, account):
                self.calls["spot"] += 1
                return {"balances": [{"token": 0, "coin": "USDC", "total": "20", "hold": "1"}]}

            def frontend_open_orders(self, account, dex=""):
                self.calls["open"] += 1
                return []

            def user_fills_by_time(self, account, start_ms, end_ms):
                self.calls["fills"] += 1
                return []

        info = FakeInfo()
        row = {"type": "grid", "status": "active", "network": "mainnet", "coin": "BTC"}
        cache = {"now": 123, "grid_action_phase": "p0"}

        with patch("trail_worker.build_clients", return_value=(info, object(), "acct", "signer", {})):
            lifecycle_context(row, cache)
            self.assertEqual(
                info.calls,
                {"meta": 1, "mids": 1, "book": 0, "state": 1, "spot": 1, "open": 1, "fills": 0, "rate": 1},
            )

            for name in ("mids", "books", "user_states", "spot_user_states", "fills"):
                cache.pop(name, None)
            cache["grid_action_phase"] = "p7"
            lifecycle_context(row, cache)
            self.assertEqual(info.calls["meta"], 1)
            self.assertEqual(info.calls["mids"], 1)
            self.assertEqual(info.calls["book"], 0)
            self.assertEqual(info.calls["state"], 1)
            self.assertEqual(info.calls["spot"], 2)
            self.assertEqual(info.calls["open"], 1)
            self.assertEqual(info.calls["fills"], 0)

            for name in ("mids", "books", "user_states", "spot_user_states", "fills"):
                cache.pop(name, None)
            cache["grid_action_phase"] = "p5"
            lifecycle_context(row, cache)
            self.assertEqual(info.calls["meta"], 1)
            self.assertEqual(info.calls["mids"], 2)
            self.assertEqual(info.calls["book"], 0)
            self.assertEqual(info.calls["state"], 1)
            self.assertEqual(info.calls["spot"], 3)
            self.assertEqual(info.calls["open"], 1)
            self.assertEqual(info.calls["fills"], 0)

            for name in ("mids", "books", "user_states", "spot_user_states", "fills"):
                cache.pop(name, None)
            cache["grid_action_phase"] = "p2"
            lifecycle_context(row, cache)
            self.assertEqual(info.calls["meta"], 1)
            self.assertEqual(info.calls["mids"], 3)
            self.assertEqual(info.calls["book"], 0)
            self.assertEqual(info.calls["state"], 2)
            self.assertEqual(info.calls["spot"], 4)
            self.assertEqual(info.calls["open"], 1)
            self.assertEqual(info.calls["fills"], 0)

            for name in ("mids", "books", "user_states", "spot_user_states", "fills"):
                cache.pop(name, None)
            cache["grid_action_phase"] = "p4"
            lifecycle_context(row, cache)
            self.assertEqual(info.calls["book"], 0)
            self.assertEqual(info.calls["state"], 3)
            self.assertEqual(info.calls["spot"], 4)

            for name in ("mids", "books", "user_states", "spot_user_states", "fills"):
                cache.pop(name, None)
            cache["grid_action_phase"] = "p3"
            lifecycle_context(row, cache)
            self.assertEqual(info.calls["book"], 1)
            self.assertEqual(info.calls["state"], 4)
            self.assertEqual(info.calls["spot"], 5)

            for name in ("mids", "books", "user_states", "spot_user_states", "fills", "open_orders"):
                cache.pop(name, None)
            cache["grid_action_phase"] = "p8"
            lifecycle_context(row, cache)
            self.assertEqual(info.calls["mids"], 6)
            self.assertEqual(info.calls["book"], 1)
            self.assertEqual(info.calls["state"], 4)
            self.assertEqual(info.calls["spot"], 6)
            self.assertEqual(info.calls["open"], 2)
            self.assertEqual(info.calls["fills"], 0)

    def test_limit_chase_p3_waits_every_ten_seconds_for_market_and_replacement_capacity(self) -> None:
        class FakeInfo:
            def all_mids(self, dex):
                return {"BTC": "100"}

            def user_state(self, account, dex=""):
                return {
                    "assetPositions": [
                        {"position": {"coin": "BTC", "szi": "2", "positionValue": "200"}}
                    ]
                }

            def spot_user_state(self, account):
                return {
                    "balances": [
                        {"token": 0, "coin": "USDC", "total": "30", "hold": "5"}
                    ]
                }

        class FakeExchange:
            def __init__(self):
                self.orders = []

            def _slippage_price(self, coin, is_buy, slippage, reference_price):
                return Decimal(str(reference_price)) * (Decimal("1.001") if is_buy else Decimal("0.999"))

            def order(self, coin, is_buy, size, limit_px, order_type, reduce_only=False):
                self.orders.append((coin, is_buy, size, limit_px, order_type, reduce_only))
                if len(self.orders) == 1:
                    return {
                        "status": "err",
                        "response": (
                            "Too many cumulative requests sent (10 > 9) for cumulative volume traded $100. "
                            "Place taker orders to free up 1 request per USDC traded."
                        ),
                    }
                if len(self.orders) == 2:
                    return {
                        "status": "ok",
                        "response": {
                            "data": {
                                "statuses": [
                                    {"filled": {"oid": 11, "totalSz": "0.3", "avgPx": "101"}}
                                ]
                            }
                        },
                    }
                if len(self.orders) == 3:
                    return {
                        "status": "err",
                        "response": (
                            "Too many cumulative requests sent (11 > 10) for cumulative volume traded $101. "
                            "Place taker orders to free up 1 request per USDC traded."
                        ),
                    }
                return {
                    "status": "ok",
                    "response": {"data": {"statuses": [{"resting": {"oid": 12}}]}},
                }

        row = {
            "type": "grid",
            "status": "active",
            "network": "mainnet",
            "account": "0xabc",
            "coin": "BTC",
            "dex": "",
            "position_limit_mode": "limit",
            "min_position_value": "-100",
            "max_position_value": "150",
            "gap_rate": "0.01",
            "base_buy_size": "0.3",
            "base_sell_size": "0.3",
            "min_order_value": "10",
            "sz_decimals": 2,
            "levels": [],
            "limit_chase_error": "stale minimum notional rejection",
            "limit_chase_error_at": 122,
        }
        info = FakeInfo()
        exchange = FakeExchange()
        cache = {
            "now": 123,
            "action_limit_headroom": 0,
            "action_limit_error": "P2 action quota unavailable",
            "limit_chase_p1_completed": True,
            "clients": {("mainnet", 20.0, ""): (info, exchange, "0xabc", None, None)},
            "limit_chase_candidates": [
                {"row": row, "startup_position_value": "180", "startup_is_buy": False}
            ],
        }

        with (
            patch("trail_worker.clear_info_cache"),
            patch("trail_worker.resolve_perp_asset", return_value=("BTC", {"szDecimals": 2, "maxLeverage": 20})),
            patch("trail_worker.time.sleep") as sleep_mock,
        ):
            self.assertTrue(run_grid_limit_chase_p3(cache))

        self.assertEqual(len(exchange.orders), 4)
        self.assertEqual(sleep_mock.call_count, 2)
        self.assertTrue(all(call.args == (10,) for call in sleep_mock.call_args_list))
        self.assertEqual(exchange.orders[0][1], False)
        self.assertEqual(exchange.orders[0][4], {"limit": {"tif": "Ioc"}})
        self.assertTrue(exchange.orders[0][5])
        self.assertEqual(exchange.orders[1][1], False)
        self.assertEqual(exchange.orders[1][4], {"limit": {"tif": "Ioc"}})
        self.assertEqual(exchange.orders[2][1], True)
        self.assertEqual(exchange.orders[2][3], 98.98)
        self.assertEqual(exchange.orders[2][4], {"limit": {"tif": "Gtc"}})
        self.assertFalse(exchange.orders[2][5])
        self.assertEqual(exchange.orders[3][1], True)
        self.assertEqual(exchange.orders[3][3], 98.98)
        self.assertEqual(exchange.orders[3][4], {"limit": {"tif": "Gtc"}})
        replacement = row["levels"][0]
        self.assertEqual(replacement["oid"], 12)
        self.assertTrue(replacement["replace_never_cancel"])
        self.assertEqual(row["limit_chase_market_action_limit_wait_seconds"], 10)
        self.assertEqual(row["limit_chase_market_action_limit_wait_count"], 1)
        self.assertEqual(replacement["limit_chase_replacement_action_limit_wait_seconds"], 10)
        self.assertEqual(replacement["limit_chase_replacement_action_limit_wait_count"], 1)
        self.assertEqual(row["limit_chase_withdrawable"], "25")
        self.assertEqual(row["limit_chase_status"], "submitted")
        self.assertEqual(row["limit_chase_fill_price"], "101")
        self.assertEqual(row["limit_chase_replacement_anchor_source"], "market_fill")
        self.assertNotIn("limit_chase_error", row)
        self.assertNotIn("limit_chase_error_at", row)

    def test_legacy_limit_chase_ignores_add_risk_candidate(self) -> None:
        class FakeInfo:
            def all_mids(self, dex):
                return {"BTC": "100"}

            def user_state(self, account, dex=""):
                return {
                    "assetPositions": [
                        {"position": {
                            "coin": "BTC", "szi": "0.5", "positionValue": "50",
                            "leverage": {"type": "cross", "value": 20},
                        }}
                    ]
                }

            def spot_user_state(self, account):
                return {
                    "balances": [
                        {"token": 0, "coin": "USDC", "total": "13", "hold": "10"}
                    ]
                }

        class FakeExchange:
            def _slippage_price(self, coin, is_buy, slippage, reference_price):
                return reference_price

            def order(self, *args, **kwargs):
                raise AssertionError("reduction-only legacy P4 must not submit add-risk")

        row = {
            "type": "grid",
            "status": "active",
            "network": "mainnet",
            "account": "0xabc",
            "coin": "BTC",
            "position_limit_mode": "limit",
            "min_position_value": "100",
            "max_position_value": "150",
            "gap_rate": "0.01",
            "base_buy_size": "0.3",
            "base_sell_size": "0.3",
            "levels": [],
        }
        cache = {
            "now": 123,
            "action_limit_headroom": 200,
            "limit_chase_p1_completed": True,
            "clients": {("mainnet", 20.0, ""): (FakeInfo(), FakeExchange(), "0xabc", None, None)},
            "limit_chase_candidates": [{"row": row, "startup_position_value": "180"}],
        }

        with (
            patch("trail_worker.clear_info_cache"),
            patch("trail_worker.resolve_perp_asset", return_value=("BTC", {"szDecimals": 2, "maxLeverage": 20})),
        ):
            self.assertFalse(run_grid_limit_chase_p3(cache))

        self.assertEqual(row["levels"], [])

    def test_precheck_action_limit_initializes_shared_p1_budget_below_cap_once(self) -> None:
        class FakeInfo:
            def __init__(self) -> None:
                self.calls = 0

            def post(self, path: str, payload: dict) -> dict:
                self.calls += 1
                if path != "/info" or payload.get("type") != "userRateLimit":
                    raise AssertionError("unexpected userRateLimit request")
                return {"nRequestsUsed": 100, "nRequestsCap": 105}

        info = FakeInfo()
        cache: dict = {}

        self.assertIsNone(precheck_action_limit(info, "0xabc", cache, "mainnet", 123))
        self.assertEqual(action_limit_p1_budget_remaining(cache), 4)
        consume_action_limit_p1_budget(cache)
        self.assertEqual(action_limit_p1_budget_remaining(cache), 3)
        self.assertIsNone(precheck_action_limit(info, "0xabc", cache, "mainnet", 124))

        self.assertEqual(action_limit_p1_budget_remaining(cache), 3)
        self.assertEqual(info.calls, 1)

    def test_action_limit_p1_budget_gates_cancels(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.requests = []

            def bulk_cancel(self, requests: list[dict]) -> dict:
                self.requests.append(requests)
                return {"status": "ok", "response": {"data": {"statuses": ["success"] * len(requests)}}}

        exchange = FakeExchange()
        entries = [{"oid": 1, "status": "active"}, {"oid": 2, "status": "active"}]
        cache = {
            "action_limit_error": "address action limit exhausted",
            "action_limit_p1_budget_remaining": 1,
        }

        self.assertEqual(cancel_grid_entries_with_p1_budget(exchange, "BTC", entries, 123, "paused_limit", cache), 0)
        self.assertEqual(exchange.requests, [])
        enable_action_limit_p1_budget(cache)
        self.assertEqual(cancel_grid_entries_with_p1_budget(exchange, "BTC", entries, 124, "paused_limit", cache), 1)

        self.assertEqual(exchange.requests, [[{"coin": "BTC", "oid": 1}]])
        self.assertEqual(entries[0]["status"], "paused_limit")
        self.assertEqual(entries[1]["status"], "active")
        self.assertEqual(action_limit_p1_budget_remaining(cache), 0)

    def test_withdrawable_p1_tail_cancel_uses_p1_budget(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.requests = []

            def bulk_cancel(self, requests: list[dict]) -> dict:
                self.requests.append(requests)
                return {"status": "ok", "response": {"data": {"statuses": ["success"]}}}

        exchange = FakeExchange()
        entry = {"oid": 1, "status": "active", "reduce_only": False}
        cache = {
            "grid_action_phase": GRID_ACTION_PHASE_P1_WITHDRAWABLE,
            "action_limit_p1_budget_remaining": 1,
            "action_limit_p1_budget_initialized": True,
        }
        enable_action_limit_p1_budget(cache)

        self.assertEqual(
            cancel_grid_entries_with_p1_budget(
                exchange,
                "BTC",
                [entry],
                123,
                "paused_withdrawable",
                cache,
            ),
            1,
        )
        self.assertEqual(exchange.requests, [[{"coin": "BTC", "oid": 1}]])
        self.assertEqual(entry["status"], "paused_withdrawable")
        self.assertEqual(action_limit_p1_budget_remaining(cache), 0)

    def test_cancel_grid_entries_marks_only_item_successes(self) -> None:
        class FakeExchange:
            def bulk_cancel(self, requests: list[dict]) -> dict:
                return {
                    "status": "ok",
                    "response": {"data": {"statuses": ["success", {"error": "order was already filled"}]}},
                }

        entries = [{"oid": 1, "status": "active"}, {"oid": 2, "status": "active"}]

        self.assertEqual(cancel_grid_entries(FakeExchange(), "BTC", entries, 123, "paused_limit"), 1)
        self.assertEqual(entries[0]["status"], "paused_limit")
        self.assertEqual(entries[1]["status"], "active")

    def test_cancel_statuses_missing_or_wrong_length_confirm_nothing(self) -> None:
        requests = [{"coin": "BTC", "oid": 1}, {"coin": "BTC", "oid": 2}]

        missing = successful_cancel_oids({"status": "ok"}, requests)
        mismatched = successful_cancel_oids(
            {"status": "ok", "response": {"data": {"statuses": ["success"]}}},
            requests,
        )

        self.assertEqual(missing[0], set())
        self.assertIn("did not include statuses", missing[1][0])
        self.assertEqual(mismatched[0], set())
        self.assertIn("did not match requests length", mismatched[1][0])

    def test_regular_bulk_cancel_marks_only_successful_batch_oids(self) -> None:
        class FakeExchange:
            def bulk_cancel(self, requests: list[dict]) -> dict:
                return {
                    "status": "ok",
                    "response": {"data": {"statuses": ["success", {"error": "order was already filled"}]}},
                }

        orders = [
            {"coin": "BTC", "side": "B", "oid": 1, "limitPx": "100", "origSz": "1"},
            {"coin": "BTC", "side": "A", "oid": 2, "limitPx": "101", "origSz": "1"},
        ]
        with (
            patch("hl_order.collect_frontend_open_orders", return_value=orders),
            patch("hl_order.mark_cancelled_server_batch_oids", return_value=1) as mark_cancelled,
            patch("hl_order.print_account_metrics"),
            patch("hl_order.print_box"),
            patch("hl_order.print_order_row"),
            patch("builtins.print"),
        ):
            cancel_order(FakeExchange(), object(), "account", "mainnet", "BTC", "", "all", False)

        mark_cancelled.assert_called_once()
        self.assertEqual(mark_cancelled.call_args.args[2], {1})

    def test_tracked_p1_budget_gates_cancels_below_cap(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.requests = []

            def bulk_cancel(self, requests: list[dict]) -> dict:
                self.requests.append(requests)
                return {"status": "ok", "response": {"data": {"statuses": ["success"] * len(requests)}}}

        exchange = FakeExchange()
        entries = [{"oid": 1, "status": "active"}]
        cache = {
            "action_limit_p1_budget_remaining": 0,
            "action_limit_p1_budget_initialized": True,
        }
        enable_action_limit_p1_budget(cache)

        self.assertEqual(cancel_grid_entries_with_p1_budget(exchange, "BTC", entries, 123, "paused_limit", cache), 0)
        self.assertEqual(exchange.requests, [])
        self.assertEqual(entries[0]["status"], "active")

    def test_p2_work_requires_more_than_one_hundred_headroom(self) -> None:
        self.assertTrue(noncritical_grid_work_allowed({"action_limit_headroom": 101}))
        self.assertFalse(noncritical_grid_work_allowed({"action_limit_headroom": 100}))
        self.assertFalse(
            noncritical_grid_work_allowed(
                {"action_limit_error": "address action limit exhausted", "action_limit_headroom": 1000}
            )
        )

    def test_p1_consumption_reduces_p2_headroom(self) -> None:
        cache = {"action_limit_headroom": 101}

        consume_action_limit_headroom(cache)

        self.assertEqual(cache["action_limit_headroom"], 100)
        self.assertFalse(noncritical_grid_work_allowed(cache))

    def test_p0_reservation_pre_deducts_headroom_and_clamps_p1_budget(self) -> None:
        cache = {
            "action_limit_headroom": 5,
            "action_limit_p1_budget_remaining": 4,
            "action_limit_p1_enabled": True,
        }

        reserve_grid_exchange_actions(cache)

        self.assertEqual(cache["action_limit_headroom"], 4)
        self.assertEqual(action_limit_p1_budget_remaining(cache), 3)

    def test_p1_reservation_pre_deducts_both_budgets_once(self) -> None:
        cache = {
            "action_limit_headroom": 5,
            "action_limit_p1_budget_remaining": 4,
            "action_limit_p1_enabled": True,
        }

        reserve_grid_exchange_actions(cache, consume_p1_budget=True)

        self.assertEqual(cache["action_limit_headroom"], 4)
        self.assertEqual(action_limit_p1_budget_remaining(cache), 3)

    def test_p1_reservation_rejects_before_exchange_when_budget_is_empty(self) -> None:
        cache = {
            "action_limit_headroom": 5,
            "action_limit_p1_budget_remaining": 0,
            "action_limit_p1_enabled": True,
        }

        with self.assertRaises(GridActionBudgetUnavailable):
            reserve_grid_exchange_actions(cache, consume_p1_budget=True)

        self.assertEqual(cache["action_limit_headroom"], 5)
        self.assertEqual(action_limit_p1_budget_remaining(cache), 0)

    def test_bulk_cancel_pre_deducts_every_address_action(self) -> None:
        class FakeExchange:
            def bulk_cancel(self, requests: list[dict]) -> dict:
                return {
                    "status": "ok",
                    "response": {"data": {"statuses": ["success"] * len(requests)}},
                }

        entries = [{"oid": 1, "status": "active"}, {"oid": 2, "status": "active"}]
        cache = {
            "action_limit_headroom": 5,
            "action_limit_p1_budget_remaining": 4,
            "action_limit_p1_enabled": True,
        }

        self.assertEqual(
            cancel_grid_entries(
                FakeExchange(),
                "BTC",
                entries,
                123,
                "paused_limit",
                cache=cache,
            ),
            2,
        )

        self.assertEqual(cache["action_limit_headroom"], 3)
        self.assertEqual(action_limit_p1_budget_remaining(cache), 2)

    def test_cumulative_action_limit_text_is_recognized(self) -> None:
        text = (
            "Failed to submit grid child order: {'status': 'err', 'response': "
            "'Too many cumulative requests sent (208641 > 207574) for cumulative volume traded $197575. "
            "Place taker orders to free up 1 request per USDC traded.'}"
        )
        self.assertTrue(is_cumulative_action_limit_text(text))
        self.assertFalse(is_cumulative_action_limit_text("Too many requests"))

    def test_manual_order_action_limit_text_is_recognized(self) -> None:
        text = (
            "Too many cumulative requests sent (211928 > 211236) for cumulative volume traded $201237.65. "
            "Place taker orders to free up 1 request per USDC traded."
        )
        self.assertTrue(hl_order_is_cumulative_action_limit_text(text))
        self.assertFalse(hl_order_is_cumulative_action_limit_text("Too many requests"))

    def test_manual_order_action_limit_retry_retries_then_succeeds(self) -> None:
        action_limit_result = {
            "status": "err",
            "response": (
                "Too many cumulative requests sent (211928 > 211236) for cumulative volume traded $201237.65. "
                "Place taker orders to free up 1 request per USDC traded."
            ),
        }
        ok_result = {"status": "ok", "response": {"data": {"statuses": [{"resting": {"oid": 1}}]}}}
        results = [action_limit_result, action_limit_result, ok_result]
        calls = []

        def submit():
            calls.append(1)
            return results.pop(0)

        with patch("hl_order.time.sleep") as sleep:
            self.assertEqual(
                submit_with_action_limit_retry(submit, "test", max_retries=3, retry_delay_seconds=10),
                ok_result,
            )

        self.assertEqual(len(calls), 3)
        self.assertEqual(sleep.call_count, 2)
        sleep.assert_called_with(10)

    def test_manual_bulk_partial_success_action_limit_does_not_retry(self) -> None:
        result = {
            "status": "ok",
            "response": {
                "data": {
                    "statuses": [
                        {"resting": {"oid": 1}},
                        {
                            "error": (
                                "Too many cumulative requests sent (211928 > 211236) "
                                "for cumulative volume traded $201237.65."
                            )
                        },
                    ]
                }
            },
        }
        self.assertFalse(order_result_is_retryable_action_limit(result))

    def test_manual_bulk_all_action_limit_errors_are_retryable(self) -> None:
        result = {
            "status": "ok",
            "response": {
                "data": {
                    "statuses": [
                        {
                            "error": (
                                "Too many cumulative requests sent (211928 > 211236) "
                                "for cumulative volume traded $201237.65."
                            )
                        },
                        {
                            "error": (
                                "Too many cumulative requests sent (211928 > 211236) "
                                "for cumulative volume traded $201237.65."
                            )
                        },
                    ]
                }
            },
        }
        self.assertTrue(order_result_is_retryable_action_limit(result))

    def test_trail_modify_keeps_active_on_response_action_limit(self) -> None:
        class FakeExchange:
            def modify_order(self, *args, **kwargs):
                return {
                    "status": "ok",
                    "response": {"data": {"statuses": [{"error": "Too many requests: action limit reached"}]}},
                }

        row = {
            "network": "mainnet",
            "coin": "BTC",
            "oid": 1,
            "is_buy": False,
            "side": "A",
            "amount": "10",
            "size": "1",
            "best_px": "100",
            "stop_px": "95",
            "trail_distance": "5",
            "status": "active",
        }
        plan = {"size": Decimal("1"), "limit_px": Decimal("96"), "order_type": {"trigger": {}}}
        with (
            patch("trail_worker.build_clients", return_value=(object(), FakeExchange(), "account", None, None)),
            patch("trail_worker.resolve_perp_asset", return_value=("BTC", {"szDecimals": 2})),
            patch("trail_worker.find_open_order_by_oid", return_value={"oid": 1}),
            patch("trail_worker.build_trigger_order_plan", return_value=plan),
        ):
            updated, changed = modify_trail_stop(row, Decimal("101"))

        self.assertTrue(changed)
        self.assertEqual(updated["status"], "active")
        self.assertIn("action limit", updated["last_error"])
        self.assertEqual(updated["stop_px"], "95")

    def test_trail_modify_marks_permanent_response_error(self) -> None:
        class FakeExchange:
            def modify_order(self, *args, **kwargs):
                return {
                    "status": "ok",
                    "response": {"data": {"statuses": [{"error": "invalid trigger price"}]}},
                }

        row = {
            "network": "mainnet",
            "coin": "BTC",
            "oid": 1,
            "is_buy": False,
            "side": "A",
            "amount": "10",
            "size": "1",
            "best_px": "100",
            "stop_px": "95",
            "trail_distance": "5",
            "status": "active",
        }
        plan = {"size": Decimal("1"), "limit_px": Decimal("96"), "order_type": {"trigger": {}}}
        with (
            patch("trail_worker.build_clients", return_value=(object(), FakeExchange(), "account", None, None)),
            patch("trail_worker.resolve_perp_asset", return_value=("BTC", {"szDecimals": 2})),
            patch("trail_worker.find_open_order_by_oid", return_value={"oid": 1}),
            patch("trail_worker.build_trigger_order_plan", return_value=plan),
        ):
            updated, changed = modify_trail_stop(row, Decimal("101"))

        self.assertTrue(changed)
        self.assertEqual(updated["status"], "error")
        self.assertIn("invalid trigger price", updated["error"])

    def test_min_trade_notional_rejected_is_min_order_value_error(self) -> None:
        self.assertTrue(is_min_order_value_error_text("minTradeNtlRejected"))

    def test_action_limit_defer_keeps_order_status_and_oid(self) -> None:
        order = {"status": "active", "oid": 123, "side": "buy"}
        pause_grid_order_for_action_limit(order, 456, "Too many cumulative requests sent", old_oid=123)
        self.assertEqual(order["status"], "active")
        self.assertEqual(order["oid"], 123)
        self.assertEqual(order["action_limit_deferred_at"], 456)
        self.assertEqual(order["action_limit_deferred_status"], "active")
        self.assertEqual(order["action_limit_deferred_oid"], 123)

    def test_grid_gap_zero_requests_default_spacing(self) -> None:
        for value in (["0"], ["0%"], ["0.0%"]):
            args = Namespace(gap=value, resolved_grid_gap_spec=None)
            with patch(
                "hl_order.effective_perp_fee_rates",
                return_value={
                    "taker_effective": Decimal("0.0004"),
                    "maker_effective": Decimal("0.0001"),
                },
            ):
                spacing = resolve_grid_spacing(args, object(), "account", {"szDecimals": 3}, "", Decimal("400"))

            self.assertTrue(is_auto_grid_gap(value))
            self.assertEqual(spacing, Decimal("0.000200"))
            self.assertEqual(
                args.resolved_grid_gap_spec,
                ["0.0200% (2 x effective maker 0.0100%)"],
            )

    def test_hip3_grid_gap_uses_asset_deployer_fee_scale(self) -> None:
        args = Namespace(gap=None, resolved_grid_gap_spec=None)
        account_fees = {
            "userCrossRate": "0.00045",
            "userAddRate": "0.00015",
            "activeReferralDiscount": "0.04",
        }
        asset = {
            "szDecimals": 3,
            "deployerFeeScale": "1.0",
            "growthMode": "enabled",
        }

        with (
            patch("hl_order.account_fee_info", return_value=account_fees),
            patch("hl_order.perp_dex_config", return_value={"name": "xyz"}),
        ):
            spacing = resolve_grid_spacing(
                args, object(), "account", asset, "xyz", Decimal("7402.65")
            )

        self.assertEqual(
            spacing,
            Decimal("0.000057600"),
        )
        self.assertEqual(
            args.resolved_grid_gap_spec,
            ["0.0058% (2 x effective maker 0.0029%)"],
        )

    def test_grid_gap_prices_round_outward_to_sz_decimals_tick(self) -> None:
        class FakeInfo:
            def user_state(self, account: str, dex: str = "") -> dict:
                return {"assetPositions": []}

        args = Namespace(
            trend=None,
            gap=["0.0058%"],
            grid_min="10",
            grid_position_limit_mode="abs",
            grid_position_min_value="0",
            grid_avg=None,
            resolved_grid_gap_spec=None,
        )
        mid = Decimal("131.75")
        base_gap = Decimal("0.000058")
        plans = build_grid_orders(
            args,
            FakeInfo(),
            "account",
            "",
            None,
            "xyz:SKHY",
            {"szDecimals": 2},
            Decimal("100"),
            mid,
            Decimal("0.05"),
        )
        first_buy = next(plan for plan in plans if plan["label"] == "buy 1")
        first_sell = next(plan for plan in plans if plan["label"] == "sell 1")

        self.assertEqual(first_buy["limit_px"], Decimal("131.74"))
        self.assertEqual(first_sell["limit_px"], Decimal("131.76"))
        self.assertGreaterEqual(mid - first_buy["limit_px"], mid * base_gap)
        self.assertGreaterEqual(first_sell["limit_px"] - mid, mid * base_gap)

    def test_grid_gap_positive_still_uses_explicit_spacing(self) -> None:
        args = Namespace(gap=["0.3%"], resolved_grid_gap_spec=None)

        spacing = resolve_grid_spacing(args, object(), "account", {"szDecimals": 3}, "", Decimal("400"))

        self.assertFalse(is_auto_grid_gap(args.gap))
        self.assertEqual(spacing, Decimal("0.003"))
        self.assertIsNone(args.resolved_grid_gap_spec)

    def test_server_batch_atomic_write_sets_private_runtime_mode(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "server_batch.json"
            save_server_batch([], path)

            self.assertEqual(path.stat().st_mode & 0o777, 0o640)

    def test_duplicate_grid_batch_guard_blocks_active_same_coin(self) -> None:
        rows = [
            {
                "type": "grid",
                "status": "active",
                "network": "mainnet",
                "account": "0xabc",
                "coin": "xyz:SP500",
            },
            {
                "type": "grid",
                "status": "cancelled",
                "network": "mainnet",
                "account": "0xabc",
                "coin": "xyz:SP500",
            },
        ]

        with self.assertRaisesRegex(ValueError, "active grid batch already exists for xyz:SP500"):
            ensure_no_duplicate_grid_batch(rows, "mainnet", "0xabc", "xyz:SP500")

    def test_duplicate_grid_batch_guard_allows_cancelled_same_coin(self) -> None:
        rows = [
            {
                "type": "grid",
                "status": "cancelled",
                "network": "mainnet",
                "account": "0xabc",
                "coin": "xyz:SP500",
            }
        ]

        ensure_no_duplicate_grid_batch(rows, "mainnet", "0xabc", "xyz:SP500")

    def test_worker_uses_row_dex_for_legacy_raw_coin(self) -> None:
        row = {"coin": "xyz:JPY", "raw_coin": "JPY", "dex": "xyz"}

        self.assertEqual(batch_row_raw_coin(row), "xyz:JPY")

    def test_worker_prefers_resolved_coin_over_legacy_alias(self) -> None:
        row = {"coin": "xyz:XYZ100", "raw_coin": "QQQ", "dex": "xyz"}

        self.assertEqual(batch_row_raw_coin(row), "xyz:XYZ100")

    def test_legacy_dex_raw_coin_error_is_recoverable(self) -> None:
        row = {
            "type": "grid",
            "status": "error",
            "coin": "xyz:JPY",
            "raw_coin": "JPY",
            "dex": "xyz",
            "error": "Unknown perp coin: JPY",
        }

        self.assertTrue(grid_row_recoverable_from_error(row))

    def test_bare_coin_key_error_is_recoverable(self) -> None:
        row = {
            "type": "grid",
            "status": "error",
            "coin": "xyz:SPCX",
            "raw_coin": "xyz:SPCX",
            "dex": "xyz",
            "error": "'xyz:SPCX'",
            "note": "grid maintained before the old key error",
        }

        self.assertTrue(grid_row_recoverable_from_error(row))

    def test_foreign_qualified_coin_key_error_is_recoverable(self) -> None:
        row = {
            "type": "grid",
            "status": "error",
            "coin": "mkts:USTECH",
            "raw_coin": "mkts:USTECH",
            "dex": "mkts",
            "error": "'xyz:JPY'",
        }

        self.assertTrue(grid_row_recoverable_from_error(row))

    def test_isolated_opening_leverage_error_is_recoverable(self) -> None:
        row = {
            "type": "grid",
            "status": "error",
            "coin": "xyz:JPY",
            "raw_coin": "JPY",
            "dex": "xyz",
            "error": "Failed to set isolated opening leverage to 5x for xyz:JPY; order was not submitted.",
        }

        self.assertTrue(grid_row_recoverable_from_error(row))

    def test_grid_detail_rows_sort_all_sides_by_price_desc(self) -> None:
        row = {
            "levels": [
                {"side": "buy", "status": "active", "oid": 1, "price": "99", "size": "1"},
                {"side": "sell", "status": "active", "oid": 2, "price": "105", "size": "1"},
                {"side": "sell", "status": "active", "oid": 3, "price": "103", "size": "1"},
                {"side": "buy", "status": "active", "oid": 4, "price": "101", "size": "1"},
            ]
        }

        rows = format_grid_detail_rows(row, {1, 2, 3, 4})

        self.assertEqual([item["price"] for item in rows], ["105.00", "103.00", "101.00", "99.00"])
        self.assertEqual([item["iteration"] for item in rows], ["0", "0", "0", "0"])

    def test_grid_detail_excludes_p3_and_displays_chain_source_and_profit(self) -> None:
        row = {
            "levels": [
                {
                    "side": "sell", "status": "active", "oid": 1,
                    "price": "101", "size": "0.2", "grid_leg": 1,
                    "iteration": 3, "birth_source": "panic",
                    "economic_chain_id": "CHAIN00001", "submitted_at": 10,
                },
                {
                    "side": "buy", "status": "chain_debt", "price": "99",
                    "size": "0.2", "grid_leg": 1, "p3_queue_seq": 5,
                    "economic_chain_id": "CHAIN00002", "chain_debt_at": 11,
                },
            ]
        }

        rows = format_grid_detail_rows(
            row,
            {1},
            current_mid=Decimal("100"),
            chain_metrics={
                "CHAIN00001": {
                    "net_size": Decimal("0"),
                    "cash_flow": Decimal("0.00533"),
                    "fees": Decimal("0"),
                    "debt_transfer_net": Decimal("0"),
                }
            },
        )

        detail_rows = [item for item in rows if item.get("economic_chain_id") == "CHAIN00001"]
        self.assertEqual(len(detail_rows), 1)
        self.assertEqual(detail_rows[0]["source"], "历史来源 P0；最近入队原因未记录")
        self.assertEqual(detail_rows[0]["chainPnl"], "+0.00533")

    def test_grid_detail_rows_insert_mid_marker_by_price(self) -> None:
        row = {
            "levels": [
                {"side": "buy", "status": "active", "oid": 1, "price": "99", "size": "1"},
                {"side": "sell", "status": "active", "oid": 2, "price": "105", "size": "1"},
                {"side": "sell", "status": "active", "oid": 3, "price": "101", "size": "1"},
            ]
        }

        rows = format_grid_detail_rows(row, {1, 2, 3}, Decimal("100"))

        self.assertEqual(
            [(item["status"], item["price"]) for item in rows],
            [
                ("active", "105.00"),
                ("active", "101.00"),
                ("mid", "--- 100.00 ---"),
                ("active", "99.00"),
            ],
        )

    def test_grid_detail_rows_show_only_pending_filled_replacement_state(self) -> None:
        row = {
            "levels": [
                {
                    "side": "buy",
                    "status": "filled",
                    "oid": 1,
                    "price": "99",
                    "size": "1",
                    "replacement_pending": True,
                },
                {
                    "side": "sell",
                    "status": "filled",
                    "oid": 2,
                    "price": "101",
                    "size": "1",
                    "replacement_pending": False,
                    "replacement_processed_at": 123,
                },
            ]
        }

        rows = format_grid_detail_rows(row, set())

        self.assertEqual([item["status"] for item in rows], ["filled_pending"])

    def test_grid_detail_rows_hide_skipped_account_margin_history(self) -> None:
        row = {
            "levels": [
                {"side": "buy", "status": "skipped_account_margin", "price": "99", "size": "1", "skipped_at": 1},
                {"side": "buy", "status": "paused_account_margin", "price": "98", "size": "1", "paused_at": 2},
                {"side": "buy", "status": "paused_roe", "price": "97", "size": "1", "paused_at": 3},
                {"side": "buy", "status": "legacy_pause", "price": "96", "size": "1", "paused_at": 4},
                {"side": "sell", "status": "active", "oid": 3, "price": "101", "size": "1"},
            ]
        }

        rows = format_grid_detail_rows(row, {3})

        self.assertEqual([item["status"] for item in rows], ["active", "paused_account_margin", "paused_roe"])
        self.assertNotIn("skipped_account_margin", [item["status"] for item in rows])
        self.assertNotIn("legacy_pause", [item["status"] for item in rows])

    def test_panic_ratio_without_active_reduce_uses_ten_percent_of_mid(self) -> None:
        row = {"levels": []}
        self.assertEqual(grid_panic_ratio(row, Decimal("-1"), Decimal("100"), Decimal("108")), Decimal("0.8"))
        self.assertEqual(grid_panic_ratio(row, Decimal("1"), Decimal("100"), Decimal("90")), Decimal("1"))
        self.assertIsNone(grid_panic_ratio(row, Decimal("0"), Decimal("100"), Decimal("90")))
        self.assertIsNone(grid_panic_ratio(row, Decimal("1"), Decimal("100"), None))
        self.assertIsNone(grid_panic_ratio(row, Decimal("1"), Decimal("100"), Decimal("110")))

    def test_panic_ratio_short_uses_liq_above_mid_and_buy_below_mid(self) -> None:
        row = {
            "levels": [
                {"side": "buy", "status": "active", "oid": 1, "price": "63", "size": "1"},
                {"side": "buy", "status": "active", "oid": 2, "price": "60", "size": "1"},
            ]
        }

        ratio = grid_panic_ratio(row, Decimal("-4"), Decimal("64"), Decimal("72"))

        self.assertEqual(ratio, Decimal("8"))

    def test_panic_ratio_long_uses_liq_below_mid_and_sell_above_mid(self) -> None:
        row = {
            "levels": [
                {"side": "sell", "status": "active", "oid": 1, "price": "105", "size": "1"},
                {"side": "sell", "status": "active", "oid": 2, "price": "110", "size": "1"},
            ]
        }

        ratio = grid_panic_ratio(row, Decimal("4"), Decimal("100"), Decimal("60"))

        self.assertEqual(ratio, Decimal("8"))

    def test_panic_ratio_ignores_inverted_price_geometry(self) -> None:
        short_row = {"levels": [{"side": "buy", "status": "active", "oid": 1, "price": "65", "size": "1"}]}
        long_row = {"levels": [{"side": "sell", "status": "active", "oid": 1, "price": "99", "size": "1"}]}

        self.assertIsNone(grid_panic_ratio(short_row, Decimal("-4"), Decimal("64"), Decimal("72")))
        self.assertIsNone(grid_panic_ratio(long_row, Decimal("4"), Decimal("100"), Decimal("60")))

    def test_panic_threshold_migrates_legacy_defaults_only(self) -> None:
        self.assertEqual(grid_panic_ratio_threshold({}), Decimal("1"))
        self.assertEqual(grid_panic_ratio_threshold({"panic_ratio_threshold": "10"}), Decimal("1"))
        self.assertEqual(grid_panic_ratio_threshold({"panic_ratio_threshold": "20"}), Decimal("1"))
        self.assertEqual(grid_panic_ratio_threshold({"panic_ratio_threshold": "30"}), Decimal("1"))
        self.assertEqual(grid_panic_ratio_threshold({"panic_ratio_threshold": "50"}), Decimal("1"))
        self.assertEqual(grid_panic_ratio_threshold({"panic_ratio_threshold": "60"}), Decimal("1"))
        self.assertEqual(grid_panic_ratio_threshold({"panic_ratio_threshold": "65"}), Decimal("1"))
        self.assertEqual(grid_panic_ratio_threshold({"panic_ratio_threshold": "70"}), Decimal("1"))
        self.assertEqual(grid_panic_ratio_threshold({"panic_ratio_threshold": "75"}), Decimal("1"))
        self.assertEqual(grid_panic_ratio_threshold({"panic_ratio_threshold": "80"}), Decimal("1"))
        self.assertEqual(grid_panic_ratio_threshold({"panic_ratio_threshold": "85"}), Decimal("1"))
        self.assertEqual(grid_panic_ratio_threshold({"panic_ratio_threshold": "15"}), Decimal("15"))

    def test_panic_reduce_order_is_reduce_only_ioc(self) -> None:
        class FakeExchange:
            def _slippage_price(self, coin, is_buy, slippage, reference_price):
                self.args = (coin, is_buy, Decimal(str(slippage)), Decimal(str(reference_price)))
                return reference_price * (1.001 if is_buy else 0.999)

        row = {
            "base_buy_size": "0.20",
            "base_sell_size": "0.20",
            "slippage": "0.001",
            "sz_decimals": 2,
        }

        order = build_grid_panic_reduce_order(
            FakeExchange(),
            row,
            "HYPE",
            {"szDecimals": 2},
            Decimal("64"),
            Decimal("-4.28"),
        )

        self.assertIsNotNone(order)
        self.assertEqual(order["side"], "buy")
        self.assertTrue(order["reduce_only"])
        self.assertEqual(order["plan"]["order_type"], {"limit": {"tif": "Ioc"}})
        self.assertTrue(order["plan"]["reduce_only"])

    def test_panic_reduce_small_position_remains_exchange_valid(self) -> None:
        class FakeExchange:
            def _slippage_price(self, coin, is_buy, slippage, reference_price):
                return reference_price

        position_size = Decimal("-0.07")
        order = build_grid_panic_reduce_order(
            FakeExchange(),
            {"base_buy_size": "0.07", "base_sell_size": "0.07", "sz_decimals": 2},
            "xyz:JPY",
            {"szDecimals": 2},
            Decimal("160"),
            position_size,
        )

        self.assertIsNotNone(order)
        self.assertEqual(order["side"], "buy")
        self.assertGreater(Decimal(order["plan"]["notional"]), Decimal("10"))
        self.assertLessEqual(Decimal(order["size"]), abs(position_size))

    def test_limit_chase_market_is_reduce_only_and_replacement_uses_two_gaps(self) -> None:
        class FakeExchange:
            def _slippage_price(self, coin, is_buy, slippage, reference_price):
                return Decimal(str(reference_price)) * (Decimal("1.001") if is_buy else Decimal("0.999"))

        row = {
            "gap_rate": "0.01",
            "base_buy_size": "0.20",
            "base_sell_size": "0.30",
            "slippage": "0.001",
            "sz_decimals": 2,
            "min_order_value": "10",
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}

        market = build_grid_limit_chase_market_order(
            FakeExchange(), row, "HYPE", asset, Decimal("100"), False
        )
        replacement = limit_chase_replacement_order_from_market(
            row, "HYPE", asset, Decimal("100"), False, Decimal("0.30")
        )

        self.assertIsNotNone(market)
        self.assertEqual(market["side"], "sell")
        self.assertEqual(market["size"], "0.6")
        self.assertTrue(market["reduce_only"])
        self.assertEqual(market["plan"]["order_type"], {"limit": {"tif": "Ioc"}})
        self.assertIsNotNone(replacement)
        self.assertEqual(replacement["side"], "buy")
        self.assertEqual(replacement["price"], "98")
        self.assertEqual(replacement["size"], "0.3")
        self.assertFalse(replacement["reduce_only"])
        self.assertTrue(replacement["replace_never_cancel"])
        self.assertTrue(replacement["limit_chase_replacement"])
        self.assertEqual(replacement["plan"]["order_type"], {"limit": {"tif": "Gtc"}})

    def test_birth_twins_split_fill_and_put_far_child_at_active_near_midpoint(self) -> None:
        row = {
            "gap_rate": "0.01",
            "base_buy_size": "0.3",
            "base_sell_size": "0.3",
            "min_order_value": "10",
            "levels": [
                {
                    "side": "sell",
                    "status": "active",
                    "oid": 9,
                    "price": "110",
                    "size": "0.3",
                }
            ],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        near = panic_reversal_order_from_reduce(
            row,
            "BTC",
            asset,
            Decimal("100"),
            True,
            Decimal("0.6"),
            Decimal("-4"),
            "abs",
        )

        twins = lifecycle_birth_twin_orders(
            row,
            asset,
            near,
            Decimal("100"),
            Decimal("0.6"),
        )

        self.assertEqual([order["birth_slot"] for order in twins], ["near", "far"])
        self.assertEqual([order["size"] for order in twins], ["0.3", "0.3"])
        self.assertEqual([order["price"] for order in twins], ["101", "105.5"])
        self.assertEqual(
            twins[1]["plan"]["birth_far_anchor_source"],
            "near_farthest_active_midpoint",
        )
        self.assertEqual(twins[1]["plan"]["birth_far_active_price"], Decimal("110"))

    def test_large_birth_splits_three_layers_at_farthest_active_thirds(self) -> None:
        row = {
            "gap_rate": "0.01",
            "base_buy_size": "0.3",
            "base_sell_size": "0.3",
            "min_order_value": "10",
            "levels": [
                {"side": "sell", "status": "active", "oid": 9, "price": "110", "size": "0.3"},
            ],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        near = panic_reversal_order_from_reduce(
            row, "BTC", asset, Decimal("100"), True, Decimal("1.05"), Decimal("-10"), "abs"
        )

        births = lifecycle_birth_twin_orders(row, asset, near, Decimal("100"), Decimal("1.05"))

        self.assertEqual([order["birth_slot"] for order in births], ["near", "far1", "far2"])
        self.assertEqual([order["size"] for order in births], ["0.35", "0.35", "0.35"])
        self.assertEqual([order["price"] for order in births], ["101", "104", "107"])
        self.assertEqual(
            [order["plan"].get("birth_far_fraction") for order in births[1:]],
            [Decimal("1") / Decimal("3"), Decimal("2") / Decimal("3")],
        )

    def test_larger_birth_keeps_increasing_layer_denominator(self) -> None:
        row = {
            "gap_rate": "0.01",
            "base_buy_size": "0.3",
            "base_sell_size": "0.3",
            "min_order_value": "10",
            "levels": [
                {"side": "sell", "status": "active", "oid": 9, "price": "110", "size": "0.3"},
            ],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        near = panic_reversal_order_from_reduce(
            row, "BTC", asset, Decimal("100"), True, Decimal("1.25"), Decimal("-10"), "abs"
        )

        births = lifecycle_birth_twin_orders(row, asset, near, Decimal("100"), Decimal("1.25"))

        self.assertEqual([order["birth_slot"] for order in births], ["near", "far1", "far2", "far3"])
        self.assertEqual([order["size"] for order in births], ["0.31", "0.31", "0.31", "0.32"])
        self.assertEqual([order["price"] for order in births], ["101", "103.25", "105.5", "107.75"])

    def test_large_birth_reduces_layer_count_instead_of_single_when_far_min_fails(self) -> None:
        row = {
            "gap_rate": "0.0002",
            "base_buy_size": "0.13",
            "base_sell_size": "0.13",
            "min_order_value": "20",
            "sz_decimals": 2,
            "levels": [
                {"side": "buy", "status": "active", "oid": 9, "price": "150", "size": "0.13"},
            ],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        near = {
            "side": "buy",
            "price": "159.39",
            "size": "0.52",
            "plan": {"limit_px": Decimal("159.39"), "size": Decimal("0.52")},
        }

        births = lifecycle_birth_twin_orders(row, asset, near, Decimal("159.45"), Decimal("0.52"))

        self.assertEqual([order["birth_slot"] for order in births], ["near", "far1", "far2"])
        self.assertEqual([order["size"] for order in births], ["0.17", "0.17", "0.18"])
        self.assertTrue(all(Decimal(order["size"]) * Decimal(order["price"]) >= 20 for order in births))

    def test_birth_twins_place_far_sell_inside_clear_spacing(self) -> None:
        row = {
            "gap_rate": "0.01",
            "base_buy_size": "0.3",
            "base_sell_size": "0.3",
            "min_order_value": "10",
            "levels": [
                {
                    "side": "sell",
                    "status": "active",
                    "oid": 9,
                    "price": "103",
                    "size": "0.3",
                }
            ],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        near = panic_reversal_order_from_reduce(
            row,
            "BTC",
            asset,
            Decimal("100"),
            True,
            Decimal("0.6"),
            Decimal("-4"),
            "abs",
        )

        twins = lifecycle_birth_twin_orders(row, asset, near, Decimal("100"), Decimal("0.6"))

        self.assertEqual([order["price"] for order in twins], ["101", "102"])
        self.assertFalse(lifecycle_active_price_too_close(row, "sell", Decimal(twins[1]["price"])))

    def test_birth_twins_place_far_buy_inside_clear_spacing(self) -> None:
        row = {
            "gap_rate": "0.01",
            "base_buy_size": "0.3",
            "base_sell_size": "0.3",
            "min_order_value": "10",
            "levels": [
                {
                    "side": "buy",
                    "status": "active",
                    "oid": 9,
                    "price": "97",
                    "size": "0.3",
                }
            ],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        near = panic_reversal_order_from_reduce(
            row,
            "BTC",
            asset,
            Decimal("100"),
            False,
            Decimal("0.6"),
            Decimal("4"),
            "abs",
        )

        twins = lifecycle_birth_twin_orders(row, asset, near, Decimal("100"), Decimal("0.6"))

        self.assertEqual([order["price"] for order in twins], ["99", "98"])
        self.assertFalse(lifecycle_active_price_too_close(row, "buy", Decimal(twins[1]["price"])))

    def test_dense_birth_keeps_all_layers_and_moves_near_and_far_outward(self) -> None:
        active_prices = [Decimal("158.68") - Decimal("0.05") * index for index in range(31)]
        row = {
            "gap_rate": "0.0002",
            "base_buy_size": "0.07",
            "base_sell_size": "0.07",
            "min_order_value": "10",
            "sz_decimals": 2,
            "levels": [
                {
                    "side": "buy",
                    "status": "active",
                    "oid": index + 1,
                    "price": str(price),
                    "size": "0.07",
                }
                for index, price in enumerate(active_prices)
            ],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        near = {
            "side": "buy",
            "price": "158.68",
            "size": "0.62",
            "plan": {"limit_px": Decimal("158.68"), "size": Decimal("0.62")},
        }

        births = lifecycle_birth_twin_orders(row, asset, near, Decimal("158.74"), Decimal("0.62"))

        self.assertEqual(
            [order["birth_slot"] for order in births],
            ["near", "far1", "far2", "far3", "far4", "far5", "far6", "far7"],
        )
        self.assertEqual([order["size"] for order in births], ["0.07"] * 7 + ["0.13"])
        self.assertEqual(sum(Decimal(order["size"]) for order in births), Decimal("0.62"))
        self.assertNotEqual(births[0]["price"], "158.68")
        self.assertGreater(births[0]["plan"]["birth_near_spacing_adjustments"], 0)
        for index, order in enumerate(births):
            price = Decimal(order["price"])
            self.assertFalse(lifecycle_active_price_too_close(row, "buy", price))
            for previous in births[:index]:
                previous_price = Decimal(previous["price"])
                self.assertGreater(
                    abs(price - previous_price) / previous_price,
                    Decimal(row["gap_rate"]) * Decimal("0.95"),
                )

    def test_limit_chase_double_size_can_be_capped_before_crossing_zero(self) -> None:
        class FakeExchange:
            def _slippage_price(self, coin, is_buy, slippage, reference_price):
                return Decimal(str(reference_price))

        market = build_grid_limit_chase_market_order(
            FakeExchange(),
            {
                "gap_rate": "0.01",
                "base_buy_size": "0.3",
                "base_sell_size": "0.3",
                "min_order_value": "10",
            },
            "BTC",
            {"szDecimals": 2, "maxLeverage": 20},
            Decimal("100"),
            True,
            max_size=Decimal("0.4"),
        )

        self.assertIsNotNone(market)
        self.assertEqual(market["size"], "0.4")

    def test_limit_chase_replacement_uses_spcx_fill_price_and_actual_gap(self) -> None:
        row = {
            "gap_rate": "0.0002449353399065905552672548002",
            "base_buy_size": "0.09",
            "base_sell_size": "0.09",
            "min_order_value": "10",
        }

        replacement = limit_chase_replacement_order_from_market(
            row,
            "xyz:SPCX",
            {"szDecimals": 2, "maxLeverage": 20},
            Decimal("127.96"),
            True,
            Decimal("0.09"),
        )

        self.assertIsNotNone(replacement)
        self.assertEqual(replacement["side"], "sell")
        self.assertEqual(replacement["price"], "128.03")
        self.assertEqual(replacement["plan"]["limit_chase_anchor_price"], Decimal("127.96"))
        self.assertEqual(replacement["plan"]["limit_chase_anchor_source"], "market_fill")

    def test_limit_chase_market_size_uses_buffered_min_notional_at_current_mid(self) -> None:
        class FakeExchange:
            def _slippage_price(self, coin, is_buy, slippage, reference_price):
                return Decimal("172.48")

        row = {
            "gap_rate": "0.01",
            "base_buy_size": "0.06",
            "base_sell_size": "0.06",
            "sz_decimals": 2,
            "min_order_value": "10",
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}

        market = build_grid_limit_chase_market_order(
            FakeExchange(), row, "xyz:SKHY", asset, Decimal("164.27"), True
        )
        replacement = limit_chase_replacement_order_from_market(
            row,
            "xyz:SKHY",
            asset,
            Decimal("164.27"),
            True,
            Decimal(str(market["size"])),
        )

        self.assertIsNotNone(market)
        self.assertEqual(market["size"], "0.14")
        self.assertGreaterEqual(market["plan"]["reference_notional"], Decimal("11"))
        self.assertEqual(market["plan"]["min_notional_buffer"], Decimal("11.00"))
        self.assertIsNotNone(replacement)
        self.assertEqual(replacement["size"], "0.14")

    def test_limit_chase_reduce_can_use_position_capped_size_below_buffer(self) -> None:
        class FakeExchange:
            def _slippage_price(self, coin, is_buy, slippage, reference_price):
                return Decimal(str(reference_price))

        row = {
            "gap_rate": "0.000229283623295875877017854087",
            "base_buy_size": "0.09",
            "base_sell_size": "0.09",
            "sz_decimals": 2,
            "min_order_value": "10",
        }

        market = build_grid_limit_chase_market_order(
            FakeExchange(),
            row,
            "xyz:SKHY",
            {"szDecimals": 2, "maxLeverage": 20},
            Decimal("136.26"),
            False,
            max_size=Decimal("0.08"),
            target_size=Decimal("0.08"),
        )

        self.assertIsNotNone(market)
        self.assertEqual(market["size"], "0.08")
        self.assertEqual(market["plan"]["min_notional_buffer"], Decimal("11.00"))
        self.assertEqual(market["plan"]["min_notional_floor"], Decimal("10"))
        self.assertGreaterEqual(market["plan"]["reference_notional"], Decimal("10"))


    def test_panic_reversal_after_short_reduce_is_far_sell_with_normal_gap(self) -> None:
        row = {
            "gap_rate": "0.01",
            "min_order_value": "10",
            "base_buy_size": "1",
            "base_sell_size": "1",
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}

        order = panic_reversal_order_from_reduce(
            row,
            "BTC",
            asset,
            Decimal("100"),
            True,
            Decimal("0.37"),
            Decimal("-4"),
            "abs",
        )

        self.assertIsNotNone(order)
        self.assertEqual(order["side"], "sell")
        self.assertEqual(order["price"], "101")
        self.assertEqual(order["size"], "0.37")
        self.assertFalse(order["reduce_only"])
        self.assertTrue(order["replacement_order"])
        self.assertTrue(order["panic_reversal_order"])
        self.assertTrue(order["replace_never_cancel"])
        self.assertEqual(order["plan"]["label"], "grid-panic-reversal")
        self.assertEqual(order["plan"]["grid_gap"], Decimal("0.01"))

    def test_panic_reversal_after_long_reduce_is_far_buy_with_normal_gap(self) -> None:
        row = {
            "gap_rate": "0.01",
            "min_order_value": "10",
            "base_buy_size": "1",
            "base_sell_size": "1",
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}

        order = panic_reversal_order_from_reduce(
            row,
            "BTC",
            asset,
            Decimal("100"),
            False,
            Decimal("0.43"),
            Decimal("4"),
            "abs",
        )

        self.assertIsNotNone(order)
        self.assertEqual(order["side"], "buy")
        self.assertEqual(order["price"], "99")
        self.assertEqual(order["size"], "0.43")
        self.assertFalse(order["reduce_only"])
        self.assertTrue(order["replacement_order"])
        self.assertTrue(order["panic_reversal_order"])
        self.assertTrue(order["replace_never_cancel"])
        self.assertEqual(order["plan"]["label"], "grid-panic-reversal")
        self.assertEqual(order["plan"]["grid_gap"], Decimal("0.01"))

    def test_panic_reversal_submit_ignores_occupied_prices_and_keeps_trigger_price(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.prices = []

            def order(self, coin, is_buy, size, limit_px, order_type, reduce_only=False):
                self.prices.append(Decimal(str(limit_px)))
                return {"status": "ok", "response": {"data": {"statuses": [{"resting": {"oid": 123}}]}}}

        row = {
            "gap_rate": "0.0005",
            "min_order_value": "10",
            "base_buy_size": "0.18",
            "base_sell_size": "0.18",
            "levels": [
                {"side": "buy", "status": "active", "oid": 1, "price": "65.11", "size": "0.18"},
                {"side": "buy", "status": "paused_replacement", "oid": None, "price": "65.08", "size": "0.18"},
            ],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        order = panic_reversal_order_from_reduce(
            row,
            "HYPE",
            asset,
            Decimal("65.2"),
            False,
            Decimal("0.18"),
            Decimal("4"),
            "abs",
        )
        self.assertIsNotNone(order)
        original_price = order["price"]
        exchange = FakeExchange()

        submitted = submit_grid_order_entry(
            exchange,
            "HYPE",
            order,
            123,
            row,
            asset,
            Decimal("4"),
            Decimal("260.8"),
            "abs",
            False,
            set(),
            retry_alo_reject=True,
            open_orders=[],
        )

        self.assertTrue(submitted)
        self.assertEqual(original_price, "65.167")
        self.assertEqual(order["price"], original_price)
        self.assertEqual(exchange.prices, [Decimal(original_price)])

    def test_panic_reversal_post_only_failure_retries_later_without_moving_price(self) -> None:
        class FakeExchange:
            def order(self, coin, is_buy, size, limit_px, order_type, reduce_only=False):
                return {
                    "status": "ok",
                    "response": {"data": {"statuses": [{"error": "Post only would immediately match"}]}},
                }

        row = {
            "gap_rate": "0.0005",
            "min_order_value": "10",
            "base_buy_size": "0.18",
            "base_sell_size": "0.18",
            "levels": [],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        order = panic_reversal_order_from_reduce(
            row,
            "HYPE",
            asset,
            Decimal("65.2"),
            False,
            Decimal("0.18"),
            Decimal("4"),
            "abs",
        )
        self.assertIsNotNone(order)
        original_price = order["price"]

        submitted = submit_grid_order_entry(
            FakeExchange(),
            "HYPE",
            order,
            123,
            row,
            asset,
            Decimal("4"),
            Decimal("260.8"),
            "abs",
            False,
            set(),
            retry_alo_reject=True,
            open_orders=[],
        )

        self.assertFalse(submitted)
        self.assertEqual(order["status"], "skipped_post_only")
        self.assertEqual(order["price"], original_price)
        self.assertTrue(order["panic_reversal_price_preserved"])

        next_order = replacement_order_from_fill(
            row,
            "HYPE",
            asset,
            Decimal(original_price),
            True,
            Decimal("4"),
            Decimal("260.8"),
            Decimal("500"),
            "abs",
        )
        self.assertIsNotNone(next_order)
        self.assertNotIn("replace_never_cancel", next_order)
        self.assertNotIn("panic_reversal_order", next_order)


    def test_missing_scan_keeps_exchange_open_oid_without_resubmitting(self) -> None:
        entry = {
            "side": "buy",
            "status": "active",
            "oid": 123,
            "price": "62.338",
            "size": "0.19",
            "is_buy": True,
            "reduce_only": False,
            "plan": {
                "coin": "HYPE",
                "is_buy": True,
                "size": Decimal("0.19"),
                "limit_px": Decimal("62.338"),
                "reduce_only": False,
            },
        }
        open_orders = []

        confirmed = mark_missing_order_confirmed_open(
            entry,
            123,
            456,
            {"status": "order", "order": {"status": "open"}},
            open_orders,
            "HYPE",
        )

        self.assertTrue(confirmed)
        self.assertEqual(entry["status"], "active")
        self.assertEqual(entry["confirmed_open_oid"], 123)
        self.assertEqual(entry["confirmed_open_at"], 456)
        self.assertEqual([order["oid"] for order in open_orders], [123])

    def test_panic_pair_cancels_gtc_when_ioc_fails(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.cancelled = []

            def bulk_orders(self, requests, grouping="na"):
                self.requests = requests
                return {
                    "status": "ok",
                    "response": {
                        "data": {
                            "statuses": [
                                {"error": "panic IOC rejected"},
                                {"resting": {"oid": 22}},
                            ]
                        }
                    },
                }

            def bulk_cancel(self, requests):
                self.cancelled.extend(requests)
                return {"status": "ok", "response": {"data": {"statuses": ["success"]}}}

        panic_order = {
            "side": "buy",
            "is_buy": True,
            "size": "1",
            "price": "101",
            "plan": {
                "coin": "BTC",
                "is_buy": True,
                "size": Decimal("1"),
                "limit_px": Decimal("101"),
                "order_type": {"limit": {"tif": "Ioc"}},
                "reduce_only": True,
            },
        }
        reversal = panic_reversal_order_from_reduce(
            {"gap_rate": "0.01", "min_order_value": "10", "base_buy_size": "1", "base_sell_size": "1"},
            "BTC",
            {"szDecimals": 2, "maxLeverage": 20},
            Decimal("100"),
            True,
            Decimal("1"),
            Decimal("-4"),
            "abs",
        )
        self.assertIsNotNone(reversal)
        exchange = FakeExchange()

        submitted, keep_reversal = submit_grid_panic_pair(
            exchange,
            "BTC",
            panic_order,
            reversal,
            123,
            {},
            {},
        )

        self.assertFalse(submitted)
        self.assertFalse(keep_reversal)
        self.assertEqual(exchange.requests[0]["order_type"], {"limit": {"tif": "Ioc"}})
        self.assertEqual(exchange.cancelled, [{"coin": "BTC", "oid": 22}])
        self.assertEqual(reversal["status"], "cancelled_panic_unbacked")
        self.assertNotIn("replace_never_cancel", reversal)


    def test_never_cancel_replacement_is_excluded_from_worker_cancellations(self) -> None:
        class FakeExchange:
            def bulk_cancel(self, requests):
                raise AssertionError("protected panic reversal must not be cancelled")

        protected = {
            "side": "sell",
            "is_buy": False,
            "status": "active",
            "oid": 99,
            "price": "120",
            "size": "1",
            "replacement_order": True,
            "panic_reversal_order": True,
            "replace_never_cancel": True,
        }
        row = {"levels": [protected]}

        self.assertEqual(cancel_grid_entries(FakeExchange(), "BTC", [protected], 123, "paused_roe"), 0)
        self.assertEqual(protected["status"], "active")

        roe_candidates, _allowed = grid_roe_pause_candidates(
            row,
            "sell",
            Decimal("-1"),
            16,
            Decimal("-0.50"),
        )
        self.assertEqual(roe_candidates, [])

        regular = [
            {
                "side": "sell",
                "is_buy": False,
                "status": "active",
                "oid": oid,
                "price": str(100 + oid),
                "size": "1",
            }
            for oid in range(1, 17)
        ]
        row["levels"] = regular + [protected]
        cap_candidates, _allowed = grid_active_cap_pause_candidates(row, "sell", 16)
        self.assertNotIn(protected, cap_candidates)
        self.assertEqual(len(cap_candidates), 1)

        first_paused = dict(protected, status="paused_replacement", oid=None, paused_at=1)
        second_paused = dict(protected, status="paused_replacement", oid=None, paused_at=2)
        paused_row = {
            "type": "grid",
            "target_orders_per_side": 16,
            "levels": [first_paused, second_paused],
        }
        prune_grid_levels(paused_row)
        self.assertEqual(paused_row["levels"], [first_paused, second_paused])



    def test_old_refresh_reduce_only_replacement_is_migrated_to_paused_replacement(self) -> None:
        entry = {
            "side": "buy",
            "status": "refresh_reduce_only",
            "oid": 123,
            "is_buy": True,
            "price": "64.214",
            "size": "0.16",
            "reduce_only": True,
            "replacement_order": True,
            "plan": {"reduce_only": True},
        }

        migrated = pause_refresh_reduce_only_replacement(entry, 10)

        self.assertTrue(migrated)
        self.assertEqual(entry["status"], "paused_replacement")
        self.assertIsNone(entry["oid"])
        self.assertEqual(entry["replacement_pause_reason"], "refresh_reduce_only")
        self.assertFalse(entry["reduce_only"])
        self.assertFalse(entry["plan"]["reduce_only"])

    def test_regular_refresh_reduce_only_is_not_migrated_to_replacement(self) -> None:
        entry = {
            "side": "buy",
            "status": "refresh_reduce_only",
            "oid": 123,
            "is_buy": True,
            "price": "64.214",
            "size": "0.16",
        }

        migrated = pause_refresh_reduce_only_replacement(entry, 10)

        self.assertFalse(migrated)
        self.assertEqual(entry["status"], "refresh_reduce_only")
        self.assertEqual(entry["oid"], 123)

    def test_paused_replacement_restore_recomputes_reduce_only_from_current_position(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.orders = []

            def order(self, coin, is_buy, size, limit_px, order_type, reduce_only=False):
                self.orders.append((coin, is_buy, Decimal(str(limit_px)), order_type, reduce_only))
                return {"status": "ok", "response": {"data": {"statuses": [{"resting": {"oid": 456}}]}}}

        row = {
            "gap_rate": "0.01",
            "min_order_value": "10",
            "base_buy_size": "1",
            "base_sell_size": "1",
            "levels": [],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        order = grid_order_entry(row, "BTC", asset, True, Decimal("100"), False)
        exchange = FakeExchange()

        submitted = submit_grid_order_entry(
            exchange,
            "BTC",
            order,
            1,
            row,
            asset,
            Decimal("-1"),
            Decimal("100"),
            "abs",
            True,
            set(),
        )

        self.assertTrue(submitted)
        self.assertTrue(order["reduce_only"])
        self.assertTrue(order["plan"]["reduce_only"])
        self.assertTrue(exchange.orders[0][4])

    def test_withdrawable_protected_paused_limit_submits_as_reduce_only_below_limit_floor(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.orders = []

            def order(self, coin, is_buy, size, limit_px, order_type, reduce_only=False):
                self.orders.append((coin, is_buy, Decimal(str(limit_px)), order_type, reduce_only))
                return {"status": "ok", "response": {"data": {"statuses": [{"resting": {"oid": 789}}]}}}

        row = {
            "position_limit_mode": "limit",
            "min_position_value": "150",
            "max_position_value": "500",
            "gap_rate": "0.01",
            "min_order_value": "10",
            "base_buy_size": "0.6",
            "base_sell_size": "0.6",
            "levels": [],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        order = grid_order_entry(row, "BTC", asset, False, Decimal("100"), False)
        order["status"] = "paused_limit"
        row["levels"].append(order)
        exchange = FakeExchange()

        submitted = submit_grid_order_entry(
            exchange,
            "BTC",
            order,
            1,
            row,
            asset,
            Decimal("1"),
            Decimal("200"),
            "limit",
            True,
            set(),
        )

        self.assertTrue(submitted)
        self.assertEqual(order["status"], "active")
        self.assertTrue(order["reduce_only"])
        self.assertTrue(order["plan"]["reduce_only"])
        self.assertTrue(exchange.orders[0][4])

    def test_grid_submit_adopts_matching_exchange_open_order(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.orders = []

            def order(self, coin, is_buy, size, limit_px, order_type, reduce_only=False):
                self.orders.append((coin, is_buy, size, limit_px, order_type, reduce_only))
                raise AssertionError("duplicate exchange order should not be submitted")

        row = {
            "gap_rate": "0.01",
            "min_order_value": "10",
            "base_buy_size": "1",
            "base_sell_size": "1",
            "levels": [],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        order = grid_order_entry(row, "BTC", asset, False, Decimal("101"), False)
        open_orders = [
            {
                "coin": "BTC",
                "side": "A",
                "limitPx": "101",
                "sz": "1",
                "oid": 789,
                "reduceOnly": False,
                "timestamp": 123000,
            }
        ]

        submitted = submit_grid_order_entry(
            FakeExchange(),
            "BTC",
            order,
            2,
            row,
            asset,
            Decimal("0"),
            Decimal("0"),
            "abs",
            False,
            set(),
            open_orders=open_orders,
        )

        self.assertTrue(submitted)
        self.assertEqual(order["status"], "active")
        self.assertEqual(order["oid"], 789)
        self.assertEqual(order["submitted_at"], 2)
        self.assertEqual(order["last_submit_status"]["adopted_open_order"]["oid"], 789)

    def test_grid_submit_does_not_adopt_oid_already_tracked_locally(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.orders = []

            def order(self, coin, is_buy, size, limit_px, order_type, reduce_only=False):
                self.orders.append((coin, is_buy, size, limit_px, order_type, reduce_only))
                return {"status": "ok", "response": {"data": {"statuses": [{"resting": {"oid": 790}}]}}}

        row = {
            "gap_rate": "0.01",
            "min_order_value": "10",
            "base_buy_size": "1",
            "base_sell_size": "1",
            "levels": [{"side": "sell", "status": "active", "oid": 789, "price": "101"}],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        order = grid_order_entry(row, "BTC", asset, False, Decimal("101"), False)
        open_orders = [
            {
                "coin": "BTC",
                "side": "A",
                "limitPx": "101",
                "sz": "1",
                "oid": 789,
                "reduceOnly": False,
            }
        ]
        exchange = FakeExchange()

        submitted = submit_grid_order_entry(
            exchange,
            "BTC",
            order,
            2,
            row,
            asset,
            Decimal("0"),
            Decimal("0"),
            "abs",
            False,
            set(),
            open_orders=open_orders,
        )

        self.assertTrue(submitted)
        self.assertEqual(order["oid"], 790)
        self.assertEqual(len(exchange.orders), 1)

    def test_add_risk_brake_cancels_nearest_same_side_after_two_open_fills(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.cancelled = []

            def bulk_cancel(self, requests):
                self.cancelled.extend(requests)
                return {"status": "ok", "response": {"data": {"statuses": ["success"] * len(requests)}}}

        row = {
            "levels": [
                {"side": "buy", "status": "active", "oid": 1, "price": "99", "size": "1", "is_buy": True},
                {"side": "buy", "status": "active", "oid": 2, "price": "98", "size": "1", "is_buy": True},
                {"side": "sell", "status": "active", "oid": 3, "price": "101", "size": "1", "is_buy": False},
                {"side": "buy", "status": "filled", "oid": 10, "is_buy": True, "fill": {"time": 1000, "dir": "Open Long", "oid": 10}},
                {"side": "buy", "status": "filled", "oid": 11, "is_buy": True, "fill": {"time": 2000, "dir": "Open Long", "oid": 11}},
            ]
        }

        cancelled = apply_grid_add_risk_brake(FakeExchange(), "BTC", row, row["levels"][-2:], Decimal("1"), 123)

        self.assertEqual(cancelled, 1)
        self.assertEqual(row["levels"][0]["status"], "brake_near_add_risk")
        self.assertEqual(row["levels"][1]["status"], "active")
        self.assertEqual(row["last_add_risk_brake_pair"], "10:11")
        self.assertEqual(row["add_risk_brakes"][-1]["cancelled_oid"], 1)

    def test_add_risk_brake_does_not_repeat_same_latest_pair(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.cancelled = []

            def bulk_cancel(self, requests):
                self.cancelled.extend(requests)
                return {"status": "ok", "response": {"data": {"statuses": ["success"] * len(requests)}}}

        row = {
            "last_add_risk_brake_pair": "10:11",
            "levels": [
                {"side": "buy", "status": "active", "oid": 1, "price": "99", "size": "1", "is_buy": True},
                {"side": "buy", "status": "filled", "oid": 10, "is_buy": True, "fill": {"time": 1000, "dir": "Open Long", "oid": 10}},
                {"side": "buy", "status": "filled", "oid": 11, "is_buy": True, "fill": {"time": 2000, "dir": "Open Long", "oid": 11}},
            ],
        }
        exchange = FakeExchange()

        cancelled = apply_grid_add_risk_brake(exchange, "BTC", row, row["levels"][-1:], Decimal("1"), 123)

        self.assertEqual(cancelled, 0)
        self.assertEqual(exchange.cancelled, [])
        self.assertEqual(row["levels"][0]["status"], "active")

    def test_add_risk_brake_resets_on_reducing_fill(self) -> None:
        class FakeExchange:
            def bulk_cancel(self, requests):
                raise AssertionError("should not cancel on interrupted streak")

        row = {
            "levels": [
                {"side": "buy", "status": "active", "oid": 1, "price": "99", "size": "1", "is_buy": True},
                {"side": "buy", "status": "filled", "oid": 10, "is_buy": True, "fill": {"time": 1000, "dir": "Open Long", "oid": 10}},
                {"side": "sell", "status": "filled", "oid": 11, "is_buy": False, "fill": {"time": 2000, "dir": "Close Long", "oid": 11}},
                {"side": "buy", "status": "filled", "oid": 12, "is_buy": True, "fill": {"time": 3000, "dir": "Open Long", "oid": 12}},
            ]
        }

        cancelled = apply_grid_add_risk_brake(FakeExchange(), "BTC", row, row["levels"][-1:], Decimal("1"), 123)

        self.assertEqual(cancelled, 0)
        self.assertEqual(row["levels"][0]["status"], "active")
        self.assertNotIn("last_add_risk_brake_pair", row)

    def test_add_risk_brake_cancel_failure_does_not_raise(self) -> None:
        class FakeExchange:
            def bulk_cancel(self, requests):
                return {"status": "err", "response": "order was already filled"}

        row = {
            "levels": [
                {"side": "buy", "status": "active", "oid": 1, "price": "99", "size": "1", "is_buy": True},
                {"side": "buy", "status": "active", "oid": 2, "price": "98", "size": "1", "is_buy": True},
                {"side": "buy", "status": "filled", "oid": 10, "is_buy": True, "fill": {"time": 1000, "dir": "Open Long", "oid": 10}},
                {"side": "buy", "status": "filled", "oid": 11, "is_buy": True, "fill": {"time": 2000, "dir": "Open Long", "oid": 11}},
            ]
        }

        cancelled = apply_grid_add_risk_brake(FakeExchange(), "BTC", row, row["levels"][-1:], Decimal("1"), 123)

        self.assertEqual(cancelled, 0)
        self.assertEqual(row["levels"][0]["status"], "active")
        self.assertEqual(row["levels"][0]["brake_cancel_failed_at"], 123)
        self.assertEqual(row["last_add_risk_brake_pair"], "10:11")
        self.assertEqual(row["add_risk_brakes"][-1]["status"], "cancel_failed")
        self.assertIn("order was already filled", row["add_risk_brakes"][-1]["error"])

    def test_add_risk_brake_state_prunes_old_pair_and_history(self) -> None:
        row = {
            "last_add_risk_brake_pair": "10:11",
            "last_add_risk_brake_at": 100,
            "add_risk_streak": {"side": "buy", "count": 1},
            "add_risk_brakes": [
                {"at": 100, "status": "cancelled"},
                {"at": 604900, "status": "cancelled"},
            ],
        }

        changed = prune_add_risk_brake_state(row, 604901)

        self.assertTrue(changed)
        self.assertNotIn("last_add_risk_brake_pair", row)
        self.assertNotIn("last_add_risk_brake_at", row)
        self.assertNotIn("add_risk_streak", row)
        self.assertEqual(row["add_risk_brakes"], [{"at": 604900, "status": "cancelled"}])

    def test_stale_recovery_skips_buy_that_would_cross_current_ask(self) -> None:
        entry = {
            "side": "buy",
            "status": "recovery_deferred",
            "oid": 123,
            "price": "61639",
            "limit_px": "61639",
        }

        skipped = skip_stale_grid_recovery(
            entry,
            123,
            1000,
            Decimal("60794.5"),
            Decimal("60794"),
            Decimal("60795"),
        )

        self.assertTrue(skipped)
        self.assertEqual(entry["status"], "skipped_stale_recovery")
        self.assertIsNone(entry["oid"])
        self.assertEqual(entry["stale_recovery_oid"], 123)
        self.assertEqual(entry["stale_recovery_price"], "61639")
        self.assertEqual(entry["stale_recovery_best_ask"], "60795")

    def test_stale_recovery_skips_sell_that_would_cross_current_bid(self) -> None:
        entry = {"side": "sell", "status": "recovery_deferred", "oid": 456, "price": "99"}

        skipped = skip_stale_grid_recovery(
            entry,
            456,
            1000,
            Decimal("100.5"),
            Decimal("100"),
            Decimal("101"),
        )

        self.assertTrue(skipped)
        self.assertEqual(entry["status"], "skipped_stale_recovery")
        self.assertIsNone(entry["oid"])
        self.assertEqual(entry["stale_recovery_best_bid"], "100")

    def test_stale_recovery_allows_resting_price(self) -> None:
        entry = {"side": "buy", "status": "recovery_deferred", "oid": 789, "price": "99"}

        skipped = skip_stale_grid_recovery(
            entry,
            789,
            1000,
            Decimal("100.5"),
            Decimal("100"),
            Decimal("101"),
        )

        self.assertFalse(skipped)
        self.assertEqual(entry["status"], "recovery_deferred")
        self.assertEqual(entry["oid"], 789)

    def test_paused_restore_deferred_when_price_would_cross_market(self) -> None:
        entry = {"side": "buy", "status": "paused_replacement", "oid": None, "price": "101"}

        deferred = defer_paused_grid_restore_if_crossing(
            entry,
            123,
            Decimal("100"),
            Decimal("99"),
            Decimal("100.5"),
        )

        self.assertTrue(deferred)
        self.assertEqual(entry["status"], "paused_replacement")
        self.assertEqual(entry["restore_deferred_reason"], "would_cross_market")
        self.assertEqual(entry["restore_deferred_price"], "101")
        self.assertEqual(entry["restore_deferred_best_ask"], "100.5")

    def test_paused_restore_not_deferred_when_price_would_rest(self) -> None:
        entry = {"side": "buy", "status": "paused_replacement", "oid": None, "price": "99"}

        deferred = defer_paused_grid_restore_if_crossing(
            entry,
            123,
            Decimal("100"),
            Decimal("99"),
            Decimal("100.5"),
        )

        self.assertFalse(deferred)
        self.assertNotIn("restore_deferred_reason", entry)

    def test_reduce_only_canceled_pauses_for_restore(self) -> None:
        entry = {
            "side": "buy",
            "status": "active",
            "oid": 123,
            "price": "99",
            "size": "1",
            "reduce_only": True,
        }

        pause_reduce_only_canceled_entry(entry, 123, 456)

        self.assertEqual(entry["status"], "paused_reduce_capacity")
        self.assertIsNone(entry["oid"])
        self.assertEqual(entry["reduce_only_canceled_oid"], 123)
        self.assertEqual(entry["reduce_only_canceled_at"], 456)
        self.assertEqual(entry["paused_at"], 456)
        self.assertNotIn("skipped_at", entry)

    def test_reduce_only_canceled_restore_submits_without_reduce_only(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.orders = []

            def order(self, coin, is_buy, size, limit_px, order_type, reduce_only=False):
                self.orders.append((coin, is_buy, Decimal(str(limit_px)), order_type, reduce_only))
                return {"status": "ok", "response": {"data": {"statuses": [{"resting": {"oid": 456}}]}}}

        row = {
            "gap_rate": "0.01",
            "min_order_value": "10",
            "base_buy_size": "1",
            "base_sell_size": "1",
            "levels": [],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        order = grid_order_entry(row, "BTC", asset, True, Decimal("99"), True)
        order["status"] = "paused_reduce_capacity"
        order["oid"] = None
        order["reduce_only_canceled_oid"] = 123
        exchange = FakeExchange()

        self.assertTrue(grid_reduce_only_canceled_restore_without_reduce_only(order))
        submitted = submit_grid_order_entry(
            exchange,
            "BTC",
            order,
            789,
            row,
            asset,
            Decimal("-1"),
            Decimal("100"),
            "abs",
            False,
            set(),
        )

        self.assertTrue(submitted)
        self.assertEqual(order["status"], "active")
        self.assertFalse(order["reduce_only"])
        self.assertFalse(order["plan"]["reduce_only"])
        self.assertFalse(exchange.orders[0][4])
        self.assertEqual(order["reduce_only_canceled_restore_without_reduce_only_at"], 789)

    def test_reduce_only_canceled_restore_margin_reject_does_not_retry_reduce_only(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.orders = []

            def order(self, coin, is_buy, size, limit_px, order_type, reduce_only=False):
                self.orders.append((coin, is_buy, Decimal(str(limit_px)), order_type, reduce_only))
                return {"status": "ok", "response": {"data": {"statuses": [{"error": "Insufficient margin"}]}}}

        row = {
            "gap_rate": "0.01",
            "min_order_value": "10",
            "base_buy_size": "1",
            "base_sell_size": "1",
            "levels": [],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        order = grid_order_entry(row, "BTC", asset, True, Decimal("99"), True)
        order["status"] = "paused_reduce_capacity"
        order["oid"] = None
        order["reduce_only_canceled_oid"] = 123
        exchange = FakeExchange()

        submitted = submit_grid_order_entry(
            exchange,
            "BTC",
            order,
            789,
            row,
            asset,
            Decimal("-1"),
            Decimal("100"),
            "abs",
            False,
            set(),
        )

        self.assertFalse(submitted)
        self.assertEqual(len(exchange.orders), 1)
        self.assertFalse(exchange.orders[0][4])
        self.assertEqual(order["status"], "paused_margin")
        self.assertFalse(order["reduce_only"])
        self.assertFalse(order["plan"]["reduce_only"])

    def test_unknown_oid_recovery_skips_old_missing_order(self) -> None:
        entry = {
            "side": "buy",
            "status": "recovery_deferred",
            "oid": 123,
            "price": "99",
            "submitted_at": 1000,
        }

        skipped = skip_unknown_oid_grid_recovery(entry, 123, 1000 + 31 * 60, {"status": "unknownOid"})

        self.assertTrue(skipped)
        self.assertEqual(entry["status"], "skipped_unknown_oid")
        self.assertIsNone(entry["oid"])
        self.assertEqual(entry["unknown_oid"], 123)
        self.assertEqual(entry["unknown_oid_age_seconds"], 31 * 60)

    def test_unknown_oid_recovery_allows_fresh_missing_order(self) -> None:
        entry = {
            "side": "buy",
            "status": "recovery_deferred",
            "oid": 123,
            "price": "99",
            "submitted_at": 1000,
        }

        skipped = skip_unknown_oid_grid_recovery(entry, 123, 1000 + 5 * 60, {"status": "unknownOid"})

        self.assertFalse(skipped)
        self.assertEqual(entry["status"], "recovery_deferred")
        self.assertEqual(entry["oid"], 123)

    def test_unknown_oid_recovery_ignores_known_exchange_status(self) -> None:
        entry = {
            "side": "buy",
            "status": "recovery_deferred",
            "oid": 123,
            "price": "99",
            "submitted_at": 1000,
        }

        skipped = skip_unknown_oid_grid_recovery(
            entry,
            123,
            1000 + 31 * 60,
            {"order": {"status": "open"}},
        )

        self.assertFalse(skipped)
        self.assertEqual(entry["status"], "recovery_deferred")
        self.assertEqual(entry["oid"], 123)

    def test_roe_allowed_linearly_compresses_add_risk_active_count(self) -> None:
        self.assertEqual(grid_roe_add_risk_allowed(10, None), 10)
        self.assertEqual(grid_roe_add_risk_allowed(10, Decimal("-0.10")), 10)
        self.assertEqual(grid_roe_add_risk_allowed(10, Decimal("-0.25")), 5)
        self.assertEqual(grid_roe_add_risk_allowed(10, Decimal("-0.399")), 1)
        self.assertEqual(grid_roe_add_risk_allowed(10, Decimal("-0.40")), 1)
        self.assertEqual(grid_roe_add_risk_allowed(10, Decimal("-0.80")), 1)

    def test_roe_controls_require_position_value_strictly_above_one_hundred(self) -> None:
        roe = Decimal("-0.50")

        self.assertIsNone(grid_roe_for_position_value(Decimal("99.99"), roe))
        self.assertIsNone(grid_roe_for_position_value(Decimal("100"), roe))
        self.assertIsNone(grid_roe_for_position_value(Decimal("-100"), roe))
        self.assertEqual(grid_roe_for_position_value(Decimal("100.01"), roe), roe)
        self.assertEqual(grid_roe_for_position_value(Decimal("-100.01"), roe), roe)

    def test_roe_pause_candidates_limit_only_add_risk_side(self) -> None:
        row = {
            "levels": [
                {
                    "side": "buy",
                    "status": "active",
                    "oid": oid,
                    "is_buy": True,
                    "price": str(price),
                    "size": "1",
                }
                for oid, price in enumerate(range(100, 90, -1), start=1)
            ]
        }

        buy_candidates, buy_allowed = grid_roe_pause_candidates(row, "buy", Decimal("2"), 10, Decimal("-0.25"))
        sell_candidates, sell_allowed = grid_roe_pause_candidates(row, "sell", Decimal("2"), 10, Decimal("-0.25"))

        self.assertEqual(buy_allowed, 5)
        self.assertEqual(len(buy_candidates), 5)
        self.assertEqual(sell_allowed, 10)
        self.assertEqual(sell_candidates, [])

    def test_roe_pause_candidates_do_not_pause_without_compressed_roe(self) -> None:
        row = {
            "levels": [
                {
                    "side": "buy",
                    "status": "active",
                    "oid": oid,
                    "is_buy": True,
                    "price": str(price),
                    "size": "1",
                }
                for oid, price in enumerate(range(100, 88, -1), start=1)
            ]
        }

        without_value_candidates, without_value_allowed = grid_roe_pause_candidates(
            row, "buy", Decimal("2"), 10, None
        )
        positive_candidates, positive_allowed = grid_roe_pause_candidates(
            row, "buy", Decimal("2"), 10, Decimal("0.15")
        )

        self.assertEqual(without_value_candidates, [])
        self.assertEqual(without_value_allowed, 10)
        self.assertEqual(positive_candidates, [])
        self.assertEqual(positive_allowed, 10)

    def test_roe_restore_respects_stop_and_nearest_first_order(self) -> None:
        row = {
            "levels": [
                {"side": "buy", "status": "active", "oid": 1, "is_buy": True, "price": "100", "size": "1"},
                {"side": "buy", "status": GRID_ROE_PAUSE_STATUS, "is_buy": True, "price": "99", "size": "1"},
            ]
        }

        paused = row["levels"][1]
        open_slot_row = {
            "levels": [
                {"side": "buy", "status": GRID_ROE_PAUSE_STATUS, "is_buy": True, "price": "99", "size": "1"},
            ]
        }

        self.assertFalse(grid_roe_restore_allowed(row, paused, "buy", Decimal("2"), 10, Decimal("-0.40")))
        self.assertFalse(grid_roe_restore_allowed(row, paused, "buy", Decimal("2"), 10, Decimal("-0.37")))
        self.assertTrue(grid_roe_restore_allowed(open_slot_row, open_slot_row["levels"][0], "buy", Decimal("2"), 10, Decimal("-0.37")))

    def test_latest_replacement_bypasses_target_side_cap_when_roe_is_not_compressed(self) -> None:
        row = {
            "levels": [
                {
                    "side": "buy",
                    "status": "active",
                    "oid": oid,
                    "is_buy": True,
                    "price": str(price),
                    "size": "1",
                }
                for oid, price in enumerate(range(100, 90, -1), start=1)
            ]
        }
        replacement = {"side": "buy", "is_buy": True, "price": "90", "size": "1", "replacement_order": True}

        self.assertFalse(grid_roe_restore_allowed(row, replacement, "buy", Decimal("2"), 10, Decimal("0.15")))
        self.assertTrue(
            grid_latest_replacement_roe_allowed(row, replacement, "buy", Decimal("2"), 10, Decimal("0.15"))
        )
        self.assertTrue(
            grid_latest_replacement_roe_allowed(row, replacement, "buy", Decimal("2"), 10, Decimal("-0.10"))
        )
        self.assertFalse(
            grid_latest_replacement_roe_allowed(row, replacement, "buy", Decimal("2"), 10, Decimal("-0.25"))
        )

    def test_limit_survival_allows_only_one_blocked_order_per_empty_side(self) -> None:
        row = {"levels": []}
        first = {"side": "buy", "is_buy": True, "status": "pending", "price": "100", "size": "1"}

        self.assertTrue(
            grid_order_allowed_by_max_or_survival(
                row,
                first,
                "buy",
                Decimal("1"),
                Decimal("50"),
                Decimal("10"),
                Decimal("50"),
                "limit",
                Decimal("-50"),
            )
        )
        self.assertTrue(first["limit_survival_slot"])
        first.update({"status": "active", "oid": 1})
        row["levels"].append(first)
        self.assertFalse(grid_survival_slot_available(row, "buy"))

        second = {"side": "buy", "is_buy": True, "status": "pending", "price": "99", "size": "1"}
        self.assertFalse(
            grid_order_allowed_by_max_or_survival(
                row,
                second,
                "buy",
                Decimal("1"),
                Decimal("50"),
                Decimal("10"),
                Decimal("50"),
                "limit",
                Decimal("-50"),
            )
        )

    def test_next_round_margin_review_pauses_only_bypassed_order_outside_survival_slot(self) -> None:
        closest = {
            "side": "buy", "is_buy": True, "status": "active", "oid": 1, "price": "100", "size": "1"
        }
        bypassed = {
            "side": "buy",
            "is_buy": True,
            "status": "active",
            "oid": 2,
            "price": "90",
            "size": "1",
            "replacement_order": True,
            "immediate_control_bypass_at": 7,
        }
        row = {"levels": [closest, bypassed]}

        self.assertEqual(
            grid_bypassed_replacement_margin_pause_candidates(row, Decimal("1"), True, 8),
            [bypassed],
        )

        bypassed["price"] = "110"
        self.assertEqual(
            grid_bypassed_replacement_margin_pause_candidates(row, Decimal("1"), True, 8),
            [],
        )
        self.assertNotIn("immediate_control_bypass_at", bypassed)

        bypassed["immediate_control_bypass_at"] = 8
        self.assertEqual(
            grid_bypassed_replacement_margin_pause_candidates(row, Decimal("1"), True, 8),
            [],
        )
        self.assertEqual(
            grid_bypassed_replacement_margin_pause_candidates(row, Decimal("1"), True, 9),
            [],
        )

    def test_legacy_margin_gap_multiplier_no_longer_changes_topup_spacing(self) -> None:
        row = {
            "gap_rate": "0.01",
            "min_order_value": "1",
            "sz_decimals": 3,
            "base_buy_size": "0.100",
            "base_sell_size": "0.100",
            "topup_buy_size": "0.100",
            "topup_sell_size": "0.100",
            "topup_buy_gap": "0.01",
            "topup_sell_gap": "0.01",
            "margin_gap_multiplier": "2",
            "levels": [
                {
                    "side": "buy",
                    "status": "active",
                    "oid": 1,
                    "is_buy": True,
                    "price": "89",
                    "size": "0.100",
                },
                {
                    "side": "sell",
                    "status": "active",
                    "oid": 2,
                    "is_buy": False,
                    "price": "110",
                    "size": "0.100",
                },
            ],
        }
        asset = {"szDecimals": 3}

        add_risk_topup = next_depth_order(
            row,
            "BTC",
            asset,
            "buy",
            Decimal("100"),
            Decimal("1"),
            Decimal("100"),
            Decimal("250"),
            "abs",
        )
        self.assertIsNotNone(add_risk_topup)
        self.assertEqual(add_risk_topup["price"], "88.11")
        self.assertEqual(add_risk_topup["plan"]["grid_gap"], Decimal("0.01"))

        reduce_risk_topup = next_depth_order(
            row,
            "BTC",
            asset,
            "sell",
            Decimal("100"),
            Decimal("1"),
            Decimal("100"),
            Decimal("250"),
            "abs",
        )
        self.assertIsNotNone(reduce_risk_topup)
        self.assertEqual(reduce_risk_topup["price"], "111.1")
        self.assertEqual(reduce_risk_topup["plan"]["grid_gap"], Decimal("0.01"))

    def test_far_topup_skips_when_avg_gap_would_make_buy_price_nonpositive(self) -> None:
        row = {
            "gap_rate": "0.0002",
            "min_order_value": "20",
            "sz_decimals": 2,
            "base_buy_size": "0.13",
            "topup_buy_size": "0.13",
            "topup_buy_gap": "200000",
            "levels": [
                {
                    "side": "buy",
                    "status": "active",
                    "oid": 1,
                    "is_buy": True,
                    "price": "161.96",
                    "size": "0.13",
                }
            ],
        }

        self.assertIsNone(
            next_depth_order(
                row,
                "xyz:JPY",
                {"szDecimals": 2},
                "buy",
                Decimal("162.47"),
                Decimal("-0.01"),
                Decimal("1.63"),
                Decimal("50"),
                "limit",
            )
        )

    def test_risk_density_pauses_farthest_add_risk_orders(self) -> None:
        row = {
            "gap_rate": "0.01",
            "avg_multiplier": "2",
            "avg_favored_side": "sell",
            "levels": [
                {
                    "side": "buy",
                    "status": "active",
                    "oid": oid,
                    "is_buy": True,
                    "price": str(100 - oid),
                    "size": "1",
                }
                for oid in range(20)
            ],
        }

        candidates, allowed, multiplier = grid_risk_density_pause_candidates(
            row,
            "buy",
            Decimal("1"),
            10,
            Decimal("1"),
        )

        self.assertEqual(allowed, 5)
        self.assertEqual(multiplier, Decimal("2"))
        paused_oids = [entry["oid"] for entry in candidates]
        self.assertEqual(paused_oids, list(range(5, 20)))

    def test_active_cap_pauses_farthest_orders_beyond_sixteen_active_orders(self) -> None:
        row = {
            "levels": [
                {
                    "side": "sell",
                    "status": "active",
                    "oid": oid,
                    "is_buy": False,
                    "price": str(100 + oid),
                    "size": "1",
                }
                for oid in range(40)
            ],
        }

        candidates, allowed = grid_active_cap_pause_candidates(row, "sell")

        self.assertEqual(allowed, 16)
        self.assertEqual(
            [entry["oid"] for entry in candidates],
            list(range(16, 40)),
        )

    def test_active_cap_keeps_replacement_before_regular_orders(self) -> None:
        row = {
            "levels": [
                {
                    "side": "sell",
                    "status": "active",
                    "oid": oid,
                    "is_buy": False,
                    "price": str(100 + oid),
                    "size": "1",
                }
                for oid in range(16)
            ]
        }
        row["levels"].append(
            {
                "side": "sell",
                "status": "active",
                "oid": 999,
                "is_buy": False,
                "price": "200",
                "size": "1",
                "replacement_order": True,
            }
        )

        candidates, allowed = grid_active_cap_pause_candidates(row, "sell")

        self.assertEqual(allowed, 16)
        self.assertNotIn(999, [entry["oid"] for entry in candidates])
        self.assertEqual(len(candidates), 1)

    def test_risk_density_restore_chooses_nearest_paused_order(self) -> None:
        row = {
            "gap_rate": "0.01",
            "avg_multiplier": "2",
            "avg_favored_side": "sell",
            "levels": [
                {
                    "side": "buy",
                    "status": "active" if oid in {0, 1, 3} else "paused_risk_density",
                    "oid": oid if oid in {0, 1, 3} else None,
                    "is_buy": True,
                    "price": str(100 - oid),
                    "size": "1",
                }
                for oid in range(20)
            ],
        }
        should_restore = row["levels"][2]
        should_wait = row["levels"][8]

        self.assertFalse(
            grid_risk_density_restore_allowed(row, should_wait, "buy", Decimal("1"), 10, Decimal("1"))
        )
        self.assertTrue(
            grid_risk_density_restore_allowed(row, should_restore, "buy", Decimal("1"), 10, Decimal("1"))
        )

    def test_active_cap_restore_chooses_nearest_paused_order(self) -> None:
        keep_active = {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 11, 14, 18, 23, 30}
        row = {
            "levels": [
                {
                    "side": "sell",
                    "status": "active" if oid in keep_active else "paused_active_cap",
                    "oid": oid if oid in keep_active else None,
                    "is_buy": False,
                    "price": str(100 + oid),
                    "size": "1",
                }
                for oid in range(40)
            ],
        }
        should_restore = row["levels"][10]
        should_wait = row["levels"][39]

        self.assertFalse(grid_active_cap_restore_allowed(row, should_wait, "sell"))
        self.assertTrue(grid_active_cap_restore_allowed(row, should_restore, "sell"))

        should_wait["near_far_rebalance_target_at"] = 123
        self.assertTrue(grid_active_cap_restore_allowed(row, should_wait, "sell"))

    def test_replacement_waits_until_active_side_is_at_most_32(self) -> None:
        row = {
            "levels": [
                {
                    "side": "sell",
                    "status": "active",
                    "oid": oid,
                    "is_buy": False,
                    "price": str(100 + oid),
                    "size": "1",
                }
                for oid in range(33)
            ]
        }

        self.assertFalse(replacement_active_cap_submit_allowed(row, "sell"))
        row["levels"].pop()
        self.assertTrue(replacement_active_cap_submit_allowed(row, "sell"))

    def test_missing_recovery_requires_fewer_than_sixteen_active_orders(self) -> None:
        row = {
            "levels": [
                {
                    "side": "sell",
                    "status": "active",
                    "oid": oid,
                    "is_buy": False,
                    "price": str(100 + oid),
                    "size": "1",
                }
                for oid in range(16)
            ]
        }

        self.assertFalse(grid_missing_recovery_allowed(row, "sell", set(range(16))))
        self.assertTrue(grid_missing_recovery_allowed(row, "sell", set(range(15))))
        row["levels"].pop()
        self.assertTrue(grid_missing_recovery_allowed(row, "sell", set(range(15))))

    def test_pending_cancel_rate_uses_special_one_and_deficit_floor(self) -> None:
        self.assertIsNone(pending_cancel_rate(0))
        self.assertEqual(pending_cancel_rate(1), Decimal("0.20"))
        self.assertEqual(pending_cancel_rate(100), Decimal("0.02"))
        self.assertEqual(pending_cancel_rate(1000000), Decimal("0.01"))

    def test_pending_cancel_overflow_selects_farthest_live_orders_above_thirty_two(self) -> None:
        row = {
            "levels": [
                {
                    "side": "sell",
                    "status": GRID_PENDING_CANCEL_STATUS if oid >= 30 else "active",
                    "oid": oid,
                    "price": str(100 + oid),
                    "size": "1",
                }
                for oid in range(35)
            ]
        }

        candidates = pending_cancel_overflow_candidates(row, set(range(35)))

        self.assertEqual([entry["oid"] for entry in candidates], [34, 33, 32])
        self.assertEqual(pending_cancel_overflow_candidates(row, set(range(32))), [])

    def test_far_cancel_becomes_pending_without_exchange_request(self) -> None:
        row = {"coin": "BTC", "levels": []}
        entry = {
            "side": "sell",
            "status": "active",
            "oid": 123,
            "price": "120",
            "size": "1",
        }
        row["levels"].append(entry)
        cache = {"action_limit_deficit": 100}

        immediate, deferred = prepare_grid_cancel_entries(
            row, [entry], 10, "paused_limit", Decimal("100"), cache
        )

        self.assertEqual(immediate, [])
        self.assertEqual(deferred, 1)
        self.assertEqual(entry["status"], GRID_PENDING_CANCEL_STATUS)
        self.assertEqual(entry["pending_cancel_reason"], "paused_limit")

    def test_pending_cancel_restores_locally_when_price_returns(self) -> None:
        row = {
            "coin": "BTC",
            "levels": [
                {
                    "side": "sell",
                    "status": GRID_PENDING_CANCEL_STATUS,
                    "oid": 123,
                    "price": "101",
                    "size": "1",
                    "pending_cancel_reason": "paused_limit",
                    "pending_cancel_at": 1,
                }
            ],
        }

        restored = restore_pending_cancel_entries(row, Decimal("100"), {"action_limit_deficit": 100}, 10)

        self.assertEqual(restored, 1)
        self.assertEqual(row["levels"][0]["status"], "active")
        self.assertNotIn("pending_cancel_reason", row["levels"][0])

    def test_pending_cancel_confirmed_cancelled_becomes_history(self) -> None:
        entry = {
            "side": "sell",
            "status": GRID_PENDING_CANCEL_STATUS,
            "oid": 123,
            "price": "120",
            "pending_cancel_reason": "paused_limit",
            "pending_cancel_at": 1,
        }

        changed = mark_pending_cancel_confirmed_cancelled(
            entry,
            123,
            10,
            {"order": {"status": "canceled"}},
        )

        self.assertTrue(changed)
        self.assertEqual(entry["status"], "cancelled")
        self.assertIsNone(entry["oid"])
        self.assertEqual(entry["cancelled_oid"], 123)
        self.assertEqual(entry["exchange_cancel_status"], "canceled")
        self.assertNotIn("pending_cancel_reason", entry)

    def test_pending_cancel_does_not_treat_filled_or_unknown_as_cancelled(self) -> None:
        self.assertTrue(grid_order_status_is_cancelled({"status": "reduceOnlyCanceled"}))
        self.assertTrue(grid_order_status_is_cancelled({"status": "scheduledCancel"}))
        self.assertFalse(grid_order_status_is_cancelled({"status": "filled"}))
        self.assertFalse(grid_order_status_is_cancelled({"status": "unknownOid"}))

        entry = {"status": GRID_PENDING_CANCEL_STATUS, "oid": 123}
        self.assertFalse(mark_pending_cancel_confirmed_cancelled(entry, 123, 10, {"status": "filled"}))
        self.assertEqual(entry["status"], GRID_PENDING_CANCEL_STATUS)

    def test_replacement_rebalance_restores_nearest_and_pauses_farthest(self) -> None:
        row = {
            "levels": [
                {
                    "side": "buy",
                    "status": "paused_replacement",
                    "oid": None,
                    "is_buy": True,
                    "price": price,
                    "size": "1",
                    "replacement_order": True,
                }
                for price in ("106", "105", "101")
            ]
            + [
                {
                    "side": "buy",
                    "status": "active",
                    "oid": oid,
                    "is_buy": True,
                    "price": price,
                    "size": "1",
                    "replacement_order": True,
                }
                for oid, price in ((1, "104"), (2, "103"), (3, "102"))
            ]
        }

        pause_entry, restore_entry = grid_replacement_rebalance_pair(
            row,
            "buy",
            Decimal("0"),
            Decimal("0"),
            Decimal("400"),
            "abs",
        )

        self.assertEqual(pause_entry["price"], "102")
        self.assertEqual(restore_entry["price"], "106")

    def test_near_far_rebalance_treats_regular_paused_orders_like_replacements(self) -> None:
        row = {
            "levels": [
                {
                    "side": "buy",
                    "status": "paused_action_limit",
                    "oid": None,
                    "is_buy": True,
                    "price": price,
                    "size": "1",
                }
                for price in ("106", "105", "101")
            ]
            + [
                {
                    "side": "buy",
                    "status": "active",
                    "oid": oid,
                    "is_buy": True,
                    "price": price,
                    "size": "1",
                }
                for oid, price in ((1, "104"), (2, "103"), (3, "102"))
            ]
        }

        pause_entry, restore_entry = grid_near_far_rebalance_pair(
            row,
            "buy",
            Decimal("0"),
            Decimal("0"),
            Decimal("400"),
            "abs",
        )

        self.assertEqual(pause_entry["price"], "102")
        self.assertEqual(restore_entry["price"], "106")

    def test_near_far_rebalance_never_skips_closest_paused(self) -> None:
        row = {
            "levels": [
                {
                    "side": "buy",
                    "status": "active",
                    "oid": oid,
                    "is_buy": True,
                    "price": price,
                    "size": "1",
                }
                for oid, price in ((1, "106"), (2, "105"), (3, "103"))
            ]
            + [
                {
                    "side": "buy",
                    "status": "paused_action_limit",
                    "oid": None,
                    "is_buy": True,
                    "price": price,
                    "size": "1",
                }
                for price in ("104", "102", "101")
            ],
        }

        pause_entry, restore_entry = grid_near_far_rebalance_pair(
            row,
            "buy",
            Decimal("0"),
            Decimal("0"),
            Decimal("400"),
            "abs",
        )

        self.assertEqual(pause_entry["price"], "103")
        self.assertEqual(restore_entry["price"], "104")

    def test_near_far_rebalance_cancels_farthest_active(self) -> None:
        row = {
            "levels": [
                {
                    "side": "buy",
                    "status": "active",
                    "oid": oid,
                    "is_buy": True,
                    "price": price,
                    "size": "1",
                }
                for oid, price in ((1, "106"), (2, "103"), (3, "101"))
            ]
            + [
                {
                    "side": "buy",
                    "status": "paused_action_limit",
                    "oid": None,
                    "is_buy": True,
                    "price": price,
                    "size": "1",
                }
                for price in ("105", "104", "102")
            ],
        }

        pause_entry, restore_entry = grid_near_far_rebalance_pair(
            row,
            "buy",
            Decimal("0"),
            Decimal("0"),
            Decimal("400"),
            "abs",
        )

        self.assertEqual(pause_entry["price"], "101")
        self.assertEqual(restore_entry["price"], "105")

    def test_near_far_restore_target_still_respects_risk_slot_count(self) -> None:
        paused = {
            "side": "buy",
            "status": "paused_risk_density",
            "oid": None,
            "is_buy": True,
            "price": "99",
            "size": "1",
            "near_far_rebalance_target_at": 123,
        }
        row = {
            "avg_multiplier": "2",
            "avg_favored_side": "sell",
            "levels": [
                {
                    "side": "buy",
                    "status": "active",
                    "oid": oid,
                    "is_buy": True,
                    "price": str(99 - oid),
                    "size": "1",
                }
                for oid in range(1, 9)
            ]
            + [paused],
        }

        self.assertFalse(grid_risk_density_restore_allowed(row, paused, "buy", Decimal("1"), 16, Decimal("1")))
        row["levels"][0]["status"] = "paused_action_limit"
        row["levels"][0]["oid"] = None
        self.assertTrue(grid_risk_density_restore_allowed(row, paused, "buy", Decimal("1"), 16, Decimal("1")))

    def test_near_far_swap_can_improve_spacing_above_risk_density_cap(self) -> None:
        self.assertTrue(grid_near_far_add_risk_allowed(16, 16, 12))
        self.assertTrue(grid_near_far_add_risk_allowed(16, 15, 12))

    def test_near_far_swap_cannot_increase_add_risk_above_density_cap(self) -> None:
        self.assertFalse(grid_near_far_add_risk_allowed(16, 17, 12))
        self.assertFalse(grid_near_far_add_risk_allowed(12, 13, 12))
        self.assertTrue(grid_near_far_add_risk_allowed(11, 12, 12))

    def test_prune_keeps_regular_near_far_restore_target(self) -> None:
        target = {
            "side": "buy",
            "status": "paused_action_limit",
            "oid": None,
            "price": "106",
            "size": "1",
            "near_far_rebalance_target_at": 123,
        }
        newer_history = {
            "side": "buy",
            "status": "paused_action_limit",
            "oid": None,
            "price": "105",
            "size": "1",
            "paused_at": 122,
        }
        row = {
            "type": "grid",
            "target_orders_per_side": 3,
            "levels": [
                {"side": "buy", "status": "active", "oid": 1, "price": "104", "size": "1"},
                {"side": "buy", "status": "active", "oid": 2, "price": "103", "size": "1"},
                newer_history,
                target,
            ],
        }

        self.assertTrue(prune_grid_levels(row))
        self.assertIn(target, row["levels"])
        self.assertNotIn(newer_history, row["levels"])

    def test_side_cap_clear_removes_paused_before_active(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.cancelled = []

            def bulk_cancel(self, requests):
                self.cancelled.extend(requests)
                return {"status": "ok", "response": {"data": {"statuses": ["success"] * len(requests)}}}

        row = {
            "levels": [
                {"side": "buy", "status": "active", "oid": oid, "price": str(100 - oid), "size": "1"}
                for oid in range(1024)
            ]
        }
        row["levels"].append({"side": "buy", "status": "paused_risk_density", "oid": None, "price": "1", "size": "1"})
        exchange = FakeExchange()

        cleared = clear_grid_side_cap_entries(exchange, "BTC", row, 123)

        self.assertEqual(cleared, 1)
        self.assertEqual(len([entry for entry in row["levels"] if entry["side"] == "buy"]), 1024)
        self.assertEqual(exchange.cancelled, [])
        self.assertNotIn("paused_risk_density", {entry["status"] for entry in row["levels"]})

    def test_side_cap_clear_cancels_active_overflow(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.cancelled = []

            def bulk_cancel(self, requests):
                self.cancelled.extend(requests)
                return {"status": "ok", "response": {"data": {"statuses": ["success"] * len(requests)}}}

        row = {
            "levels": [
                {
                    "side": "sell",
                    "status": "active",
                    "oid": oid,
                    "price": str(100 + oid),
                    "size": "1",
                    "submitted_at": oid,
                }
                for oid in range(1025)
            ]
        }
        exchange = FakeExchange()

        cleared = clear_grid_side_cap_entries(exchange, "BTC", row, 123)

        self.assertEqual(cleared, 1)
        self.assertEqual(exchange.cancelled, [{"coin": "BTC", "oid": 0}])
        self.assertEqual(len([entry for entry in row["levels"] if entry["side"] == "sell"]), 1024)
        self.assertNotIn(0, {entry["oid"] for entry in row["levels"]})

    def test_side_cap_clear_ignores_history_records(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.cancelled = []

            def bulk_cancel(self, requests):
                self.cancelled.extend(requests)
                return {"status": "ok", "response": {"data": {"statuses": ["success"] * len(requests)}}}

        row = {
            "levels": [
                {"side": "buy", "status": "active", "oid": oid, "price": str(100 - oid), "size": "1"}
                for oid in range(1024)
            ]
        }
        row["levels"].extend(
            {"side": "buy", "status": "filled", "oid": 1000 + oid, "price": str(50 - oid), "size": "1"}
            for oid in range(20)
        )
        exchange = FakeExchange()

        cleared = clear_grid_side_cap_entries(exchange, "BTC", row, 123)

        self.assertEqual(cleared, 0)
        self.assertEqual(len([entry for entry in row["levels"] if entry["side"] == "buy"]), 1044)
        self.assertEqual(exchange.cancelled, [])

    def test_far_topup_inserts_between_active_gap_using_target_gap(self) -> None:
        row = {
            "gap_rate": "0.01",
            "min_order_value": "1",
            "sz_decimals": 3,
            "base_buy_size": "0.100",
            "base_sell_size": "0.100",
            "topup_buy_size": "0.100",
            "topup_sell_size": "0.100",
            "topup_buy_gap": "0.01",
            "topup_sell_gap": "0.02",
            "levels": [
                {"side": "sell", "status": "active", "oid": 1, "is_buy": False, "price": "101", "size": "0.100"},
                {"side": "sell", "status": "active", "oid": 2, "is_buy": False, "price": "106", "size": "0.100"},
            ],
        }
        asset = {"szDecimals": 3}

        topup = next_depth_order(
            row,
            "BTC",
            asset,
            "sell",
            Decimal("100"),
            Decimal("-1"),
            Decimal("100"),
            Decimal("250"),
            "abs",
        )

        self.assertIsNotNone(topup)
        self.assertEqual(topup["price"], "103.5")
        self.assertEqual(topup["plan"]["grid_gap"], Decimal("0.02"))

    def test_topup_ignores_paused_gap_that_would_cross_market(self) -> None:
        row = {
            "gap_rate": "0.0002",
            "min_order_value": "1",
            "sz_decimals": 3,
            "base_buy_size": "0.002",
            "topup_buy_size": "0.002",
            "topup_buy_gap": "0.0002",
            "levels": [
                {"side": "buy", "status": "paused_replacement", "is_buy": True, "price": "7370.6", "size": "0.002"},
                {"side": "buy", "status": "paused_replacement", "is_buy": True, "price": "7360.2", "size": "0.002"},
                {"side": "buy", "status": "active", "oid": 1, "is_buy": True, "price": "7316.7", "size": "0.002"},
                {"side": "buy", "status": "active", "oid": 2, "is_buy": True, "price": "7274.8", "size": "0.002"},
            ],
        }
        asset = {"szDecimals": 3}

        topup = next_depth_order(
            row,
            "xyz:SP500",
            asset,
            "buy",
            Decimal("7332.0"),
            Decimal("0.008"),
            Decimal("58.6"),
            Decimal("250"),
            "abs",
            Decimal("7331.8"),
            Decimal("7331.8"),
            Decimal("7332.2"),
        )

        self.assertIsNotNone(topup)
        self.assertEqual(topup["price"], "7324.4")
        self.assertLess(Decimal(str(topup["price"])), Decimal("7332.2"))
        self.assertNotEqual(topup["price"], "7365.4")

    def test_isolated_asset_detection(self) -> None:
        self.assertTrue(asset_requires_isolated_margin({"onlyIsolated": True}))
        self.assertTrue(asset_requires_isolated_margin({"marginMode": "noCross"}))
        self.assertFalse(asset_requires_isolated_margin({"maxLeverage": 40}))

    def test_update_order_leverage_skips_matching_cross_position(self) -> None:
        class FakeInfo:
            def user_state(self, account: str, dex: str = "") -> dict:
                return {
                    "assetPositions": [
                        {"position": {"coin": "BTC", "leverage": {"type": "cross", "value": 40}}},
                    ]
                }

        class FakeExchange:
            def __init__(self) -> None:
                self.calls = []

            def update_leverage(self, leverage: int, coin: str, is_cross: bool) -> dict:
                self.calls.append((leverage, coin, is_cross))
                return {"status": "ok"}

        exchange = FakeExchange()

        mode, result = update_order_leverage(exchange, 40, "BTC", FakeInfo(), "account")

        self.assertEqual(mode, "cross")
        self.assertTrue(result["skipped"])
        self.assertEqual(exchange.calls, [])

    def test_update_order_leverage_skips_matching_isolated_position(self) -> None:
        class FakeInfo:
            def user_state(self, account: str, dex: str = "") -> dict:
                return {
                    "assetPositions": [
                        {"position": {"coin": "xyz:JPY", "leverage": {"type": "isolated", "value": 5}}},
                    ]
                }

        class FakeExchange:
            def __init__(self) -> None:
                self.calls = []

            def update_leverage(self, leverage: int, coin: str, is_cross: bool) -> dict:
                self.calls.append((leverage, coin, is_cross))
                return {"status": "ok"}

        exchange = FakeExchange()

        mode, result = update_order_leverage(exchange, 20, "xyz:JPY", FakeInfo(), "account", "xyz")

        self.assertEqual(mode, "isolated")
        self.assertTrue(result["skipped"])
        self.assertEqual(exchange.calls, [])

    def test_update_order_leverage_updates_when_position_mismatches(self) -> None:
        class FakeInfo:
            def user_state(self, account: str, dex: str = "") -> dict:
                return {
                    "assetPositions": [
                        {"position": {"coin": "BTC", "leverage": {"type": "cross", "value": 20}}},
                    ]
                }

        class FakeExchange:
            def __init__(self) -> None:
                self.calls = []

            def update_leverage(self, leverage: int, coin: str, is_cross: bool) -> dict:
                self.calls.append((leverage, coin, is_cross))
                return {"status": "ok"}

        exchange = FakeExchange()

        mode, result = update_order_leverage(exchange, 40, "BTC", FakeInfo(), "account")

        self.assertEqual(mode, "cross")
        self.assertEqual(result["status"], "ok")
        self.assertEqual(exchange.calls, [(40, "BTC", True)])

    def test_flat_isolated_grid_sets_max_leverage_once_before_orders(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.calls = []
                self.next_oid = 1

            def update_leverage(self, leverage: int, coin: str, is_cross: bool) -> dict:
                self.calls.append(("leverage", leverage, coin, is_cross))
                return {"status": "ok"}

            def order(self, coin, is_buy, size, limit_px, order_type, reduce_only=False):
                self.calls.append(("order", coin, is_buy, reduce_only))
                oid = self.next_oid
                self.next_oid += 1
                return {"status": "ok", "response": {"data": {"statuses": [{"resting": {"oid": oid}}]}}}

        exchange = FakeExchange()
        asset = {
            "szDecimals": 2,
            "maxLeverage": 20,
            "onlyIsolated": True,
            "marginMode": "noCross",
        }
        row = {
            "gap_rate": "0.01",
            "min_order_value": "10",
            "base_buy_size": "1",
            "base_sell_size": "1",
            "levels": [],
        }
        ready = set()
        buy = grid_order_entry(row, "xyz:SPCX", asset, True, Decimal("100"), False)
        sell = grid_order_entry(row, "xyz:SPCX", asset, False, Decimal("101"), False)

        for order in (buy, sell):
            self.assertTrue(
                submit_grid_order_entry(
                    exchange,
                    "xyz:SPCX",
                    order,
                    1,
                    row,
                    asset,
                    Decimal("0"),
                    Decimal("0"),
                    "abs",
                    False,
                    ready,
                )
            )

        self.assertEqual(exchange.calls[0], ("leverage", 20, "xyz:SPCX", False))
        self.assertEqual(sum(call[0] == "leverage" for call in exchange.calls), 1)
        self.assertEqual(sum(call[0] == "order" for call in exchange.calls), 2)

    def test_grid_submit_keeps_alo_order_at_one_gap_from_active_order(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.orders = []

            def order(self, coin, is_buy, size, limit_px, order_type, reduce_only=False):
                self.orders.append((coin, is_buy, Decimal(str(limit_px)), order_type, reduce_only))
                return {"status": "ok", "response": {"data": {"statuses": [{"resting": {"oid": 123}}]}}}

        exchange = FakeExchange()
        row = {
            "gap_rate": "0.01",
            "min_order_value": "10",
            "base_buy_size": "1",
            "base_sell_size": "1",
            "levels": [
                {"side": "buy", "status": "active", "oid": 1, "price": "99", "size": "1"},
            ],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        order = grid_order_entry(row, "BTC", asset, True, Decimal("100"), False)

        submitted = submit_grid_order_entry(
            exchange,
            "BTC",
            order,
            1,
            row,
            asset,
            Decimal("0"),
            Decimal("0"),
            "abs",
            False,
            set(),
        )

        self.assertTrue(submitted)
        self.assertEqual(order["price"], "100")
        self.assertEqual(exchange.orders[0][2], Decimal("100.0"))
        self.assertEqual(order["plan"]["order_type"], {"limit": {"tif": "Alo"}})

    def test_grid_order_entry_backfills_base_size_for_legacy_row(self) -> None:
        row = {
            "gap_rate": "0.0002",
            "buy_size": "0.07",
            "sell_size": "0.07",
            "min_order_value": "10",
        }

        order = grid_order_entry(row, "xyz:JPY", {"szDecimals": 2}, True, Decimal("161.05"), False)

        self.assertEqual(row["base_buy_size"], "0.07")
        self.assertEqual(row["base_sell_size"], "0.07")
        self.assertEqual(order["size"], "0.07")

    def test_grid_order_entry_infers_legacy_base_size_from_levels(self) -> None:
        row = {
            "gap_rate": "0.0002",
            "min_order_value": "10",
            "levels": [
                {"side": "buy", "size": "0.07"},
                {"side": "sell", "size": "0.08"},
            ],
        }

        order = grid_order_entry(row, "xyz:JPY", {"szDecimals": 2}, False, Decimal("161.05"), False)

        self.assertEqual(row["base_buy_size"], "0.07")
        self.assertEqual(row["base_sell_size"], "0.08")
        self.assertEqual(row["buy_size"], "0.07")
        self.assertEqual(row["sell_size"], "0.08")
        self.assertEqual(order["size"], "0.08")

    def test_account_margin_protected_replacement_pauses_for_restore(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.orders = []

            def order(self, coin, is_buy, size, limit_px, order_type, reduce_only=False):
                self.orders.append((coin, is_buy, Decimal(str(limit_px)), order_type, reduce_only))
                return {"status": "ok", "response": {"data": {"statuses": [{"resting": {"oid": 123}}]}}}

        exchange = FakeExchange()
        row = {
            "gap_rate": "0.01",
            "min_order_value": "10",
            "base_buy_size": "1",
            "base_sell_size": "1",
            "levels": [
                {"side": "buy", "is_buy": True, "status": "active", "oid": 1, "price": "99", "size": "1"}
            ],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        order = grid_order_entry(row, "BTC", asset, True, Decimal("100"), False)
        order["replacement_order"] = True

        submitted = submit_grid_order_entry(
            exchange,
            "BTC",
            order,
            7,
            row,
            asset,
            Decimal("1"),
            Decimal("100"),
            "abs",
            True,
            set(),
        )

        self.assertFalse(submitted)
        self.assertEqual(exchange.orders, [])
        self.assertEqual(order["status"], "paused_account_margin")
        self.assertIsNone(order["oid"])
        self.assertEqual(order["paused_at"], 7)
        self.assertNotIn("skipped_at", order)

    def test_account_margin_protected_regular_add_risk_is_skipped(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.orders = []

            def order(self, coin, is_buy, size, limit_px, order_type, reduce_only=False):
                self.orders.append((coin, is_buy, Decimal(str(limit_px)), order_type, reduce_only))
                return {"status": "ok", "response": {"data": {"statuses": [{"resting": {"oid": 123}}]}}}

        exchange = FakeExchange()
        row = {
            "gap_rate": "0.01",
            "min_order_value": "10",
            "base_buy_size": "1",
            "base_sell_size": "1",
            "levels": [
                {"side": "buy", "is_buy": True, "status": "active", "oid": 1, "price": "99", "size": "1"}
            ],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        order = grid_order_entry(row, "BTC", asset, True, Decimal("100"), False)

        submitted = submit_grid_order_entry(
            exchange,
            "BTC",
            order,
            7,
            row,
            asset,
            Decimal("1"),
            Decimal("100"),
            "abs",
            True,
            set(),
        )

        self.assertFalse(submitted)
        self.assertEqual(exchange.orders, [])
        self.assertEqual(order["status"], "skipped_account_margin")
        self.assertIsNone(order["oid"])
        self.assertEqual(order["skipped_at"], 7)
        self.assertNotIn("paused_at", order)

    def test_hard_account_margin_protection_allows_one_survival_order(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.orders = []

            def order(self, coin, is_buy, size, limit_px, order_type, reduce_only=False):
                self.orders.append((coin, is_buy, Decimal(str(limit_px)), order_type, reduce_only))
                return {"status": "ok", "response": {"data": {"statuses": [{"resting": {"oid": 123}}]}}}

        exchange = FakeExchange()
        row = {
            "gap_rate": "0.01",
            "min_order_value": "10",
            "base_buy_size": "1",
            "base_sell_size": "1",
            "levels": [],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        order = grid_order_entry(row, "BTC", asset, True, Decimal("100"), False)

        submitted = submit_grid_order_entry(
            exchange,
            "BTC",
            order,
            7,
            row,
            asset,
            Decimal("1"),
            Decimal("100"),
            "abs",
            True,
            set(),
        )

        self.assertTrue(submitted)
        self.assertTrue(order["account_margin_survival_slot"])
        self.assertEqual(order["status"], "active")
        self.assertEqual(len(exchange.orders), 1)

    def test_cancel_grid_entries_keeps_last_active_order_per_side(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.cancelled = []

            def bulk_cancel(self, requests):
                self.cancelled.extend(requests)
                return {"status": "ok", "response": {"data": {"statuses": ["success"] * len(requests)}}}

        buy = {"side": "buy", "status": "active", "oid": 1, "price": "99", "size": "1"}
        sell = {"side": "sell", "status": "active", "oid": 2, "price": "101", "size": "1"}
        row = {"levels": [buy, sell]}
        exchange = FakeExchange()

        cancelled = cancel_grid_entries(exchange, "BTC", [buy, sell], 7, "paused_test", row=row)

        self.assertEqual(cancelled, 0)
        self.assertEqual(exchange.cancelled, [])
        self.assertEqual([buy["status"], sell["status"]], ["active", "active"])

    def test_recovery_scan_orders_each_side_nearest_first(self) -> None:
        entries = [
            {"side": "buy", "price": "90"},
            {"side": "sell", "price": "120"},
            {"side": "buy", "price": "99"},
            {"side": "sell", "price": "101"},
        ]

        ordered = grid_entries_near_first_per_side(entries)

        self.assertEqual(
            [(entry["side"], entry["price"]) for entry in ordered],
            [("buy", "99"), ("sell", "101"), ("buy", "90"), ("sell", "120")],
        )

    def test_nearest_paused_lock_does_not_let_farther_status_leapfrog(self) -> None:
        buy_near_withdrawable = {
            "side": "buy",
            "status": "paused_withdrawable",
            "price": "99",
        }
        buy_far_replacement = {
            "side": "buy",
            "status": "paused_replacement",
            "price": "90",
            "replacement_order": True,
        }
        crossing_sell = {
            "side": "sell",
            "status": "paused_replacement",
            "price": "99",
            "replacement_order": True,
        }
        sell_near = {
            "side": "sell",
            "status": "paused_limit",
            "price": "101",
        }

        nearest = grid_nearest_non_crossing_paused_entries(
            [buy_far_replacement, crossing_sell, sell_near, buy_near_withdrawable],
            Decimal("100"),
            Decimal("99.5"),
            Decimal("100.5"),
        )

        self.assertIs(nearest["buy"], buy_near_withdrawable)
        self.assertIs(nearest["sell"], sell_near)

    def test_immediate_replacement_bypasses_margin_prechecks(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.orders = []

            def order(self, coin, is_buy, size, limit_px, order_type, reduce_only=False):
                self.orders.append((coin, is_buy, Decimal(str(limit_px)), order_type, reduce_only))
                return {"status": "ok", "response": {"data": {"statuses": [{"resting": {"oid": 456}}]}}}

        exchange = FakeExchange()
        row = {
            "gap_rate": "0.01",
            "min_order_value": "10",
            "base_buy_size": "1",
            "base_sell_size": "1",
            "levels": [],
            "margin_pauses": {"buy": {"paused_at": 7, "position_value": "100"}},
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        order = grid_order_entry(row, "BTC", asset, True, Decimal("100"), False)
        order["replacement_order"] = True

        submitted = submit_grid_order_entry(
            exchange,
            "BTC",
            order,
            7,
            row,
            asset,
            Decimal("1"),
            Decimal("100"),
            "abs",
            True,
            set(),
            margin_blocked_sides={("BTC", "buy")},
            bypass_margin_controls=True,
        )

        self.assertTrue(submitted)
        self.assertEqual(order["status"], "active")
        self.assertEqual(len(exchange.orders), 1)


    def test_same_run_insufficient_margin_pauses_later_same_side_without_submit(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.orders = []

            def order(self, coin, is_buy, size, limit_px, order_type, reduce_only=False):
                self.orders.append((coin, is_buy, Decimal(str(limit_px)), order_type, reduce_only))
                return {"status": "ok", "response": {"data": {"statuses": [{"error": "Insufficient margin"}]}}}

        exchange = FakeExchange()
        row = {
            "gap_rate": "0.01",
            "min_order_value": "10",
            "base_buy_size": "1",
            "base_sell_size": "1",
            "levels": [],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        first = grid_order_entry(row, "BTC", asset, True, Decimal("100"), False)
        second = grid_order_entry(row, "BTC", asset, True, Decimal("99"), False)
        margin_blocked_sides: set[tuple[str, str]] = set()

        first_submitted = submit_grid_order_entry(
            exchange,
            "BTC",
            first,
            7,
            row,
            asset,
            Decimal("1"),
            Decimal("100"),
            "abs",
            False,
            set(),
            margin_blocked_sides=margin_blocked_sides,
        )
        second_submitted = submit_grid_order_entry(
            exchange,
            "BTC",
            second,
            7,
            row,
            asset,
            Decimal("1"),
            Decimal("100"),
            "abs",
            False,
            set(),
            margin_blocked_sides=margin_blocked_sides,
        )

        self.assertFalse(first_submitted)
        self.assertFalse(second_submitted)
        self.assertEqual(len(exchange.orders), 1)
        self.assertEqual(margin_blocked_sides, {("BTC", "buy")})
        self.assertEqual(first["status"], "paused_margin")
        self.assertIn("Insufficient margin", first["last_error"])
        self.assertEqual(second["status"], "paused_margin")
        self.assertEqual(second["last_error"], "same-run insufficient margin pause")
        self.assertEqual(second["paused_at"], 7)

    def test_margin_reject_pauses_same_side_missing_entries(self) -> None:
        row = {
            "levels": [
                {"side": "buy", "status": "active", "oid": 1, "price": "100"},
                {"side": "buy", "status": "recovery_deferred", "oid": 2, "price": "99"},
                {"side": "buy", "status": "active", "oid": None, "price": "98"},
                {"side": "buy", "status": "paused_reduce_capacity", "oid": None, "price": "97"},
                {"side": "buy", "status": "paused_replacement", "oid": None, "price": "96"},
                {"side": "sell", "status": "recovery_deferred", "oid": 3, "price": "101"},
                {"side": "buy", "status": "filled", "oid": 4, "price": "95"},
            ]
        }

        paused = pause_grid_margin_side_entries(row, "buy", 7, "Insufficient margin")

        self.assertEqual(paused, 4)
        self.assertEqual(row["levels"][0]["status"], "active")
        self.assertEqual(row["levels"][0]["oid"], 1)
        self.assertEqual(row["levels"][1]["status"], "paused_margin")
        self.assertIsNone(row["levels"][1]["oid"])
        self.assertEqual(row["levels"][1]["last_error"], "Insufficient margin")
        self.assertEqual(row["levels"][2]["status"], "paused_margin")
        self.assertEqual(row["levels"][3]["status"], "paused_margin")
        self.assertEqual(row["levels"][4]["status"], "paused_margin")
        self.assertEqual(row["levels"][5]["status"], "recovery_deferred")
        self.assertEqual(row["levels"][6]["status"], "filled")

    def test_margin_pause_is_current_run_only(self) -> None:
        row = {}

        pause_grid_margin_side(row, "sell", 7, Decimal("100"))

        self.assertTrue(grid_margin_pause_active(row, "sell", 7, Decimal("100"), Decimal("1")))
        self.assertFalse(grid_margin_pause_active(row, "sell", 8, Decimal("100"), Decimal("1")))
        self.assertNotIn("margin_pauses", row)

    def test_find_current_position_from_cached_state_matches_coin(self) -> None:
        state = {
            "assetPositions": [
                {"position": {"coin": "BTC", "szi": "0"}},
                {"position": {"coin": "xyz:XYZ100", "szi": "0.2", "positionValue": "10"}},
            ]
        }

        position = find_current_position_from_state(state, "xyz:XYZ100")

        self.assertIsNotNone(position)
        self.assertEqual(position["positionValue"], "10")
        self.assertIsNone(find_current_position_from_state(state, "BTC"))

    def test_historical_insufficient_margin_does_not_create_new_margin_pause(self) -> None:
        row = {
            "margin_pauses": {"sell": {"paused_at": 6, "position_value": "100"}},
            "levels": [
                {
                    "side": "sell",
                    "is_buy": False,
                    "status": "paused_replacement",
                    "oid": None,
                    "price": "101",
                    "last_error": "Failed to submit grid child order: Insufficient margin",
                },
                {"side": "sell", "is_buy": False, "status": "paused_reduce_capacity", "oid": None, "price": "102"},
            ]
        }

        self.assertFalse(grid_margin_pause_active(row, "sell", 7, Decimal("100"), Decimal("-1")))
        self.assertNotIn("margin_pauses", row)
        self.assertEqual(row["levels"][0]["status"], "paused_replacement")
        self.assertEqual(row["levels"][1]["status"], "paused_reduce_capacity")

    def test_stale_margin_pauses_clear_at_next_worker_run(self) -> None:
        row = {
            "margin_pauses": {
                "buy": {"paused_at": 7, "position_value": "100"},
                "sell": {"paused_at": 8, "position_value": "100"},
            }
        }

        changed = clear_stale_grid_margin_pauses(row, 8)

        self.assertTrue(changed)
        self.assertEqual(row["margin_pauses"], {"sell": {"paused_at": 8, "position_value": "100"}})

    def test_reduce_risk_margin_reject_retries_as_reduce_only(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.orders = []

            def order(self, coin, is_buy, size, limit_px, order_type, reduce_only=False):
                self.orders.append((coin, is_buy, Decimal(str(limit_px)), order_type, reduce_only))
                if len(self.orders) == 1:
                    return {"status": "ok", "response": {"data": {"statuses": [{"error": "Insufficient margin"}]}}}
                return {"status": "ok", "response": {"data": {"statuses": [{"resting": {"oid": 456}}]}}}

        exchange = FakeExchange()
        row = {
            "gap_rate": "0.01",
            "min_order_value": "10",
            "base_buy_size": "1",
            "base_sell_size": "1",
            "levels": [],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        order = grid_order_entry(row, "BTC", asset, False, Decimal("99"), False)

        submitted = submit_grid_order_entry(
            exchange,
            "BTC",
            order,
            7,
            row,
            asset,
            Decimal("1"),
            Decimal("100"),
            "abs",
            False,
            set(),
        )

        self.assertTrue(submitted)
        self.assertEqual([call[4] for call in exchange.orders], [False, True])
        self.assertEqual(order["status"], "active")
        self.assertEqual(order["oid"], 456)
        self.assertTrue(order["reduce_only"])
        self.assertTrue(order["plan"]["reduce_only"])
        self.assertEqual(order["margin_reduce_only_retry_at"], 7)

    def test_reduce_risk_margin_reject_does_not_block_same_side(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.orders = []

            def order(self, coin, is_buy, size, limit_px, order_type, reduce_only=False):
                self.orders.append((coin, is_buy, Decimal(str(limit_px)), order_type, reduce_only))
                return {"status": "ok", "response": {"data": {"statuses": [{"error": "Insufficient margin"}]}}}

        exchange = FakeExchange()
        row = {
            "gap_rate": "0.01",
            "min_order_value": "10",
            "base_buy_size": "1",
            "base_sell_size": "1",
            "levels": [],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        first = grid_order_entry(row, "BTC", asset, False, Decimal("101"), False)
        second = grid_order_entry(row, "BTC", asset, False, Decimal("102"), False)
        margin_blocked_sides: set[tuple[str, str]] = set()

        first_submitted = submit_grid_order_entry(
            exchange,
            "BTC",
            first,
            7,
            row,
            asset,
            Decimal("1"),
            Decimal("200"),
            "abs",
            False,
            set(),
            margin_blocked_sides=margin_blocked_sides,
        )
        second_submitted = submit_grid_order_entry(
            exchange,
            "BTC",
            second,
            7,
            row,
            asset,
            Decimal("1"),
            Decimal("200"),
            "abs",
            False,
            set(),
            margin_blocked_sides=margin_blocked_sides,
        )

        self.assertFalse(first_submitted)
        self.assertFalse(second_submitted)
        self.assertEqual(len(exchange.orders), 4)
        self.assertEqual([call[4] for call in exchange.orders], [False, True, False, True])
        self.assertEqual(margin_blocked_sides, set())
        self.assertNotIn("margin_pauses", row)
        self.assertEqual(first["status"], "paused_margin")
        self.assertEqual(second["status"], "paused_margin")
        self.assertNotEqual(second["last_error"], "same-run insufficient margin pause")

    def test_add_risk_margin_reject_does_not_retry_reduce_only(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.orders = []

            def order(self, coin, is_buy, size, limit_px, order_type, reduce_only=False):
                self.orders.append((coin, is_buy, Decimal(str(limit_px)), order_type, reduce_only))
                return {"status": "ok", "response": {"data": {"statuses": [{"error": "Insufficient margin"}]}}}

        exchange = FakeExchange()
        row = {
            "gap_rate": "0.01",
            "min_order_value": "10",
            "base_buy_size": "1",
            "base_sell_size": "1",
            "levels": [],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        order = grid_order_entry(row, "BTC", asset, True, Decimal("99"), False)

        submitted = submit_grid_order_entry(
            exchange,
            "BTC",
            order,
            7,
            row,
            asset,
            Decimal("1"),
            Decimal("100"),
            "abs",
            False,
            set(),
        )

        self.assertFalse(submitted)
        self.assertEqual(len(exchange.orders), 1)
        self.assertEqual(exchange.orders[0][4], False)
        self.assertEqual(order["status"], "paused_margin")
        self.assertFalse(order["reduce_only"])

    def test_grid_submit_does_not_move_non_replacement_before_alo_reject(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.orders = []

            def order(self, coin, is_buy, size, limit_px, order_type, reduce_only=False):
                self.orders.append((coin, is_buy, Decimal(str(limit_px)), order_type, reduce_only))
                return {"status": "ok", "response": {"data": {"statuses": [{"resting": {"oid": 123}}]}}}

        exchange = FakeExchange()
        row = {
            "gap_rate": "0.01",
            "min_order_value": "10",
            "base_buy_size": "1",
            "base_sell_size": "1",
            "levels": [
                {"side": "buy", "status": "active", "oid": 1, "price": "99.1", "size": "1"},
            ],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        order = grid_order_entry(row, "BTC", asset, True, Decimal("100"), False)

        submitted = submit_grid_order_entry(
            exchange,
            "BTC",
            order,
            1,
            row,
            asset,
            Decimal("0"),
            Decimal("0"),
            "abs",
            False,
            set(),
        )

        self.assertTrue(submitted)
        self.assertEqual(order["price"], "100")
        self.assertEqual(exchange.orders[0][2], Decimal("100.0"))
        self.assertEqual(order["plan"]["order_type"], {"limit": {"tif": "Alo"}})

    def test_non_replacement_alo_reject_does_not_retry_price_search(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.orders = []

            def order(self, coin, is_buy, size, limit_px, order_type, reduce_only=False):
                self.orders.append((coin, is_buy, Decimal(str(limit_px)), order_type, reduce_only))
                return {"status": "ok", "response": {"data": {"statuses": [{"error": "Post only would immediately match"}]}}}

        exchange = FakeExchange()
        row = {
            "gap_rate": "0.01",
            "min_order_value": "10",
            "base_buy_size": "1",
            "base_sell_size": "1",
            "levels": [
                {"side": "buy", "status": "active", "oid": 1, "price": "99.1", "size": "1"},
                {"side": "buy", "status": "active", "oid": 2, "price": "97", "size": "1"},
            ],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        order = grid_order_entry(row, "BTC", asset, True, Decimal("100"), False)

        submitted = submit_grid_order_entry(
            exchange,
            "BTC",
            order,
            1,
            row,
            asset,
            Decimal("0"),
            Decimal("0"),
            "abs",
            False,
            set(),
        )

        self.assertFalse(submitted)
        self.assertEqual(order["status"], "skipped_post_only")
        self.assertEqual(order["price"], "100")
        self.assertEqual(len(exchange.orders), 1)

    def test_failed_replacement_order_is_preserved_for_retry(self) -> None:
        row = {
            "gap_rate": "0.01",
            "min_order_value": "10",
            "base_buy_size": "1",
            "base_sell_size": "1",
            "levels": [],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        order = replacement_order_from_fill(
            row,
            "BTC",
            asset,
            Decimal("100"),
            True,
            Decimal("1"),
            Decimal("100"),
            Decimal("200"),
            "abs",
        )
        self.assertIsNotNone(order)
        order["status"] = "skipped_account_margin"
        order["skipped_at"] = 1

        preserve_replacement_order(row["levels"], order, 2)

        self.assertEqual(row["levels"], [order])
        self.assertTrue(order["replacement_order"])
        self.assertEqual(order["status"], "paused_replacement")
        self.assertEqual(order["replacement_pause_reason"], "skipped_account_margin")
        self.assertEqual(order["paused_at"], 2)

    def test_margin_rejected_replacement_normalizes_after_restore_attempt(self) -> None:
        levels = []
        order = {
            "side": "sell",
            "status": "paused_margin",
            "oid": None,
            "price": "101",
            "size": "1",
            "replacement_order": True,
            "last_error": "Insufficient margin",
            "paused_at": 1,
        }

        preserve_replacement_order(levels, order, 2)

        self.assertEqual(order["status"], "paused_margin")
        self.assertEqual(order["replacement_pause_reason"], "paused_margin")

        preserve_replacement_order(levels, order, 3, normalize_margin=True)

        self.assertEqual(order["status"], "paused_replacement")
        self.assertEqual(order["replacement_pause_reason"], "paused_margin")
        self.assertEqual(order["last_error"], "Insufficient margin")

    def test_restore_loop_normalizes_margin_paused_replacement_before_submit_quota(self) -> None:
        order = {
            "side": "sell",
            "status": "paused_margin",
            "oid": None,
            "price": "101",
            "size": "1",
            "replacement_order": True,
            "last_error": "Insufficient margin",
            "paused_at": 1,
        }

        self.assertTrue(normalize_margin_paused_replacement(order, 3))
        self.assertEqual(order["status"], "paused_replacement")
        self.assertEqual(order["replacement_pause_reason"], "paused_margin")
        self.assertEqual(order["last_error"], "Insufficient margin")

    def test_paused_replacement_restore_entries_are_near_first_per_side(self) -> None:
        buy_far = {
            "side": "buy",
            "status": "paused_replacement",
            "price": "90",
            "replacement_order": True,
        }
        sell_far = {
            "side": "sell",
            "status": "paused_replacement",
            "price": "110",
            "replacement_order": True,
        }
        regular = {"side": "buy", "status": "paused_limit", "price": "99"}
        buy_near = {
            "side": "buy",
            "status": "paused_replacement",
            "price": "98",
            "replacement_order": True,
        }
        sell_near = {
            "side": "sell",
            "status": "paused_replacement",
            "price": "102",
            "replacement_order": True,
        }
        levels = [buy_far, sell_far, regular, buy_near, sell_near]

        ordered = paused_replacement_restore_entries_near_first(levels)

        self.assertEqual(ordered, [buy_near, sell_near, regular, buy_far, sell_far])
        self.assertEqual(levels, [buy_far, sell_far, regular, buy_near, sell_near])

    def test_skipped_account_margin_replacement_is_migrated_to_paused_replacement(self) -> None:
        levels = [
            {
                "side": "sell",
                "status": "skipped_account_margin",
                "oid": None,
                "price": "101",
                "size": "1",
                "replacement_order": True,
                "skipped_at": 1,
            }
        ]

        migrated = pause_skipped_account_margin_replacement(levels, levels[0], 2)

        self.assertTrue(migrated)
        self.assertEqual(levels[0]["status"], "paused_replacement")
        self.assertTrue(levels[0]["replacement_order"])
        self.assertEqual(levels[0]["replacement_pause_reason"], "skipped_account_margin")
        self.assertEqual(levels[0]["paused_at"], 2)

    def test_regular_skipped_account_margin_is_not_migrated_to_replacement(self) -> None:
        entry = {
            "side": "sell",
            "status": "skipped_account_margin",
            "oid": None,
            "price": "101",
            "size": "1",
            "skipped_at": 1,
        }

        migrated = pause_skipped_account_margin_replacement([entry], entry, 2)

        self.assertFalse(migrated)
        self.assertEqual(entry["status"], "skipped_account_margin")
        self.assertNotIn("replacement_order", entry)

    def test_paused_replacement_survives_prune_when_side_is_full(self) -> None:
        row = {
            "type": "grid",
            "target_orders_per_side": 1,
            "gap_rate": "0.01",
            "levels": [
                {"side": "buy", "status": "active", "oid": 1, "price": "99", "size": "1"},
                {
                    "side": "buy",
                    "status": "paused_replacement",
                    "oid": None,
                    "price": "98",
                    "size": "1",
                    "reduce_only": True,
                    "replacement_order": True,
                    "paused_at": 1,
                },
                {
                    "side": "buy",
                    "status": "paused_limit",
                    "oid": None,
                    "price": "97",
                    "size": "1",
                    "reduce_only": True,
                    "paused_at": 1,
                },
            ],
        }

        changed = prune_grid_levels(row)

        self.assertTrue(changed)
        self.assertEqual([entry["price"] for entry in row["levels"]], ["99", "98"])

    def test_prune_removes_cancelled_grid_levels_but_keeps_other_terminal_state(self) -> None:
        row = {
            "type": "grid",
            "target_orders_per_side": 2,
            "levels": [
                {"side": "buy", "status": "cancelled", "oid": None, "price": "97", "size": "1"},
                {"side": "buy", "status": "pending_cancel", "oid": 2, "price": "98", "size": "1"},
                {"side": "buy", "status": "filled", "oid": 3, "price": "99", "size": "1"},
            ],
        }

        self.assertTrue(prune_grid_levels(row))
        self.assertEqual(
            [(entry["status"], entry["oid"]) for entry in row["levels"]],
            [("pending_cancel", 2), ("filled", 3)],
        )

    def test_prune_removes_cancelled_grid_rows_only(self) -> None:
        active_grid = {"type": "grid", "status": "active", "coin": "BTC"}
        cancelled_grid = {"type": "grid", "status": "cancelled", "coin": "ETH"}
        cancelled_trail = {"type": "trail", "status": "cancelled", "coin": "SOL"}

        rows, changed = prune_cancelled_grid_rows([active_grid, cancelled_grid, cancelled_trail])

        self.assertTrue(changed)
        self.assertEqual(rows, [active_grid, cancelled_trail])

    def test_duplicate_paused_replacement_keeps_canonical_status(self) -> None:
        row = {
            "type": "grid",
            "target_orders_per_side": 1,
            "gap_rate": "0.01",
            "levels": [
                {
                    "side": "buy",
                    "status": "paused_action_limit",
                    "oid": None,
                    "price": "29172",
                    "size": "0.0004",
                    "replacement_order": True,
                    "paused_at": 1,
                },
                {
                    "side": "buy",
                    "status": "paused_replacement",
                    "oid": None,
                    "price": "29172",
                    "size": "0.0004",
                    "replacement_order": True,
                    "paused_at": 2,
                },
                {
                    "side": "sell",
                    "status": "paused_action_limit",
                    "oid": None,
                    "price": "29172",
                    "size": "0.0004",
                    "replacement_order": True,
                    "paused_at": 1,
                },
            ],
        }

        changed = prune_grid_levels(row)

        self.assertTrue(changed)
        self.assertEqual(
            [(entry["side"], entry["status"], entry["price"]) for entry in row["levels"]],
            [
                ("buy", "paused_replacement", "29172"),
                ("sell", "paused_action_limit", "29172"),
            ],
        )

    def test_paused_replacement_does_not_count_as_active_oid(self) -> None:
        row = {
            "levels": [
                {"side": "buy", "status": "active", "oid": 1, "price": "99", "size": "1"},
                {
                    "side": "buy",
                    "status": "paused_replacement",
                    "oid": 2,
                    "price": "98",
                    "size": "1",
                    "replacement_order": True,
                },
            ]
        }

        self.assertEqual(active_grid_oids(row, "buy"), {1})

    def test_active_grid_orders_above_target_are_not_trimmed(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.cancel_requests = []

            def bulk_cancel(self, requests):
                self.cancel_requests.extend(requests)
                return {"status": "ok", "response": {"data": {"statuses": ["success"] * len(requests)}}}

        row = {
            "levels": [
                {"side": "buy", "status": "active", "oid": 1, "price": "99", "size": "1"},
                {"side": "buy", "status": "active", "oid": 2, "price": "98", "size": "1"},
            ],
        }
        exchange = FakeExchange()

        trimmed = trim_excess_grid_entries(exchange, "BTC", row, 1, 123)

        self.assertEqual(trimmed, 0)
        self.assertEqual(exchange.cancel_requests, [])
        self.assertEqual([entry["status"] for entry in row["levels"]], ["active", "active"])

    def test_dense_grid_uses_order_plan_gap_before_row_gap(self) -> None:
        row = {
            "gap_rate": "0.05",
            "levels": [
                {
                    "side": "buy",
                    "status": "active",
                    "oid": 1,
                    "price": "100",
                    "size": "1",
                    "plan": {"grid_gap": Decimal("0.01")},
                },
                {
                    "side": "buy",
                    "status": "active",
                    "oid": 2,
                    "price": "98",
                    "size": "1",
                    "plan": {"grid_gap": Decimal("0.01")},
                },
            ],
        }

        dense = dense_grid_entries(row)

        self.assertEqual(dense, [])

    def test_dense_grid_regrids_farther_instead_of_dedup_cancel(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.cancel_requests = []
                self.orders = []

            def bulk_cancel(self, requests):
                self.cancel_requests.extend(requests)
                return {"status": "ok", "response": {"data": {"statuses": ["success"] * len(requests)}}}

            def order(self, coin, is_buy, size, limit_px, order_type, reduce_only=False):
                self.orders.append((coin, is_buy, Decimal(str(limit_px)), order_type, reduce_only))
                return {"status": "ok", "response": {"data": {"statuses": [{"resting": {"oid": 22}}]}}}

        row = {
            "gap_rate": "0.01",
            "min_order_value": "10",
            "base_buy_size": "1",
            "base_sell_size": "1",
            "levels": [],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        keep = grid_order_entry(row, "BTC", asset, True, Decimal("100"), False)
        keep["status"] = "active"
        keep["oid"] = 1
        dense = grid_order_entry(row, "BTC", asset, True, Decimal("99.5"), False)
        dense["status"] = "active"
        dense["oid"] = 2
        row["levels"] = [keep, dense]
        exchange = FakeExchange()

        regridded = regrid_dense_entries(
            exchange,
            "BTC",
            row,
            asset,
            123,
            Decimal("0"),
            Decimal("0"),
            "abs",
            False,
            set(),
        )

        self.assertEqual(regridded, 1)
        self.assertEqual(exchange.cancel_requests, [{"coin": "BTC", "oid": 2}])
        self.assertEqual(dense["status"], "active")
        self.assertEqual(dense["oid"], 22)
        self.assertEqual(dense["dense_regrid_from_oid"], 2)
        self.assertEqual(dense["dense_regrid_from_price"], "99.5")
        self.assertLess(Decimal(dense["price"]), Decimal("99.5"))
        self.assertNotIn("dedup_dense", {entry["status"] for entry in row["levels"]})

    def test_dense_grid_does_not_replace_when_cancel_is_not_confirmed(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.orders = []

            def bulk_cancel(self, requests):
                return {"status": "ok", "response": {"data": {"statuses": [{"error": "action limit"}]}}}

            def order(self, *args, **kwargs):
                self.orders.append((args, kwargs))
                raise AssertionError("replacement must not be submitted")

        row = {"gap_rate": "0.01", "min_order_value": "10", "base_buy_size": "1", "base_sell_size": "1", "levels": []}
        asset = {"szDecimals": 2, "maxLeverage": 20}
        keep = grid_order_entry(row, "BTC", asset, True, Decimal("100"), False)
        keep.update({"status": "active", "oid": 1})
        dense = grid_order_entry(row, "BTC", asset, True, Decimal("99.5"), False)
        dense.update({"status": "active", "oid": 2})
        row["levels"] = [keep, dense]
        exchange = FakeExchange()

        with self.assertRaisesRegex(RuntimeError, "action limit"):
            regrid_dense_entries(
                exchange, "BTC", row, asset, 123, Decimal("0"), Decimal("0"), "abs", False, set()
            )

        self.assertEqual(dense["oid"], 2)
        self.assertEqual(dense["price"], "99.5")
        self.assertEqual(exchange.orders, [])

    def test_dense_grid_defers_terminal_cancel_race_for_exchange_reconciliation(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.orders = []

            def bulk_cancel(self, requests):
                return {
                    "status": "ok",
                    "response": {
                        "data": {
                            "statuses": [
                                {"error": "Order was never placed, already canceled, or filled. asset=110076"}
                            ]
                        }
                    },
                }

            def order(self, *args, **kwargs):
                self.orders.append((args, kwargs))
                raise AssertionError("replacement must wait for terminal-state reconciliation")

        row = {"gap_rate": "0.01", "min_order_value": "10", "base_buy_size": "1", "base_sell_size": "1", "levels": []}
        asset = {"szDecimals": 2, "maxLeverage": 20}
        keep = grid_order_entry(row, "BTC", asset, True, Decimal("100"), False)
        keep.update({"status": "active", "oid": 1})
        dense = grid_order_entry(row, "BTC", asset, True, Decimal("99.5"), False)
        dense.update({"status": "active", "oid": 2})
        row["levels"] = [keep, dense]
        exchange = FakeExchange()

        self.assertEqual(
            regrid_dense_entries(
                exchange, "BTC", row, asset, 123, Decimal("0"), Decimal("0"), "abs", False, set()
            ),
            0,
        )

        self.assertEqual(dense["status"], "pending_cancel")
        self.assertEqual(dense["oid"], 2)
        self.assertEqual(dense["price"], "99.5")
        self.assertEqual(dense["pending_cancel_reason"], "dense_regrid")
        self.assertTrue(dense["dense_regrid_pending"])
        self.assertEqual(exchange.orders, [])

    def test_terminal_cancel_race_is_recoverable_grid_error(self) -> None:
        error = "Order was never placed, already canceled, or filled. asset=110076"

        self.assertTrue(is_cancel_terminal_race_text(error))
        self.assertTrue(
            grid_row_recoverable_from_error(
                {"type": "grid", "status": "error", "coin": "xyz:SPCX", "error": error}
            )
        )

    def test_nonpositive_dynamic_grid_price_is_recoverable(self) -> None:
        self.assertTrue(
            grid_row_recoverable_from_error(
                {"type": "grid", "status": "error", "coin": "xyz:JPY", "error": "price must be positive"}
            )
        )

    def test_grid_order_moves_away_from_near_active_price_before_submit(self) -> None:
        row = {
            "gap_rate": "0.01",
            "min_order_value": "10",
            "base_buy_size": "1",
            "base_sell_size": "1",
            "levels": [
                {"side": "buy", "status": "active", "oid": 1, "price": "99.1", "size": "1"},
                {"side": "buy", "status": "active", "oid": 2, "price": "97", "size": "1"},
            ],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        order = grid_order_entry(row, "BTC", asset, True, Decimal("100"), False)

        moved = move_grid_order_away_from_active(row, asset, order)

        self.assertTrue(moved)
        self.assertEqual(order["price"], "98.05")

    def test_grid_order_moves_away_from_paused_replacement_price(self) -> None:
        row = {
            "gap_rate": "0.01",
            "min_order_value": "10",
            "base_buy_size": "1",
            "base_sell_size": "1",
            "levels": [
                {"side": "buy", "status": "active", "oid": 1, "price": "99.1", "size": "1"},
                {
                    "side": "buy",
                    "status": "paused_replacement",
                    "oid": None,
                    "price": "98.05",
                    "size": "1",
                    "replacement_order": True,
                },
                {"side": "buy", "status": "active", "oid": 2, "price": "97", "size": "1"},
            ],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        order = grid_order_entry(row, "BTC", asset, True, Decimal("100"), False)

        moved = move_grid_order_away_from_active(row, asset, order)

        self.assertTrue(moved)
        self.assertEqual(order["price"], "96.058")

    def test_fresh_replacement_stops_at_paused_only_blocker_without_moving_it(self) -> None:
        row = {
            "gap_rate": "0.01",
            "min_order_value": "10",
            "base_buy_size": "1",
            "base_sell_size": "1",
            "levels": [],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        paused = grid_order_entry(row, "BTC", asset, True, Decimal("99.1"), False)
        paused.update({"status": "paused_replacement", "oid": None, "replacement_order": True})
        row["levels"] = [paused]
        order = grid_order_entry(row, "BTC", asset, True, Decimal("100"), False)
        order["replacement_order"] = True

        moved = move_grid_order_away_from_active(row, asset, order)

        self.assertTrue(moved)
        self.assertEqual(order["price"], "100")
        self.assertEqual(paused["price"], "99.1")
        self.assertEqual(paused["limit_px"], "99.1")
        self.assertEqual(paused["plan"]["limit_px"], Decimal("99.1"))

    def test_fresh_replacement_does_not_shift_paused_when_live_order_also_blocks(self) -> None:
        row = {
            "gap_rate": "0.01",
            "min_order_value": "10",
            "base_buy_size": "1",
            "base_sell_size": "1",
            "levels": [
                {"side": "buy", "status": "active", "oid": 1, "price": "99.2", "size": "1"},
                {"side": "buy", "status": "paused_limit", "oid": None, "price": "99.1", "size": "1"},
            ],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        order = grid_order_entry(row, "BTC", asset, True, Decimal("100"), False)
        order["replacement_order"] = True

        blocker = paused_only_grid_price_blocker(row, order)

        self.assertIsNone(blocker)
        self.assertEqual(row["levels"][1]["price"], "99.1")

    def test_fresh_replacement_restores_paused_blocker_and_becomes_outward_paused(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.prices = []

            def order(self, coin, is_buy, size, limit_px, order_type, reduce_only=False):
                self.prices.append(Decimal(str(limit_px)))
                return {"status": "ok", "response": {"data": {"statuses": [{"resting": {"oid": 456}}]}}}

        row = {
            "gap_rate": "0.01",
            "min_order_value": "10",
            "base_buy_size": "1",
            "base_sell_size": "1",
            "levels": [],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        paused = grid_order_entry(row, "BTC", asset, True, Decimal("99.1"), False)
        paused.update({"status": "paused_limit", "oid": None})
        row["levels"] = [paused]
        order = grid_order_entry(row, "BTC", asset, True, Decimal("100"), False)
        order["replacement_order"] = True
        exchange = FakeExchange()

        submitted = submit_grid_order_entry(
            exchange,
            "BTC",
            order,
            1,
            row,
            asset,
            Decimal("0"),
            Decimal("0"),
            "abs",
            False,
            set(),
            True,
        )

        self.assertFalse(submitted)
        self.assertEqual(exchange.prices, [])
        self.assertEqual(paused["price"], "99.1")
        self.assertEqual(paused["fresh_replacement_restore_target_at"], 1)
        self.assertEqual(order["status"], "paused_replacement")
        self.assertEqual(order["price"], "98.109")
        self.assertEqual(order["replacement_pause_reason"], "paused_occupancy_yield")

        restored = submit_grid_order_entry(
            exchange,
            "BTC",
            paused,
            2,
            row,
            asset,
            Decimal("0"),
            Decimal("0"),
            "abs",
            False,
            set(),
            False,
        )

        self.assertTrue(restored)
        self.assertEqual(exchange.prices, [Decimal("99.1")])
        self.assertEqual(paused["status"], "active")
        self.assertEqual(paused["price"], "99.1")

    def test_replacement_alo_reject_inserts_between_wide_active_gap_before_moving_farther(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.orders = []

            def order(self, coin, is_buy, size, limit_px, order_type, reduce_only=False):
                self.orders.append((coin, is_buy, Decimal(str(limit_px)), order_type, reduce_only))
                if len(self.orders) == 1:
                    return {"status": "ok", "response": {"data": {"statuses": [{"error": "Post only would immediately match"}]}}}
                return {"status": "ok", "response": {"data": {"statuses": [{"resting": {"oid": 124}}]}}}

        exchange = FakeExchange()
        row = {
            "gap_rate": "0.01",
            "min_order_value": "10",
            "base_buy_size": "1",
            "base_sell_size": "1",
            "levels": [
                {"side": "buy", "status": "active", "oid": 1, "price": "99.1", "size": "1"},
                {"side": "buy", "status": "active", "oid": 2, "price": "97", "size": "1"},
            ],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        order = grid_order_entry(row, "BTC", asset, True, Decimal("100"), False)

        submitted = submit_grid_order_entry(
            exchange,
            "BTC",
            order,
            1,
            row,
            asset,
            Decimal("0"),
            Decimal("0"),
            "abs",
            False,
            set(),
            True,
        )

        self.assertTrue(submitted)
        self.assertEqual(order["price"], "95.137")
        self.assertEqual([call[2] for call in exchange.orders], [Decimal("98.05"), Decimal("95.137")])
        self.assertEqual([call[3] for call in exchange.orders], [{"limit": {"tif": "Alo"}}, {"limit": {"tif": "Gtc"}}])
        self.assertEqual(order["plan"]["order_type"], {"limit": {"tif": "Gtc"}})
        self.assertEqual(order["alo_rejects"], 1)

    def test_replacement_alo_reject_uses_order_target_gap_for_wide_gap(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.orders = []

            def order(self, coin, is_buy, size, limit_px, order_type, reduce_only=False):
                self.orders.append((coin, is_buy, Decimal(str(limit_px)), order_type, reduce_only))
                if len(self.orders) == 1:
                    return {"status": "ok", "response": {"data": {"statuses": [{"error": "Post only would immediately match"}]}}}
                return {"status": "ok", "response": {"data": {"statuses": [{"resting": {"oid": 124}}]}}}

        exchange = FakeExchange()
        row = {
            "gap_rate": "0.01",
            "min_order_value": "10",
            "base_buy_size": "1",
            "base_sell_size": "1",
            "levels": [
                {"side": "buy", "status": "active", "oid": 1, "price": "99.1", "size": "1"},
                {"side": "buy", "status": "active", "oid": 2, "price": "97", "size": "1"},
            ],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        order = grid_order_entry(row, "BTC", asset, True, Decimal("100"), False, gap=Decimal("0.02"))

        submitted = submit_grid_order_entry(
            exchange,
            "BTC",
            order,
            1,
            row,
            asset,
            Decimal("0"),
            Decimal("0"),
            "abs",
            False,
            set(),
            True,
        )

        self.assertTrue(submitted)
        self.assertEqual(order["price"], "96.04")
        self.assertEqual([call[2] for call in exchange.orders], [Decimal("98.0"), Decimal("96.04")])
        self.assertEqual([call[3] for call in exchange.orders], [{"limit": {"tif": "Alo"}}, {"limit": {"tif": "Gtc"}}])
        self.assertEqual(order["plan"]["order_type"], {"limit": {"tif": "Gtc"}})
        self.assertEqual(order["alo_rejects"], 1)

    def test_replacement_alo_reject_retries_one_gap_farther(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.prices = []

            def order(self, coin, is_buy, size, limit_px, order_type, reduce_only=False):
                self.prices.append(Decimal(str(limit_px)))
                if len(self.prices) == 1:
                    return {"status": "ok", "response": {"data": {"statuses": [{"error": "Post only would immediately match"}]}}}
                return {"status": "ok", "response": {"data": {"statuses": [{"resting": {"oid": 456}}]}}}

        exchange = FakeExchange()
        row = {
            "gap_rate": "0.01",
            "min_order_value": "10",
            "base_buy_size": "1",
            "base_sell_size": "1",
            "levels": [],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        order = grid_order_entry(row, "BTC", asset, False, Decimal("100"), False)

        submitted = submit_grid_order_entry(
            exchange,
            "BTC",
            order,
            1,
            row,
            asset,
            Decimal("0"),
            Decimal("0"),
            "abs",
            False,
            set(),
            True,
        )

        self.assertTrue(submitted)
        self.assertEqual(exchange.prices, [Decimal("100.0"), Decimal("101.0")])
        self.assertEqual(order["price"], "101")
        self.assertEqual(order["alo_rejects"], 1)

    def test_replacement_gtc_retry_keeps_spacing_from_paused_orders(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.orders = []

            def order(self, coin, is_buy, size, limit_px, order_type, reduce_only=False):
                self.orders.append((Decimal(str(limit_px)), order_type))
                if len(self.orders) == 1:
                    return {"status": "ok", "response": {"data": {"statuses": [{"error": "Post only would immediately match"}]}}}
                return {"status": "ok", "response": {"data": {"statuses": [{"resting": {"oid": 456}}]}}}

        exchange = FakeExchange()
        row = {
            "gap_rate": "0.01",
            "min_order_value": "10",
            "base_buy_size": "1",
            "base_sell_size": "1",
            "levels": [
                {
                    "side": "buy",
                    "status": "paused_replacement",
                    "oid": None,
                    "price": "99",
                    "size": "1",
                    "replacement_order": True,
                },
            ],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        order = grid_order_entry(row, "BTC", asset, True, Decimal("100"), False)

        submitted = submit_grid_order_entry(
            exchange,
            "BTC",
            order,
            1,
            row,
            asset,
            Decimal("0"),
            Decimal("0"),
            "abs",
            False,
            set(),
            True,
        )

        self.assertTrue(submitted)
        self.assertEqual(exchange.orders, [(Decimal("100.0"), {"limit": {"tif": "Alo"}}), (Decimal("98.01"), {"limit": {"tif": "Gtc"}})])
        self.assertEqual(order["price"], "98.01")
        self.assertEqual(order["alo_rejects"], 1)

    def test_replacement_alo_reject_moves_outward_before_inserting_when_not_too_close(self) -> None:
        class FakeExchange:
            def __init__(self) -> None:
                self.prices = []

            def order(self, coin, is_buy, size, limit_px, order_type, reduce_only=False):
                self.prices.append(Decimal(str(limit_px)))
                if len(self.prices) == 1:
                    return {"status": "ok", "response": {"data": {"statuses": [{"error": "Post only would immediately match"}]}}}
                return {"status": "ok", "response": {"data": {"statuses": [{"resting": {"oid": 789}}]}}}

        exchange = FakeExchange()
        row = {
            "gap_rate": "0.01",
            "min_order_value": "10",
            "base_buy_size": "1",
            "base_sell_size": "1",
            "levels": [
                {"side": "buy", "status": "active", "oid": 1, "price": "98", "size": "1"},
                {"side": "buy", "status": "active", "oid": 2, "price": "95", "size": "1"},
            ],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}
        order = grid_order_entry(row, "BTC", asset, True, Decimal("100"), False)

        submitted = submit_grid_order_entry(
            exchange,
            "BTC",
            order,
            1,
            row,
            asset,
            Decimal("0"),
            Decimal("0"),
            "abs",
            False,
            set(),
            True,
        )

        self.assertTrue(submitted)
        self.assertEqual(exchange.prices, [Decimal("100.0"), Decimal("99.0")])
        self.assertEqual(order["price"], "99")
        self.assertEqual(order["alo_rejects"], 1)

    def test_refresh_strategy_params_keeps_existing_levels(self) -> None:
        levels = [
            {"side": "buy", "status": "active", "oid": 1, "price": "90", "size": "0.1"},
            {"side": "sell", "status": "active", "oid": 2, "price": "110", "size": "0.1"},
        ]
        row = {
            "position_limit_mode": "abs",
            "min_position_value": "0",
            "max_position_value": "250",
            "avg": "0",
            "trend": "0",
            "gap_rate": "0.01",
            "min_order_value": "10",
            "sz_decimals": 3,
            "levels": levels,
        }
        refresh_grid_row_strategy_params(
            row,
            {"szDecimals": 3},
            Decimal("100"),
            Decimal("-1"),
            Decimal("125"),
        )
        self.assertIs(row["levels"], levels)
        self.assertEqual(row["levels"][0]["oid"], 1)
        self.assertEqual(row["avg_multiplier"], "1.744")
        self.assertEqual(row["topup_buy_gap"], "0.01")
        self.assertEqual(row["topup_sell_gap"], "0.01744")
        self.assertEqual(row["topup_buy_size"], row["base_buy_size"])
        self.assertEqual(row["topup_sell_size"], row["base_sell_size"])

    def test_topup_params_adjust_only_risk_gap(self) -> None:
        buy_favored = grid_avg_topup_params(
            Decimal("0.01"),
            Decimal("0.100"),
            Decimal("0.100"),
            Decimal("1.4"),
            "buy",
            3,
        )
        sell_favored = grid_avg_topup_params(
            Decimal("0.01"),
            Decimal("0.100"),
            Decimal("0.100"),
            Decimal("1.4"),
            "sell",
            3,
        )
        self.assertEqual(buy_favored, (Decimal("0.100"), Decimal("0.100"), Decimal("0.01"), Decimal("0.014")))
        self.assertEqual(sell_favored, (Decimal("0.100"), Decimal("0.100"), Decimal("0.014"), Decimal("0.01")))

    def test_query_summary_displays_live_avg_values(self) -> None:
        row = {
            "position_limit_mode": "abs",
            "min_position_value": "0",
            "max_position_value": "250",
            "avg": "0",
            "gap": "0.05%",
            "gap_rate": "0.0005",
            "base_buy_size": "0.00016",
            "base_sell_size": "0.00016",
            "sz_decimals": 5,
        }
        summary = dict(
            grid_query_avg_summary(
                row,
                {"szDecimals": 5},
                Decimal("-0.002"),
                Decimal("125"),
            )
        )
        self.assertEqual(summary["avg"], "0")
        self.assertEqual(summary["avg_position"], "-125")
        self.assertEqual(summary["avg_multiplier"], "1.744")
        self.assertEqual(summary["avg_side"], "buy")
        self.assertEqual(summary["base_gap"], "0.05% (0.0005)")
        self.assertEqual(summary["topup_gap"], "buy 0.0005 / sell 0.000872")
        self.assertEqual(summary["base_size"], "buy 0.00016 / sell 0.00016")
        self.assertEqual(summary["topup_size"], "buy 0.00016 / sell 0.00016")

    def test_grid_query_rows_hide_cancelled_grid_batches(self) -> None:
        rows = [
            {"type": "grid", "status": "cancelled", "network": "mainnet", "account": "0xabc", "coin": "BTC"},
            {"type": "grid", "status": "active", "network": "mainnet", "account": "0xabc", "coin": "BTC"},
            {"type": "trail", "status": "active", "network": "mainnet", "account": "0xabc", "coin": "BTC"},
        ]

        self.assertEqual(
            grid_query_rows(rows, "mainnet", "0xabc", "BTC"),
            [rows[1]],
        )

    def test_grid_account_legacy_pause_total_spans_coins_and_dexes(self) -> None:
        rows = [
            {
                "type": "grid", "status": "active", "network": "mainnet", "account": "0xAbC",
                "coin": "BTC", "levels": [{"status": "legacy_pause"}, {"status": "active"}],
            },
            {
                "type": "grid", "status": "active", "network": "mainnet", "account": "0xabc",
                "coin": "xyz:SPCX", "dex": "xyz",
                "levels": [{"status": "legacy_pause"}, {"status": "legacy_pause"}],
            },
            {
                "type": "grid", "status": "cancelled", "network": "mainnet", "account": "0xabc",
                "coin": "HYPE", "levels": [{"status": "legacy_pause"}],
            },
            {
                "type": "grid", "status": "active", "network": "testnet", "account": "0xabc",
                "coin": "ETH", "levels": [{"status": "legacy_pause"}],
            },
        ]

        self.assertEqual(grid_account_legacy_pause_total(rows, "mainnet", "0xabc"), 3)

    def test_grid_account_metrics_displays_legacy_pause_total(self) -> None:
        with (
            patch(
                "hl_order.unified_account_metrics",
                return_value=(Decimal("0.1"), Decimal("2"), Decimal("8")),
            ),
            patch(
                "hl_order.user_action_rate_limit_metrics",
                return_value={"nRequestsUsed": "1", "nRequestsCap": "2", "deficit": "-1"},
            ),
            patch("hl_order.print_box") as print_box_mock,
        ):
            print_account_metrics(object(), "0xabc", legacy_pause_total=3719)

        self.assertIn(("legacy_pause", "3719"), print_box_mock.call_args.args[1])

    def test_server_batch_rows_display_grid_avg(self) -> None:
        rows = [
            {
                "type": "grid",
                "status": "active",
                "network": "mainnet",
                "account": "0xabc",
                "coin": "BTC",
                "avg": "200",
                "position_limit_mode": "abs",
                "max_position_value": "400",
                "levels": [],
            },
            {
                "type": "trail",
                "status": "active",
                "network": "mainnet",
                "account": "0xabc",
                "coin": "ETH",
                "side": "sell",
                "oid": "123",
            },
        ]

        display_rows = format_server_batch_rows(rows, "mainnet", "0xabc")

        self.assertEqual(display_rows[0]["avg"], "200")
        self.assertEqual(display_rows[1]["avg"], "-")
        self.assertNotIn("mgap", display_rows[0])

    def test_p3_queue_rows_span_matching_account_coins_and_dexes(self) -> None:
        rows = [
            {
                "type": "grid", "status": "active", "network": "mainnet", "account": "0xAbC",
                "coin": "BTC", "levels": [
                    {"side": "buy", "grid_leg": 1, "status": "chain_debt", "price": "60", "size": "1", "chain_debt_at": 10, "p3_queue_seq": 1, "p7_restructure": True},
                    {"side": "sell", "grid_leg": 1, "status": "active", "price": "110", "size": "1"},
                ],
            },
            {
                "type": "grid", "status": "active", "network": "mainnet", "account": "0xabc",
                "coin": "xyz:SPCX", "dex": "xyz", "levels": [
                    {"side": "sell", "grid_leg": 1, "status": "margin", "price": "120", "size": "2", "margin_at": 5, "p3_queue_seq": 2, "last_error": "Insufficient margin", "p6_legacy_pause": True},
                ],
            },
            {
                "type": "grid", "status": "active", "network": "mainnet", "account": "0xabc",
                "coin": "JPY", "levels": [
                    {"side": "buy", "grid_leg": 1, "status": "chain_debt", "price": "163.83", "size": "0.16", "chain_debt_at": 12, "p3_queue_seq": 3, "birth_source": "p8_partial_debt"},
                ],
            },
            {
                "type": "grid", "status": "active", "network": "mainnet", "account": "0xabc",
                "coin": "HYPE", "levels": [
                    {"side": "buy", "grid_leg": 0, "status": "chain_debt", "price": "54", "size": "1", "chain_debt_at": 13, "p3_queue_seq": 4, "p9_restore": True},
                ],
            },
            {
                "type": "grid", "status": "active", "network": "testnet", "account": "0xabc",
                "coin": "ETH", "levels": [{"status": "chain_debt", "side": "buy"}],
            },
        ]

        display_rows = format_p3_queue_rows(rows, "mainnet", "0xabc")

        self.assertEqual([(row["coin"], row["status"], row["source"]) for row in display_rows], [
            ("BTC", "chain_debt", "历史来源 P5重整；最近入队原因未记录"),
            ("xyz:SPCX", "margin", "历史来源 历史暂停恢复；最近入队原因未记录"),
            ("JPY", "chain_debt", "历史来源 P8余量恢复；最近入队原因未记录"),
            ("HYPE", "chain_debt", "历史来源 P7；最近入队原因未记录"),
        ])
        self.assertEqual([row["seq"] for row in display_rows], ["1", "2", "3", "4"])
        self.assertEqual(display_rows[0]["price"], "60.00")
        self.assertEqual(display_rows[1]["error"], "Insufficient margin")

        btc_rows = format_p3_queue_rows(
            rows,
            "mainnet",
            "0xabc",
            "BTC",
            {"missing-chain": "1"},
        )
        self.assertEqual(len(btc_rows), 1)
        self.assertEqual(btc_rows[0]["coin"], "BTC")
        self.assertEqual(btc_rows[0]["source"], "历史来源 P5重整；最近入队原因未记录")
        self.assertEqual(btc_rows[0]["iteration"], "0")
        self.assertEqual(btc_rows[0]["value"], "60.00")

    def test_grid_plan_persists_base_and_effective_values(self) -> None:
        class FakeInfo:
            def user_state(self, account: str, dex: str = "") -> dict:
                return {
                    "assetPositions": [
                        {"position": {"coin": "BTC", "szi": "1.5", "positionValue": "150"}}
                    ]
                }

        args = Namespace(
            trend=None,
            gap=["0.5%"],
            grid_min="10",
            grid_position_limit_mode="long",
            grid_position_min_value="100",
            grid_position_limit_value="400",
            grid_avg="200",
            resolved_grid_gap_spec=None,
            network="mainnet",
            coin="BTC",
        )
        plans = build_grid_orders(
            args,
            FakeInfo(),
            "account",
            "",
            None,
            "BTC",
            {"szDecimals": 3},
            Decimal("400"),
            Decimal("100"),
            Decimal("0.05"),
        )
        self.assertEqual(plans[0]["grid_avg_multiplier"], Decimal("1.744"))
        self.assertEqual(plans[0]["grid_base_gap"], Decimal("0.005"))
        self.assertEqual(plans[0]["grid_gap"], Decimal("0.005"))
        self.assertEqual(plans[0]["grid_effective_gap"], Decimal("0.008720"))
        self.assertEqual(plans[0]["grid_buy_size"], Decimal("0.101"))
        self.assertEqual(plans[0]["grid_sell_size"], Decimal("0.101"))
        self.assertEqual(plans[0]["grid_topup_buy_size"], Decimal("0.101"))
        self.assertEqual(plans[0]["grid_topup_sell_size"], Decimal("0.101"))
        self.assertEqual(plans[0]["grid_topup_buy_gap"], Decimal("0.005"))
        self.assertEqual(plans[0]["grid_topup_sell_gap"], Decimal("0.008720"))

        statuses = [{"resting": {"oid": index + 1}} for index in range(len(plans))]
        row = build_grid_batch_row(
            args,
            "account",
            "BTC",
            "",
            {"szDecimals": 3},
            plans,
            statuses,
            Decimal("400"),
            Decimal("0.05"),
        )
        self.assertEqual(row["avg"], "200")
        self.assertEqual(row["gap_rate"], "0.005")
        self.assertEqual(row["effective_gap_rate"], "0.00872")
        self.assertEqual(row["base_buy_size"], "0.101")
        self.assertEqual(row["buy_size"], "0.101")
        self.assertEqual(row["sell_size"], "0.101")
        self.assertEqual(row["topup_buy_size"], "0.101")
        self.assertEqual(row["topup_sell_size"], "0.101")
        self.assertEqual(row["topup_buy_gap"], "0.005")
        self.assertEqual(row["topup_sell_gap"], "0.00872")

    def test_far_topup_and_reverting_replacement_use_avg_skew(self) -> None:
        row = {
            "gap_rate": "0.01",
            "effective_gap_rate": "0.014",
            "min_order_value": "1",
            "sz_decimals": 3,
            "base_buy_size": "0.100",
            "base_sell_size": "0.100",
            "topup_buy_size": "0.140",
            "topup_sell_size": "0.100",
            "topup_buy_gap": "0.01",
            "topup_sell_gap": "0.014",
            "avg_favored_side": "buy",
            "levels": [
                {
                    "side": "buy",
                    "status": "active",
                    "oid": 1,
                    "is_buy": True,
                    "price": "89",
                    "size": "0.100",
                },
                {
                    "side": "sell",
                    "status": "active",
                    "oid": 2,
                    "is_buy": False,
                    "price": "110",
                    "size": "0.100",
                },
            ],
        }
        asset = {"szDecimals": 3}

        topup = next_depth_order(
            row,
            "BTC",
            asset,
            "buy",
            Decimal("100"),
            Decimal("-1"),
            Decimal("100"),
            Decimal("250"),
            "abs",
        )
        self.assertIsNotNone(topup)
        self.assertEqual(topup["size"], "0.1")
        self.assertEqual(topup["plan"]["grid_gap"], Decimal("0.01"))

        sell_topup = next_depth_order(
            row,
            "BTC",
            asset,
            "sell",
            Decimal("100"),
            Decimal("-1"),
            Decimal("100"),
            Decimal("250"),
            "abs",
        )
        self.assertIsNotNone(sell_topup)
        self.assertEqual(sell_topup["size"], "0.1")
        self.assertEqual(sell_topup["plan"]["grid_gap"], Decimal("0.014"))

        replacement = replacement_order_from_fill(
            row,
            "BTC",
            asset,
            Decimal("90"),
            True,
            Decimal("-1"),
            Decimal("100"),
            Decimal("250"),
            "abs",
        )
        self.assertIsNotNone(replacement)
        self.assertEqual(replacement["size"], "0.1")
        self.assertEqual(replacement["plan"]["grid_gap"], Decimal("0.04605170185988092"))

        reverting_replacement = replacement_order_from_fill(
            row,
            "BTC",
            asset,
            Decimal("110"),
            False,
            Decimal("-1"),
            Decimal("100"),
            Decimal("250"),
            "abs",
        )
        self.assertIsNotNone(reverting_replacement)
        self.assertEqual(reverting_replacement["size"], "0.1")
        self.assertEqual(reverting_replacement["plan"]["grid_gap"], Decimal("0.01"))

        row["levels"][0]["price"] = "69"
        near_orders = near_grid_orders_if_stale(
            row,
            "BTC",
            asset,
            "buy",
            Decimal("100"),
            Decimal("-1"),
            "abs",
        )
        self.assertEqual(len(near_orders), 1)
        self.assertEqual(near_orders[0]["price"], "85")
        self.assertEqual(near_orders[0]["size"], "0.1")
        self.assertEqual(near_orders[0]["plan"]["grid_gap"], Decimal("0.01"))

        row["levels"][1]["price"] = "130"
        add_risk_near_orders = near_grid_orders_if_stale(
            row,
            "BTC",
            asset,
            "sell",
            Decimal("100"),
            Decimal("-1"),
            "abs",
        )
        self.assertEqual(add_risk_near_orders, [])

    def test_p2_replacement_expands_gap_only_when_adding_to_position_over_ten_usdc(self) -> None:
        row = {
            "gap_rate": "0.01",
            "min_order_value": "1",
            "base_buy_size": "1",
            "base_sell_size": "1",
            "levels": [],
        }
        asset = {"szDecimals": 2, "maxLeverage": 20}

        add_to_short = replacement_order_from_fill(
            row, "BTC", asset, Decimal("90"), True,
            Decimal("-1"), Decimal("100"), Decimal("250"), "abs",
        )
        self.assertIsNotNone(add_to_short)
        self.assertEqual(add_to_short["side"], "sell")
        self.assertEqual(add_to_short["plan"]["grid_gap"], Decimal("0.04605170185988092"))
        self.assertEqual(add_to_short["p2_replacement_gap_multiplier"], "4.605170185988092")
        self.assertEqual(add_to_short["price"], "94.145")

        leveraged_add = replacement_order_from_fill(
            row, "BTC", asset, Decimal("90"), True,
            Decimal("-1"), Decimal("100"), Decimal("250"), "abs",
            Decimal("6.76"),
        )
        self.assertIsNotNone(leveraged_add)
        expected_multiplier = p2_dynamic_gap_multiplier(Decimal("100"), Decimal("6.76"))
        self.assertAlmostEqual(
            float(leveraged_add["p2_replacement_gap_multiplier"]),
            float(expected_multiplier),
            places=12,
        )
        self.assertEqual(leveraged_add["p2_replacement_unified_leverage"], "6.76")
        self.assertEqual(leveraged_add["p2_replacement_account_leverage_source"], "account_snapshot")

        reduce_short = replacement_order_from_fill(
            row, "BTC", asset, Decimal("90"), False,
            Decimal("-1"), Decimal("100"), Decimal("250"), "abs",
        )
        self.assertIsNotNone(reduce_short)
        self.assertEqual(reduce_short["side"], "buy")
        self.assertEqual(reduce_short["plan"]["grid_gap"], Decimal("0.01"))

        add_small_short = replacement_order_from_fill(
            row, "BTC", asset, Decimal("90"), True,
            Decimal("-1"), Decimal("10"), Decimal("250"), "abs",
        )
        self.assertIsNotNone(add_small_short)
        self.assertEqual(add_small_short["plan"]["grid_gap"], Decimal("0.01"))

    def test_lifecycle_p2_uses_one_shot_dynamic_gap_and_is_idempotent(self) -> None:
        source = {
            "oid": 123,
            "side": "buy",
            "is_buy": True,
            "status": "filled",
            "replacement_pending": True,
            "grid_leg": 0,
            "iteration": 0,
            "fill": {"px": "90", "sz": "1"},
            "price": "90",
            "size": "1",
        }
        row = {
            "gap_rate": "0.01",
            "min_order_value": "10",
            "base_buy_size": "1",
            "base_sell_size": "1",
            "levels": [source],
        }
        ctx = {
            "coin": "BTC",
            "asset": {"szDecimals": 2, "maxLeverage": 20},
            "exchange": object(),
            "now": 123,
            "position_size": Decimal("-1"),
            "position_value": Decimal("100"),
            "unified_account_leverage": Decimal("6.76"),
            "current_mid": Decimal("90"),
            "best_bid": Decimal("89.99"),
            "best_ask": Decimal("90.01"),
            "open_orders": [],
            "open_oids": set(),
            "fills_by_oid": {},
        }
        submit_calls = []

        def submit_once(_exchange, _coin, order, *_args, **_kwargs):
            order.update(status="active", oid=456)
            submit_calls.append(order)
            return "submitted"

        with patch("trail_worker.audit_grid_action"), \
             patch("trail_worker.lifecycle_ensure_context_book"), \
             patch("trail_worker.lifecycle_submit_order", side_effect=submit_once):
            count, changed = lifecycle_process_fills(row, ctx, {})

            self.assertEqual(count, 1)
            self.assertTrue(changed)
            self.assertEqual(len(row["levels"]), 1)
            child = row["levels"][0]
            self.assertEqual(child["side"], "sell")
            expected_multiplier = p2_dynamic_gap_multiplier(
                Decimal("100"), Decimal("6.76")
            )
            expected_gap = Decimal("0.01") * expected_multiplier
            self.assertEqual(child["price"], "107.38")
            self.assertEqual(child["plan"]["grid_gap"], expected_gap)
            self.assertEqual(child["p2_replacement_base_gap_rate"], "0.01")
            self.assertEqual(Decimal(child["p2_replacement_effective_gap_rate"]), expected_gap)
            self.assertEqual(Decimal(child["p2_replacement_gap_multiplier"]), expected_multiplier)
            self.assertEqual(child["p2_replacement_position_value_at_creation"], "100")
            self.assertEqual(child["p2_replacement_unified_leverage"], "6.76")
            self.assertEqual(
                Decimal(child["p2_replacement_account_leverage_multiplier"]),
                Decimal("0.62") * Decimal("6.76"),
            )
            self.assertEqual(row["gap_rate"], "0.01")

            ctx["open_oids"] = {456}
            count, changed = lifecycle_process_fills(row, ctx, {})

        self.assertEqual(count, 0)
        self.assertFalse(changed)
        self.assertEqual(len(submit_calls), 1)

    def test_lifecycle_p2_keeps_base_gap_for_reduction_and_ten_usdc_boundary(self) -> None:
        row = {"gap_rate": "0.01", "min_order_value": "10"}
        asset = {"szDecimals": 2, "maxLeverage": 20}
        reduce_short = {
            "side": "sell",
            "is_buy": False,
            "fill": {"px": "90", "sz": "1"},
        }
        reducing_child = lifecycle_replacement_from_fill(
            row, "BTC", asset, reduce_short, Decimal("-1"), Decimal("100")
        )
        self.assertIsNotNone(reducing_child)
        self.assertEqual(reducing_child["plan"]["grid_gap"], Decimal("0.01"))
        self.assertEqual(reducing_child["p2_replacement_gap_multiplier"], "1")

        add_short = {
            "side": "buy",
            "is_buy": True,
            "fill": {"px": "90", "sz": "1"},
        }
        boundary_child = lifecycle_replacement_from_fill(
            row, "BTC", asset, add_short, Decimal("-1"), Decimal("10")
        )
        self.assertIsNotNone(boundary_child)
        self.assertEqual(boundary_child["plan"]["grid_gap"], Decimal("0.01"))
        self.assertEqual(boundary_child["p2_replacement_gap_multiplier"], "1")

        fallback_child = lifecycle_replacement_from_fill(
            row, "BTC", asset, add_short, Decimal("-1"), Decimal("100")
        )
        self.assertIsNotNone(fallback_child)
        self.assertEqual(
            fallback_child["plan"]["grid_gap"],
            Decimal("0.01") * p2_dynamic_gap_multiplier(Decimal("100"), Decimal("1")),
        )
        self.assertEqual(
            fallback_child["p2_replacement_account_leverage_multiplier"], "1"
        )
        self.assertEqual(
            fallback_child["p2_replacement_account_leverage_source"],
            "fallback_unavailable",
        )

    def test_p2_account_leverage_multiplier_uses_point_six_two_times_leverage(self) -> None:
        position_factor = p2_dynamic_gap_multiplier(Decimal("100"), Decimal("1"))
        low_leverage_factor = p2_dynamic_gap_multiplier(Decimal("100"), Decimal("1.5"))
        leveraged_factor = p2_dynamic_gap_multiplier(Decimal("100"), Decimal("2"))
        high_leverage_factor = p2_dynamic_gap_multiplier(Decimal("100"), Decimal("6.76"))
        self.assertAlmostEqual(float(position_factor), 4.605170185988092, places=12)
        self.assertEqual(low_leverage_factor, position_factor)
        self.assertEqual(leveraged_factor, position_factor * Decimal("1.24"))
        self.assertEqual(high_leverage_factor, position_factor * Decimal("4.1912"))

    def test_unified_account_leverage_uses_all_unique_dex_collateral_tokens(self) -> None:
        spot_state = {
            "balances": [
                {"token": 0, "coin": "USDC", "total": "100"},
                {"token": 1, "coin": "USDT", "total": "200"},
                {"token": 2, "coin": "USD", "total": "300"},
            ]
        }
        states = {
            "": {"crossMarginSummary": {"totalNtlPos": "200"}},
            "xyz": {"crossMarginSummary": {"totalNtlPos": "100"}},
            "other": {"crossMarginSummary": {"totalNtlPos": "0"}},
        }
        leverage = unified_account_leverage_from_snapshots(
            spot_state, states, {0, 1, 2, 2}
        )
        self.assertEqual(leverage, Decimal("0.5"))

    def test_lifecycle_unified_account_leverage_is_cached_per_account(self) -> None:
        class FakeInfo:
            def __init__(self):
                self.calls = []

            def perp_dexs(self):
                self.calls.append(("perp_dexs",))
                return [{}, {"name": "xyz"}]

            def user_state(self, account, dex=""):
                self.calls.append(("user_state", dex))
                notional = "100" if dex == "xyz" else "200"
                return {"crossMarginSummary": {"totalNtlPos": notional}}

            def meta(self, dex=""):
                self.calls.append(("meta", dex))
                return {"collateralToken": 1 if dex == "xyz" else 0}

            def spot_user_state(self, account):
                self.calls.append(("spot_user_state",))
                return {"balances": [
                    {"token": 0, "total": "100"},
                    {"token": 1, "total": "200"},
                ]}

        info = FakeInfo()
        ctx = {"network": "mainnet", "account": "0xAbC", "info": info}
        cache = {}
        first = lifecycle_unified_account_leverage(ctx, cache)
        second = lifecycle_unified_account_leverage(ctx, cache)
        self.assertEqual(first, Decimal("1"))
        self.assertEqual(second, first)
        self.assertEqual(sum(call[0] == "user_state" for call in info.calls), 2)
        self.assertEqual(sum(call[0] == "meta" for call in info.calls), 2)
        self.assertEqual(sum(call[0] == "spot_user_state" for call in info.calls), 1)

    def test_p2_dynamic_gap_controls_outward_retry_and_alo_spacing(self) -> None:
        dynamic = {
            "side": "sell",
            "is_buy": False,
            "status": "active",
            "price": "100",
            "p2_replacement_effective_gap_rate": "0.04",
            "p2_replacement_gap_multiplier": "4",
        }
        row = {
            "gap_rate": "0.01",
            "grid_gap_formula_version": 4,
            "levels": [
                {"side": "sell", "status": "active", "price": "103.5"},
                dynamic,
            ],
        }

        self.assertEqual(next_outward_grid_price(row, {"szDecimals": 2}, dynamic), Decimal("104"))
        self.assertTrue(lifecycle_active_price_too_close(
            row, "sell", Decimal("100"), exclude=dynamic,
        ))

    def test_long_multiplier_is_asymptotic_to_position_bounds(self) -> None:
        cases = (
            ("50", "1E+9", "buy"),
            ("100", "1E+9", "buy"),
            ("150", "1.744", "buy"),
            ("175", "1.456", "buy"),
            ("200", "1", None),
            ("250", "1.456", "sell"),
            ("300", "1.744", "sell"),
            ("400", "1E+9", "sell"),
            ("500", "1E+9", "sell"),
        )
        for position_value, expected_multiplier, expected_side in cases:
            multiplier, side, current = grid_avg_multiplier(
                "long",
                Decimal("100"),
                Decimal("400"),
                Decimal("200"),
                Decimal("1"),
                Decimal(position_value),
            )
            self.assertEqual(multiplier, Decimal(expected_multiplier))
            self.assertEqual(side, expected_side)
            self.assertEqual(current, Decimal(position_value))

    def test_short_uses_short_inventory_as_positive_policy_value(self) -> None:
        low_multiplier, low_side, low_current = grid_avg_multiplier(
            "short",
            Decimal("100"),
            Decimal("400"),
            Decimal("200"),
            Decimal("-1"),
            Decimal("100"),
        )
        high_multiplier, high_side, high_current = grid_avg_multiplier(
            "short",
            Decimal("100"),
            Decimal("400"),
            Decimal("200"),
            Decimal("-1"),
            Decimal("400"),
        )
        self.assertEqual((low_multiplier, low_side, low_current), (Decimal("1E+9"), "sell", Decimal("100")))
        self.assertEqual((high_multiplier, high_side, high_current), (Decimal("1E+9"), "buy", Decimal("400")))

    def test_abs_bounds_allow_negative_average(self) -> None:
        self.assertEqual(
            grid_avg_bounds("abs", Decimal("0"), Decimal("300")),
            (Decimal("-300"), Decimal("300")),
        )

    def test_limit_bounds_use_signed_position_values(self) -> None:
        self.assertEqual(
            grid_avg_bounds("limit", Decimal("-200"), Decimal("400")),
            (Decimal("-200"), Decimal("400")),
        )
        self.assertEqual(
            grid_limit_display(
                {
                    "position_limit_mode": "limit",
                    "min_position_value": "-200",
                    "max_position_value": "400",
                }
            ),
            "limit -200 400",
        )

    def test_initial_limit_plan_keeps_signed_projection_after_crossing_zero(self) -> None:
        class FakeInfo:
            def user_state(self, account: str, dex: str = "") -> dict:
                return {"assetPositions": [{"position": {"coin": "BTC", "szi": "5", "positionValue": "50"}}]}

        args = Namespace(
            trend=None,
            gap=["1%"],
            grid_min="30",
            grid_position_limit_mode="limit",
            grid_position_min_value="-100",
            grid_avg=None,
            resolved_grid_gap_spec=None,
            network="mainnet",
            coin="BTC",
        )

        plans = build_grid_orders(
            args,
            FakeInfo(),
            "account",
            "",
            None,
            "BTC",
            {"szDecimals": 2},
            Decimal("100"),
            Decimal("10"),
            Decimal("0.05"),
        )

        sell_notional = Decimal("50")
        sell_count = 0
        for plan in plans:
            if plan["is_buy"]:
                continue
            sell_notional -= plan["notional"]
            sell_count += 1
        self.assertLess(sell_count, 10)
        self.assertGreaterEqual(sell_notional, Decimal("-100"))

    def test_worker_limit_projection_rejects_after_crossing_zero_and_lower_bound(self) -> None:
        entries = [
            {"is_buy": False, "price": "60", "size": "1"},
            {"is_buy": False, "price": "60", "size": "1"},
            {"is_buy": False, "price": "60", "size": "1"},
        ]

        projected = grid_entries_fit_within_max(
            entries,
            "sell",
            Decimal("5"),
            Decimal("50"),
            Decimal("100"),
            "limit",
            Decimal("-100"),
        )

        self.assertIsNone(projected)

    def test_limit_allows_only_orders_inside_or_toward_signed_range(self) -> None:
        self.assertTrue(
            grid_order_allowed_by_max(
                Decimal("1"),
                Decimal("250"),
                False,
                Decimal("40"),
                Decimal("400"),
                "limit",
                Decimal("200"),
            )
        )
        self.assertFalse(
            grid_order_allowed_by_max(
                Decimal("1"),
                Decimal("250"),
                False,
                Decimal("60"),
                Decimal("400"),
                "limit",
                Decimal("200"),
            )
        )

    def test_limit_outside_range_cannot_cross_beyond_opposite_bound(self) -> None:
        self.assertFalse(
            grid_order_allowed_by_max(
                Decimal("-1"), Decimal("150"), True, Decimal("300"), Decimal("100"), "limit", Decimal("-100")
            )
        )
        self.assertFalse(
            grid_order_allowed_by_max(
                Decimal("1"), Decimal("150"), False, Decimal("300"), Decimal("100"), "limit", Decimal("-100")
            )
        )
        self.assertTrue(
            grid_order_allowed_by_max(
                Decimal("-3"),
                Decimal("300"),
                True,
                Decimal("50"),
                Decimal("400"),
                "limit",
                Decimal("200"),
            )
        )
        self.assertFalse(
            grid_order_allowed_by_max(
                Decimal("-3"),
                Decimal("300"),
                False,
                Decimal("50"),
                Decimal("400"),
                "limit",
                Decimal("200"),
            )
        )

    def test_limit_cross_zero_range_does_not_force_reduce_only(self) -> None:
        self.assertFalse(grid_order_should_reduce_only(Decimal("1"), False, "limit"))
        self.assertFalse(grid_order_should_reduce_only(Decimal("-1"), True, "limit"))

    def test_avg_size_pair_keeps_base_sizes(self) -> None:
        self.assertEqual(
            grid_avg_size_pair(Decimal("0.002"), Decimal("0.002"), Decimal("1.2"), "buy", 3),
            (Decimal("0.002"), Decimal("0.002")),
        )
        self.assertEqual(
            grid_avg_size_pair(Decimal("0.002"), Decimal("0.002"), Decimal("1.4"), "buy", 3),
            (Decimal("0.002"), Decimal("0.002")),
        )


if __name__ == "__main__":
    unittest.main()
