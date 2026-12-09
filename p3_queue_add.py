#!/usr/bin/env python3
"""Manually enqueue one P3 economic chain per price in an inclusive ladder.

Example:
  ./p3_queue_add.py xyz:ANT Sell Start_Price=115.25 \
      Size=0.14 Ladder=0.05 End_Price=115.75 --dry-run

This command only changes server_batch.json. It never submits or cancels an
exchange order; the normal worker later handles the queued P3 entries.
"""

from __future__ import annotations

import json
import os
import shutil
import sys
import uuid
from copy import deepcopy
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any


PROJECT_DIR = Path(__file__).resolve().parent
os.chdir(PROJECT_DIR)
sys.path.insert(0, str(PROJECT_DIR))
if Path("/var/lib/simple-hyper").is_dir():
    # Never silently fall back to a project-local server_batch.json on Ubuntu.
    os.environ.setdefault("SIMPLE_HYPER_STATE_DIR", "/var/lib/simple-hyper")

from simple_hyper.runtime import ensure_local_venv  # noqa: E402

ensure_local_venv(__file__)

from hl_order import (  # noqa: E402
    DEFAULT_SLIPPAGE,
    SERVER_BATCH_LOCK_PATH,
    SERVER_BATCH_PATH,
    build_grid_limit_order_plan,
    decimal_or_none,
    decimal_to_plain,
    grid_size_for_min_notional,
    load_server_batch,
    save_server_batch,
    server_batch_lock,
)
from simple_hyper.order_specs import (  # noqa: E402
    MIN_NOTIONAL,
    canonical_coin_input,
    coin_dex,
    resolve_perp_asset,
    rounded_perp_price,
)
from trail_worker import (  # noqa: E402
    economic_chain_id,
    fixed_grid_gap_fields,
    lifecycle_prepare_economic_chain_ids,
    audit_grid_action,
)


MAX_LADDER_ENTRIES = 500
REQUIRED_FIELDS = {
    "coin",
    "direction",
    "start_price",
    "size",
    "ladder",
    "end_price",
}
ACTIVE_LEVEL_STATUSES = {
    "active",
    "pending",
    "pending_cancel",
    "margin",
    "chain_debt",
}
TERMINAL_LEVEL_STATUSES = {
    "cancelled",
    "discarded",
    "filled",
    "replaced",
    "done",
}


def usage() -> str:
    return (
        "Usage: p3_queue_add.py COIN Buy|Sell "
        "Start_Price=PRICE Size=SIZE Ladder=STEP End_Price=PRICE "
        "[--dry-run] [--allow-duplicates]\n"
        "Example: p3_queue_add.py xyz:ANT Sell Start_Price=115.25 "
        "Size=0.14 Ladder=0.05 End_Price=115.75\n"
        "For compatibility, coin=... Direction=... is also accepted."
    )


def parse_args(argv: list[str]) -> tuple[dict[str, str], bool, bool]:
    if any(arg in {"-h", "--help"} for arg in argv):
        print(usage())
        raise SystemExit(0)

    dry_run = "--dry-run" in argv
    allow_duplicates = "--allow-duplicates" in argv
    fields: dict[str, str] = {}
    positional: list[str] = []
    for token in argv:
        if token in {"--dry-run", "--allow-duplicates"}:
            continue
        if "=" not in token:
            positional.append(token)
            continue
        key, value = token.split("=", 1)
        normalized_key = key.strip().lower().replace("-", "_")
        if normalized_key not in REQUIRED_FIELDS:
            raise ValueError(f"Unknown argument key: {key!r}\n{usage()}")
        if normalized_key in fields:
            raise ValueError(f"Duplicate argument: {key!r}")
        if not value.strip():
            raise ValueError(f"Empty value for {key!r}")
        fields[normalized_key] = value.strip()

    if positional:
        if len(positional) != 2:
            raise ValueError(f"Provide exactly COIN and Direction as the first two positional arguments\n{usage()}")
        for key, value in zip(("coin", "direction"), positional):
            if key in fields:
                raise ValueError(f"{key} was provided both positionally and as key=value")
            fields[key] = value

    missing = REQUIRED_FIELDS - fields.keys()
    if missing:
        raise ValueError(f"Missing fields: {', '.join(sorted(missing))}\n{usage()}")
    return fields, dry_run, allow_duplicates


def confirm_twice(
    coin: str,
    side: str,
    prices: list[Decimal],
    size: Decimal,
    ladder: Decimal,
    dry_run: bool,
) -> bool:
    """Require two deliberate terminal confirmations for every queue command."""
    if not sys.stdin.isatty():
        raise RuntimeError("Two interactive confirmations are required; run this command from a terminal")
    mode = "dry-run preview only" if dry_run else "write P3 queue state"
    print(
        f"Plan: {mode}; coin={coin}; direction={side}; entries={len(prices)}; "
        f"price={decimal_to_plain(prices[0])}..{decimal_to_plain(prices[-1])}; "
        f"ladder={decimal_to_plain(ladder)}; size={decimal_to_plain(size)}"
    )
    try:
        first = input("确认 1/2：继续请输入 YES：").strip()
        if first.casefold() != "yes":
            print("Cancelled; no changes made.")
            return False
        second = input(f"确认 2/2：再次输入币种 {coin}：").strip()
        if second.casefold() != coin.casefold():
            print("Cancelled; coin confirmation did not match. No changes made.")
            return False
    except (EOFError, KeyboardInterrupt):
        print("\nCancelled; no changes made.")
        return False
    return True


def parse_decimal(fields: dict[str, str], key: str) -> Decimal:
    try:
        value = Decimal(fields[key])
    except (InvalidOperation, KeyError) as exc:
        raise ValueError(f"{key} must be a decimal number") from exc
    if not value.is_finite():
        raise ValueError(f"{key} must be finite")
    return value


def build_prices(start: Decimal, end: Decimal, ladder: Decimal) -> list[Decimal]:
    if start <= 0 or end <= 0:
        raise ValueError("Start_Price and End_Price must be positive")
    if ladder <= 0:
        raise ValueError("Ladder must be a positive price step")
    distance = abs(end - start)
    if distance == 0:
        return [start]
    intervals = distance / ladder
    if intervals != intervals.to_integral_value():
        raise ValueError("End_Price must be reachable from Start_Price by whole Ladder steps")
    count = int(intervals) + 1
    if count > MAX_LADDER_ENTRIES:
        raise ValueError(f"Ladder would create {count} entries; limit is {MAX_LADDER_ENTRIES}")
    signed_step = ladder if end > start else -ladder
    return [start + signed_step * index for index in range(count)]


def read_account_address() -> str:
    for key in ("account_address", "ACCOUNT_ADDRESS"):
        value = os.environ.get(key)
        if value and value.strip():
            return value.strip()
    env_path = PROJECT_DIR / ".env"
    if env_path.exists():
        for raw in env_path.read_text(encoding="utf-8").splitlines():
            line = raw.strip()
            if line and not line.startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                if key.strip().lower() == "account_address":
                    value = value.strip().strip('"').strip("'")
                    if value:
                        return value
    raise ValueError("account_address is missing from .env or environment")


def make_read_only_info(dex: str) -> Any:
    from hyperliquid.info import Info
    from hyperliquid.utils import constants

    base_url = constants.MAINNET_API_URL
    perp_dexs = ["", dex] if dex else None
    return Info(base_url, skip_ws=True, timeout=10, perp_dexs=perp_dexs)


def canonical_grid_coin(raw_coin: Any, dex: str) -> str:
    coin = canonical_coin_input(str(raw_coin or ""))
    if dex and ":" not in coin:
        return f"{dex.lower()}:{coin.upper()}"
    return coin.upper()


def matching_grids(
    rows: list[dict[str, Any]], coin: str, dex: str, account: str
) -> list[dict[str, Any]]:
    canonical = canonical_grid_coin(coin, dex)
    found = []
    for row in rows:
        if row.get("type") != "grid" or str(row.get("network") or "mainnet") != "mainnet":
            continue
        row_account = str(row.get("account") or "").strip().lower()
        if row_account and row_account != account.lower():
            continue
        if canonical_grid_coin(row.get("coin") or row.get("raw_coin"), dex) == canonical:
            found.append(row)
    return found


def new_grid_row(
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
    grid_id = f"{now}-grid-mainnet-{uuid.uuid4().hex[:8]}"
    return {
        "id": grid_id,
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


def next_global_p3_seq(rows: list[dict[str, Any]]) -> int:
    maximum = -1
    for row in rows:
        if row.get("type") != "grid":
            continue
        for entry in row.get("levels") or []:
            if not isinstance(entry, dict) or entry.get("status") not in {"margin", "chain_debt"}:
                continue
            try:
                maximum = max(maximum, int(entry.get("p3_queue_seq")))
            except (TypeError, ValueError):
                continue
    return maximum + 1


def order_matches(entry: dict[str, Any], side: str, price: Decimal, size: Decimal) -> bool:
    status = str(entry.get("status") or "").lower()
    if status in TERMINAL_LEVEL_STATUSES or status not in ACTIVE_LEVEL_STATUSES:
        return False
    entry_side = str(entry.get("side") or "").lower()
    entry_price = decimal_or_none(entry.get("price", entry.get("limit_px")))
    entry_size = decimal_or_none(entry.get("size"))
    return entry_side == side and entry_price == price and entry_size == size


def has_exact_exchange_order(
    orders: list[dict[str, Any]], coin: str, dex: str,
    side: str, price: Decimal, size: Decimal,
) -> bool:
    target_coin = canonical_grid_coin(coin, dex)
    for order in orders:
        order_coin = canonical_grid_coin(order.get("coin"), dex)
        order_side = "buy" if str(order.get("side") or "").lower() in {"b", "buy"} else "sell"
        order_price = decimal_or_none(order.get("limitPx", order.get("limit_px")))
        order_size = decimal_or_none(order.get("sz", order.get("size")))
        if (order_coin, order_side, order_price, order_size) == (target_coin, side, price, size):
            return True
    return False


def make_entry(
    row: dict[str, Any], coin: str, side: str, price: Decimal, size: Decimal,
    seq: int, created_at: int, batch_id: str,
) -> dict[str, Any]:
    is_buy = side == "buy"
    plan = build_grid_limit_order_plan(
        coin, is_buy, size, price, {"szDecimals": int(row["sz_decimals"])},
        False, "manual-p3-seed",
    )
    plan["grid_gap"] = Decimal(str(row["gap_rate"]))
    entry = {
        "side": side,
        "status": "chain_debt",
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
        "manual_p3_created_at": created_at,
        "created_at": created_at,
        "chain_debt_at": created_at,
        "p3_queue_seq": seq,
        "p3_queue_reason": "终端手动新增 P3 经济链",
    }
    economic_chain_id(row, entry)
    return entry


def backup_state(path: Path, now: datetime) -> Path | None:
    if not path.exists():
        return None
    backup_dir = path.parent / "backups" / "manual-p3"
    backup_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(backup_dir, 0o750)
    stamp = now.strftime("%Y%m%dT%H%M%S.%fZ")
    target = backup_dir / f"server_batch.{stamp}.json"
    shutil.copy2(path, target)
    os.chmod(target, 0o640)
    return target


def main(argv: list[str] | None = None) -> int:
    fields, dry_run, allow_duplicates = parse_args(list(sys.argv[1:] if argv is None else argv))
    raw_coin = canonical_coin_input(fields["coin"])
    dex = coin_dex(raw_coin)
    direction = fields["direction"].strip().lower()
    if direction not in {"buy", "sell"}:
        raise ValueError("Direction must be Buy or Sell")
    side = direction
    start = parse_decimal(fields, "start_price")
    end = parse_decimal(fields, "end_price")
    size = parse_decimal(fields, "size")
    ladder = parse_decimal(fields, "ladder")
    if size <= 0:
        raise ValueError("Size must be positive")
    prices = build_prices(start, end, ladder)

    account = read_account_address()
    info = make_read_only_info(dex)
    coin, asset = resolve_perp_asset(info, raw_coin)
    if asset.get("isDelisted") is True:
        raise ValueError(f"{coin} is marked delisted by exchange metadata")
    sz_decimals = int(asset["szDecimals"])
    size_step = Decimal(1).scaleb(-sz_decimals)
    if size % size_step != 0:
        raise ValueError(
            f"Size {decimal_to_plain(size)} exceeds this coin's size precision "
            f"(szDecimals={sz_decimals})"
        )
    for index, price in enumerate(prices, start=1):
        rounded = rounded_perp_price(price, sz_decimals)
        if rounded != price:
            raise ValueError(
                f"Price #{index} {decimal_to_plain(price)} is not exchange-valid; "
                f"rounded value would be {decimal_to_plain(rounded)}"
            )
        notional = price * size
        if notional < MIN_NOTIONAL:
            raise ValueError(
                f"Price #{index} has order value {decimal_to_plain(notional)} USDC, "
                f"below the {decimal_to_plain(MIN_NOTIONAL)} USDC minimum; size is not auto-adjusted"
            )

    mids = info.all_mids(dex)
    mid = decimal_or_none(mids.get(coin))
    if mid is None:
        mid = decimal_or_none(mids.get(raw_coin))
    if mid is None or not mid.is_finite() or mid <= 0:
        raise ValueError(f"Could not read a valid current mid for {coin}")

    snapshot = load_server_batch(SERVER_BATCH_PATH)
    snapshot_grids = matching_grids(snapshot, coin, dex, account)
    need_new_grid_gap = not snapshot_grids
    gap_fields = (
        fixed_grid_gap_fields(info, account, asset, dex, mid)
        if need_new_grid_gap
        else None
    )
    try:
        exchange_orders = info.open_orders(account, dex=dex)
    except Exception as exc:
        raise RuntimeError(f"Could not read existing exchange orders ({type(exc).__name__}); refusing to enqueue") from exc

    if not confirm_twice(coin, side, prices, size, ladder, dry_run):
        return 0

    now_dt = datetime.now(timezone.utc)
    now = int(now_dt.timestamp())
    batch_id = f"manual-p3-{now}-{uuid.uuid4().hex[:10]}"

    if dry_run:
        candidates = snapshot_grids
        active = [row for row in candidates if row.get("status") == "active"]
        if len(active) > 1:
            raise ValueError("Multiple active Grid rows match; resolve the duplicate configuration first")
        if candidates and not active:
            raise ValueError(
                f"A matching Grid row exists with status={candidates[0].get('status')!r}; "
                "refusing to create another row"
            )
        row = active[0] if active else new_grid_row(
            coin, dex, account, asset, mid, gap_fields or {}, now
        )
        if int(row.get("sz_decimals") or sz_decimals) != sz_decimals:
            raise ValueError("Stored Grid sz_decimals differs from exchange metadata; reconcile before enqueue")
        base_seq = next_global_p3_seq(snapshot)
        seqs = list(range(base_seq + len(prices) - 1, base_seq - 1, -1))
        print(f"DRY RUN: no state written; no orders sent or canceled")
        print(f"coin={coin} side={side} mid={decimal_to_plain(mid)} grid_id={row['id']} new_grid={not bool(active)}")
        print(f"entries={len(prices)} size={decimal_to_plain(size)} seq={seqs[0]}..{seqs[-1]} (P3 processes high seq first)")
        for seq, price in zip(seqs, prices):
            duplicate_state = any(
                order_matches(entry, side, price, size)
                for grid in snapshot_grids
                for entry in grid.get("levels") or []
                if isinstance(entry, dict)
            )
            duplicate_exchange = has_exact_exchange_order(exchange_orders, coin, dex, side, price, size)
            suffix = " DUPLICATE" if duplicate_state or duplicate_exchange else ""
            print(f"  seq={seq} price={decimal_to_plain(price)} size={decimal_to_plain(size)}{suffix}")
        if not allow_duplicates and any(
            order_matches(entry, side, price, size)
            for grid in snapshot_grids
            for entry in grid.get("levels") or []
            for price in prices
            if isinstance(entry, dict)
        ):
            print("Warning: an exact local duplicate exists; apply mode will refuse unless --allow-duplicates is supplied.")
        if not allow_duplicates and any(
            has_exact_exchange_order(exchange_orders, coin, dex, side, price, size)
            for price in prices
        ):
            print("Warning: an exact exchange-order duplicate exists; apply mode will refuse unless --allow-duplicates is supplied.")
        return 0

    if os.geteuid() == 0 and SERVER_BATCH_PATH.parent == Path("/var/lib/simple-hyper"):
        raise PermissionError("Run this command as simplehyper, not root, to preserve runtime file ownership")

    with server_batch_lock(SERVER_BATCH_LOCK_PATH, blocking=False) as acquired:
        if not acquired:
            raise RuntimeError("Grid worker currently holds server_batch.lock; retry after this round finishes")
        rows_before = load_server_batch(SERVER_BATCH_PATH)
        rows = deepcopy(rows_before)
        candidates = matching_grids(rows, coin, dex, account)
        active = [row for row in candidates if row.get("status") == "active"]
        if len(active) > 1:
            raise ValueError("Multiple active Grid rows match; refusing to choose one")
        if candidates and not active:
            statuses = ", ".join(str(row.get("status") or "unknown") for row in candidates)
            raise ValueError(f"Matching Grid row is not active (status: {statuses}); no state changed")
        if active:
            row = active[0]
            if int(row.get("sz_decimals") or sz_decimals) != sz_decimals:
                raise ValueError("Stored Grid sz_decimals differs from exchange metadata; no state changed")
            if decimal_or_none(row.get("gap_rate")) is None or decimal_or_none(row.get("gap_rate")) <= 0:
                raise ValueError("Active Grid has no valid gap_rate; no state changed")
        else:
            if gap_fields is None:
                raise RuntimeError("Grid state changed during preflight; retry the command")
            row = new_grid_row(coin, dex, account, asset, mid, gap_fields, now)
            rows.append(row)

        duplicates = []
        for price in prices:
            local_duplicate = any(
                order_matches(entry, side, price, size)
                for entry in row.get("levels") or []
                if isinstance(entry, dict)
            )
            exchange_duplicate = has_exact_exchange_order(
                exchange_orders, coin, dex, side, price, size
            )
            if local_duplicate or exchange_duplicate:
                duplicates.append(price)
        if duplicates and not allow_duplicates:
            rendered = ", ".join(decimal_to_plain(price) for price in duplicates)
            raise ValueError(
                f"Exact same-side price/size already exists at: {rendered}; "
                "nothing was written. Review with --dry-run or pass --allow-duplicates intentionally."
            )

        lifecycle_prepare_economic_chain_ids(rows)
        base_seq = next_global_p3_seq(rows)
        seqs = list(range(base_seq + len(prices) - 1, base_seq - 1, -1))
        for seq, price in zip(seqs, prices):
            row.setdefault("levels", []).append(
                make_entry(row, coin, side, price, size, seq, now, batch_id)
            )
        new_chain_ids = [
            entry.get("economic_chain_id")
            for entry in row.get("levels") or []
            if isinstance(entry, dict) and entry.get("manual_p3_batch_id") == batch_id
        ]
        if len(set(new_chain_ids)) != len(prices) or any(not chain_id for chain_id in new_chain_ids):
            raise RuntimeError("Could not assign a unique economic chain to every ladder entry")
        row["updated_at"] = now

        backup = backup_state(SERVER_BATCH_PATH, now_dt)
        save_server_batch(rows, SERVER_BATCH_PATH)
        saved = load_server_batch(SERVER_BATCH_PATH)
        saved_grids = matching_grids(saved, coin, dex, account)
        saved_row = next((item for item in saved_grids if item.get("id") == row.get("id")), None)
        saved_entries = [
            entry for entry in (saved_row or {}).get("levels") or []
            if isinstance(entry, dict) and entry.get("manual_p3_batch_id") == batch_id
        ]
        expected = {
            (seq, side, decimal_to_plain(price), decimal_to_plain(size))
            for seq, price in zip(seqs, prices)
        }
        try:
            actual = {
                (
                    int(entry.get("p3_queue_seq")),
                    str(entry.get("side") or ""),
                    decimal_to_plain(decimal_or_none(entry.get("price")) or Decimal("0")),
                    decimal_to_plain(decimal_or_none(entry.get("size")) or Decimal("0")),
                )
                for entry in saved_entries
            }
        except (TypeError, ValueError):
            actual = set()
        if len(saved_entries) != len(prices) or actual != expected or len({entry.get("economic_chain_id") for entry in saved_entries}) != len(prices):
            save_server_batch(rows_before, SERVER_BATCH_PATH)
            raise RuntimeError(
                f"Write readback mismatch: expected {len(prices)} matching entries, found {len(saved_entries)}; prior state restored"
            )

    audit_error: str | None = None
    try:
        audit_grid_action(
            "grid_manual_p3_seed_created",
            batch_id=batch_id,
            coin=coin,
            grid_id=row.get("id"),
            direction=side,
            count=len(prices),
            start_price=decimal_to_plain(prices[0]),
            end_price=decimal_to_plain(prices[-1]),
            ladder=decimal_to_plain(ladder),
            size=decimal_to_plain(size),
            p3_queue_seq_start=seqs[0],
            p3_queue_seq_end=seqs[-1],
            economic_chain_ids=[entry.get("economic_chain_id") for entry in saved_entries],
        )
    except Exception as exc:
        audit_error = type(exc).__name__

    print(f"Queued {len(saved_entries)} P3 economic chains for {coin} {side}.")
    print(f"price={decimal_to_plain(prices[0])}..{decimal_to_plain(prices[-1])} step={decimal_to_plain(ladder)} size={decimal_to_plain(size)}")
    print(f"p3_seq={seqs[0]}..{seqs[-1]} (highest seq is processed first)")
    print(f"grid_id={row['id']} created_new_grid={not bool(active)} backup={backup or 'no previous state file'}")
    if audit_error:
        print(f"Warning: queue was saved and read back, but audit append failed ({audit_error}).")
    print("No exchange orders were submitted or canceled; the normal worker will process these P3 entries.")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (ValueError, RuntimeError, PermissionError, OSError, json.JSONDecodeError) as exc:
        print(f"p3_queue_add: {exc}", file=sys.stderr)
        raise SystemExit(2)
