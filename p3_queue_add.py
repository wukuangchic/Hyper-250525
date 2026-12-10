#!/usr/bin/env python3
"""Manually enqueue one P3 economic chain per price in an inclusive ladder.

Example:
  ./p3_queue_add.py xyz:ANT Sell Start_Price=115.25 \
      Size=0.14 Ladder=0.05 End_Price=115.75 --dry-run

This command appends a request to the manual P3 inbox. The worker imports it
into server_batch.json after its final lifecycle phase; it never submits or
cancels an exchange order directly.
"""

from __future__ import annotations

import json
import os
import sys
import uuid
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
    MANUAL_P3_INBOX_LOCK_PATH,
    MANUAL_P3_INBOX_PATH,
    SERVER_BATCH_PATH,
    decimal_or_none,
    decimal_to_plain,
    grid_size_for_min_notional,
    load_server_batch,
)
from simple_hyper.manual_p3_inbox import append_request  # noqa: E402
from simple_hyper.order_specs import (  # noqa: E402
    MIN_NOTIONAL,
    canonical_coin_input,
    coin_dex,
    resolve_perp_asset,
    rounded_perp_price,
)
from trail_worker import (  # noqa: E402
    fixed_grid_gap_fields,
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


def print_order_plan(
    coin: str,
    side: str,
    prices: list[Decimal],
    size: Decimal,
    dry_run: bool,
    seqs: list[int],
    duplicate_prices: set[Decimal],
) -> None:
    """Print every proposed P3 order before the one confirmation prompt."""
    mode = "dry-run preview only" if dry_run else "append request to P3 inbox"
    print(
        f"Plan: {mode}; coin={coin}; direction={side}; entries={len(prices)}; "
        f"price={decimal_to_plain(prices[0])}..{decimal_to_plain(prices[-1])}"
    )
    print("拟加入 P3 的挂单明细：")
    print("  #  direction  limit_price  size  value_USDC  estimated_seq  note")
    for index, (price, seq) in enumerate(zip(prices, seqs), start=1):
        duplicate = "DUPLICATE" if price in duplicate_prices else ""
        print(
            f"{index:3d}  {side:<9}  {decimal_to_plain(price):>11}  "
            f"{decimal_to_plain(size):>8}  {decimal_to_plain(price * size):>10}  "
            f"{seq:13d}  {duplicate}"
        )
    print("estimated_seq is based on the current snapshot; Worker assigns seq again at import time.")
    print("reduce-only is decided by Worker from the position at submission time.")
    print("The command only queues this plan; it sends or cancels no exchange orders.")


def confirm_once() -> bool:
    """Require one deliberate terminal confirmation for every queue command."""
    if not sys.stdin.isatty():
        raise RuntimeError("One interactive confirmation is required; run this command from a terminal")
    try:
        answer = input("确认以上全部挂单：输入 YES 后继续：").strip()
        if answer.casefold() != "yes":
            print("Cancelled; no changes made.")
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

    # The preview Grid needs timestamps before the user confirms the request.
    preflight_now = int(datetime.now(timezone.utc).timestamp())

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
            coin, dex, account, asset, mid, gap_fields or {}, preflight_now
        )
        if int(row.get("sz_decimals") or sz_decimals) != sz_decimals:
            raise ValueError("Stored Grid sz_decimals differs from exchange metadata; reconcile before enqueue")
        base_seq = next_global_p3_seq(snapshot)
        seqs = list(range(base_seq + len(prices) - 1, base_seq - 1, -1))
        duplicate_prices: set[Decimal] = set()
        for price in prices:
            duplicate_state = any(
                order_matches(entry, side, price, size)
                for grid in snapshot_grids
                for entry in grid.get("levels") or []
                if isinstance(entry, dict)
            )
            duplicate_exchange = has_exact_exchange_order(exchange_orders, coin, dex, side, price, size)
            if duplicate_state or duplicate_exchange:
                duplicate_prices.add(price)
        print_order_plan(coin, side, prices, size, True, seqs, duplicate_prices)
        print(f"mid={decimal_to_plain(mid)} grid_id={row['id']} new_grid={not bool(active)}")
        if duplicate_prices and not allow_duplicates:
            print("Warning: apply mode will refuse these duplicates unless --allow-duplicates is supplied.")
        if not confirm_once():
            return 0
        print("DRY RUN: no state written; no orders sent or canceled.")
        return 0

    candidates = matching_grids(snapshot, coin, dex, account)
    active = [row for row in candidates if row.get("status") == "active"]
    if len(active) > 1:
        raise ValueError("Multiple active Grid rows match; refusing to queue")
    if candidates and not active:
        statuses = ", ".join(str(row.get("status") or "unknown") for row in candidates)
        raise ValueError(f"Matching Grid row is not active (status: {statuses}); no request queued")
    row = active[0] if active else new_grid_row(
        coin, dex, account, asset, mid, gap_fields or {}, preflight_now
    )
    if active and int(row.get("sz_decimals") or sz_decimals) != sz_decimals:
        raise ValueError("Stored Grid sz_decimals differs from exchange metadata; no request queued")
    if active and (
        decimal_or_none(row.get("gap_rate")) is None
        or decimal_or_none(row.get("gap_rate")) <= 0
    ):
        raise ValueError("Active Grid has no valid gap_rate; no request queued")

    duplicates: set[Decimal] = set()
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
            duplicates.add(price)
    base_seq = next_global_p3_seq(snapshot)
    seqs = list(range(base_seq + len(prices) - 1, base_seq - 1, -1))
    print_order_plan(coin, side, prices, size, False, seqs, duplicates)
    if duplicates and not allow_duplicates:
        rendered = ", ".join(decimal_to_plain(price) for price in prices if price in duplicates)
        raise ValueError(
            f"Exact same-side price/size already exists at: {rendered}; "
            "nothing was queued. Review with --dry-run or pass --allow-duplicates intentionally."
        )
    if not confirm_once():
        return 0

    now_dt = datetime.now(timezone.utc)
    now = int(now_dt.timestamp())
    batch_id = f"manual-p3-{now}-{uuid.uuid4().hex[:10]}"

    request = {
        "request_id": batch_id,
        "status": "pending",
        "created_at": now,
        "network": "mainnet",
        "account": account,
        "coin": coin,
        "raw_coin": raw_coin,
        "dex": dex,
        "direction": side,
        "size": decimal_to_plain(size),
        "ladder": decimal_to_plain(ladder),
        "prices": [decimal_to_plain(price) for price in prices],
        "allow_duplicates": allow_duplicates,
    }
    if os.geteuid() == 0 and MANUAL_P3_INBOX_PATH.parent == Path("/var/lib/simple-hyper"):
        raise PermissionError("Run this command as simplehyper, not root, to preserve runtime file ownership")
    append_request(MANUAL_P3_INBOX_PATH, MANUAL_P3_INBOX_LOCK_PATH, request)

    print(f"Queued one manual P3 batch with {len(prices)} entries for worker import: {coin} {side}.")
    print(f"price={decimal_to_plain(prices[0])}..{decimal_to_plain(prices[-1])} step={decimal_to_plain(ladder)} size={decimal_to_plain(size)}")
    print(f"request_id={batch_id}; final worker phase imports it to P3; P3 processing begins next round")
    if active:
        print(f"existing_grid_id={row['id']} (worker revalidates current state before import)")
    else:
        print("worker will create a default zero-target Grid if none exists at import time")
    print("No exchange orders were submitted or canceled by this command.")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (ValueError, RuntimeError, PermissionError, OSError, json.JSONDecodeError) as exc:
        print(f"p3_queue_add: {exc}", file=sys.stderr)
        raise SystemExit(2)
