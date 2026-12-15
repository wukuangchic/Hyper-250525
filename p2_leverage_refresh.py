#!/usr/bin/env python3
"""Refresh the shared unified-account leverage snapshot without trading."""
from __future__ import annotations

import time

from hl_order import RUNTIME_DIR, build_clients, load_server_batch, unified_account_leverage
from simple_hyper.p2_leverage_cache import write_snapshot


def main() -> int:
    rows = load_server_batch()
    networks = {str(row.get("network") or "mainnet") for row in rows
                if row.get("type") == "grid" and row.get("status") in {"active", "error"}}
    failed = False
    for network in sorted(networks):
        started = time.time()
        try:
            info, _, account, _, _ = build_clients(network, 20, "BTC", need_exchange=False)
            leverage = unified_account_leverage(info, account)
            if leverage is None:
                raise ValueError("incomplete account snapshots")
            write_snapshot(RUNTIME_DIR, network, account, leverage, now=started)
            print(f"p2-leverage: {network} updated elapsed={time.time() - started:.2f}s", flush=True)
        except Exception as exc:
            failed = True
            print(f"p2-leverage: {network} refresh failed={type(exc).__name__}", flush=True)
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
