#!/usr/bin/env python3
"""Explicit, manifest-scoped historical state reconciliation; never trades.

Only public info requests and read-only ledger queries are used. The worker
does not run this command automatically. --apply requires its normal batch lock.
"""
from __future__ import annotations

import argparse
import copy
import hashlib
import json
import os
import sqlite3
import time
from decimal import Decimal
from pathlib import Path


MARKER = "historical_fill_reconciliation"


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def is_reconciled_history(entry):
    marker = entry.get(MARKER)
    return isinstance(marker, dict) and marker.get("version") == 1 and marker.get("no_auto_replacement") is True


def reconcile_rows(rows, manifest, live_fills, open_orders, ledger_fills, chain_summaries, now):
    """Pure all-or-nothing replay. Inputs and the ledger are never modified."""
    scope = manifest["execution_scope"]
    orders = manifest["orders"]
    targets = [int(item["oid"]) for item in orders]
    if not targets or len(set(targets)) != len(targets):
        raise ValueError("empty or duplicate target OIDs")
    if any(int(order["oid"]) in targets for order in open_orders):
        raise ValueError("target is still open at exchange")
    result = copy.deepcopy(rows)
    grids = [r for r in result if r.get("id") == scope["grid_id"] and r.get("type") == "grid"]
    if len(grids) != 1:
        raise ValueError("grid scope is missing or ambiguous")
    row = grids[0]
    if row.get("coin") != scope["coin"] or row.get("account", "").lower() != scope["account"].lower():
        raise ValueError("account or coin scope mismatch")
    if row.get("status") != "active" or int(row.get("grid_lifecycle_version", 0)) < 2:
        raise ValueError("requires active lifecycle-v2 grid")
    for level in row.get("levels", []):
        if any(level.get(key) in targets for key in ("source_oid", "p10_source_oid", "p9_source_oid", "confirmed_filled_oid")):
            raise ValueError("target already has a successor or processed-fill reference")
    if row.get("birth_market_intents") or row.get("p10_promotion_intent"):
        raise ValueError("unfinished market intent requires separate reconciliation")
    manifest_hash = digest(manifest)
    changed = []
    summaries = {v["economic_chain_id"]: v for v in chain_summaries}
    for item in orders:
        oid = int(item["oid"])
        expected = item["fill"]
        if item.get("classification") != "confirmed_fully_filled" or int(expected["oid"]) != oid:
            raise ValueError(f"unconfirmed manifest item {oid}")
        matches = [v for v in row["levels"] if v.get("oid") == oid]
        live = [v for v in live_fills if v.get("oid") == oid]
        recorded = [v for v in ledger_fills if str(v.get("oid")) == str(oid)]
        if len(matches) != 1 or len(live) != 1 or len(recorded) != 1:
            raise ValueError(f"missing or duplicate state/fill evidence {oid}")
        level = matches[0]
        if live[0] != expected or json.loads(recorded[0]["raw_json"]) != expected:
            raise ValueError(f"live/ledger fill differs from approved evidence {oid}")
        if not expected.get("tid") or not expected.get("hash"):
            raise ValueError(f"missing fill identity {oid}")
        if expected["coin"] != scope["coin"] or expected["side"] != ("B" if level.get("is_buy") else "A"):
            raise ValueError(f"fill asset/side mismatch {oid}")
        if Decimal(expected["sz"]) != Decimal(level["size"]) or Decimal(expected["sz"]) <= 0:
            raise ValueError(f"fill is not exact full order size {oid}")
        if Decimal(expected["px"]) != Decimal(level["price"]):
            raise ValueError(f"fill price mismatch {oid}")
        chain = item["economic_chain_id"]
        if level.get("economic_chain_id") != chain or recorded[0].get("economic_chain_id") != chain:
            raise ValueError(f"economic chain mismatch {oid}")
        if summaries.get(chain) != item["chain_summary"]:
            raise ValueError(f"chain economics changed since approved review {oid}")
        residual = None
        if not summaries[chain]["flat"]:
            residual = {"source_oid": oid, "economic_chain_id": chain,
                        "review_status": "pending_manual_review", "automatic_submission": False,
                        "chain_summary": copy.deepcopy(summaries[chain]), "manifest_sha256": manifest_hash}
        old_marker = level.get(MARKER)
        if old_marker is not None:
            if not (is_reconciled_history(level) and old_marker.get("manifest_sha256") == manifest_hash
                    and old_marker.get("fill") == expected and old_marker.get("residual") == residual
                    and old_marker.get("chain_summary") == summaries[chain]
                    and old_marker.get("original_record_sha256") == digest(old_marker.get("original_record"))
                    and level.get("status") == "filled"
                    and level.get("replacement_pending") is False and level.get("fill") == expected):
                raise ValueError(f"existing reconciliation marker conflicts {oid}")
            if not summaries[chain]["flat"]:
                saved = row.get("historical_chain_residuals", {}).get(chain)
                if saved != old_marker["residual"]:
                    raise ValueError(f"saved residual differs {oid}")
            continue
        if level.get("status") != item["local_status"] or level.get("replacement_pending"):
            raise ValueError(f"unexpected order state {oid}")
        if level.get("grid_leg") != item["grid_leg"] or bool(level.get("p10_never_cancel")) != item["p10_protected"]:
            raise ValueError(f"leg/protection changed {oid}")
        if residual is not None:
            saved = row.setdefault("historical_chain_residuals", {}).get(chain)
            if saved is not None and saved != residual:
                raise ValueError(f"residual record already conflicts {oid}")
            row["historical_chain_residuals"][chain] = residual
        level[MARKER] = {"version": 1, "manifest_sha256": manifest_hash, "reconciled_at": now,
                         "idempotency_key": f"{oid}:{expected['tid']}", "no_auto_replacement": True,
                         "original_record": copy.deepcopy(level), "original_record_sha256": digest(level),
                         "fill": copy.deepcopy(expected),
                         "chain_summary": copy.deepcopy(summaries[chain]), "residual": residual}
        level["status"] = "filled"
        level["fill"] = copy.deepcopy(expected)
        level["filled_at"] = expected["time"] // 1000
        level["replacement_pending"] = False
        changed.append(oid)
    return result, {"changed_oids": changed, "unchanged_oids": sorted(set(targets) - set(changed)),
                    "manifest_sha256": manifest_hash, "target_count": len(targets),
                    "residual_count": sum(not item["chain_summary"]["flat"] for item in orders)}


def ledger_evidence(path, targets):
    import grid_economic_ledger as ledger
    with sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True) as db:
        db.row_factory = sqlite3.Row
        db.execute("BEGIN")
        fills = [dict(v) for v in db.execute(
            "SELECT * FROM fills WHERE oid IN (" + ",".join("?" for _ in targets) + ")",
            [str(v) for v in targets])]
        summaries = ledger.chain_summaries(db)
    return fills, summaries


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--state-dir", type=Path, required=True)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    import grid_economic_ledger as ledger
    from hl_order import server_batch_lock, save_server_batch
    manifest = json.loads(args.manifest.read_text())
    scope = manifest["execution_scope"]
    targets = [v["oid"] for v in manifest["orders"]]
    times = [v["fill"]["time"] for v in manifest["orders"]]
    live = ledger.paged_history("userFillsByTime", scope["account"], min(times)-1, max(times)+1)
    # The same batch lock serializes both dry-run inspection and apply against
    # the worker. Deployment pauses its timer and lets an in-flight run finish.
    with server_batch_lock(args.state_dir / "server_batch.lock"):
        opens = ledger.request_info({"type": "frontendOpenOrders", "user": scope["account"],
                                     "dex": scope["coin"].split(":", 1)[0]})
        fills, summaries = ledger_evidence(args.state_dir / "grid-economic-ledger.sqlite3", targets)
        path = args.state_dir / "server_batch.json"
        rows = json.loads(path.read_text())
        updated, report = reconcile_rows(rows, manifest, live, opens, fills, summaries, int(time.time()))
        report["applied"] = False
        if args.apply and report["changed_oids"]:
            folder = args.state_dir / "reconciliations" / report["manifest_sha256"]
            folder.mkdir(parents=True, exist_ok=True, mode=0o700)
            backup = folder / f"server_batch.before-{time.time_ns()}.json"
            with backup.open("x") as stream:
                os.chmod(backup, 0o600)
                json.dump(rows, stream, ensure_ascii=False)
                stream.flush(); os.fsync(stream.fileno())
            receipt = folder / f"receipt-{time.time_ns()}.json"
            with receipt.open("x") as stream:
                json.dump({"report": report, "manifest": manifest, "before_sha256": digest(rows),
                           "after_sha256": digest(updated), "backup": str(backup)}, stream, ensure_ascii=False)
                stream.flush(); os.fsync(stream.fileno())
            folder_fd = os.open(str(folder), os.O_RDONLY)
            try:
                os.fsync(folder_fd)
            finally:
                os.close(folder_fd)
            original_stat = path.stat()
            previous_umask = os.umask(0o027)
            try:
                save_server_batch(updated, path=path)
                os.chmod(path, original_stat.st_mode & 0o777)
                os.chown(path, original_stat.st_uid, original_stat.st_gid)
                with path.open("rb") as stream:
                    os.fsync(stream.fileno())
                directory_fd = os.open(str(path.parent), os.O_RDONLY)
                try:
                    os.fsync(directory_fd)
                finally:
                    os.close(directory_fd)
            finally:
                os.umask(previous_umask)
            # Summary only: no oid/result fields, so ledger ingestion cannot
            # remap orders or manufacture duplicate fill/accounting entries.
            audit = args.state_dir / "logs" / "trail-action-audit.jsonl"
            with audit.open("a") as stream:
                stream.write(json.dumps({"ts": int(time.time()), "action": "historical_fill_state_reconciled",
                                         "manifest_sha256": report["manifest_sha256"],
                                         "target_count": report["target_count"], "receipt": str(receipt)}) + "\n")
                stream.flush(); os.fsync(stream.fileno())
            report.update(applied=True, backup=str(backup), receipt=str(receipt))
        print(json.dumps(report))


if __name__ == "__main__":
    main()
