"""Atomic account leverage snapshots shared by the scheduled and P2 workers."""
from __future__ import annotations

import hashlib
import json
import os
import tempfile
import time
from decimal import Decimal, InvalidOperation
from pathlib import Path

MAX_AGE_SECONDS = 120


def snapshot_path(directory: Path, network: str, account: str) -> Path:
    key = hashlib.sha256(f"{network}:{account.lower()}".encode()).hexdigest()
    return directory / f"p2-leverage-{key}.json"


def write_snapshot(directory: Path, network: str, account: str, leverage: Decimal, *, now: float | None = None) -> None:
    if not account or not leverage.is_finite() or leverage < 0:
        raise ValueError("invalid leverage snapshot")
    path = snapshot_path(directory, network, account)
    payload = {"network": network, "account": account.lower(), "leverage": str(leverage),
               "captured_at": time.time() if now is None else now}
    fd, tmp = tempfile.mkstemp(prefix=".p2-leverage-", dir=directory)
    try:
        with os.fdopen(fd, "w") as handle:
            os.fchmod(handle.fileno(), 0o640)
            json.dump(payload, handle)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)


def read_snapshot(directory: Path, network: str, account: str, *, now: float | None = None) -> Decimal | None:
    if not account:
        return None
    try:
        data = json.loads(snapshot_path(directory, network, account).read_text())
        age = (time.time() if now is None else now) - float(data["captured_at"])
        value = Decimal(str(data["leverage"]))
        if (data["network"] != network or data["account"] != account.lower()
                or not 0 <= age <= MAX_AGE_SECONDS or not value.is_finite() or value < 0):
            return None
        return value
    except (OSError, ValueError, TypeError, KeyError, InvalidOperation):
        return None
