"""Crash-safe file helpers for terminal-created P3 requests."""

from __future__ import annotations

import contextlib
import fcntl
import json
import os
from pathlib import Path
from typing import Any, Iterator


@contextlib.contextmanager
def inbox_lock(path: Path) -> Iterator[None]:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.touch(exist_ok=True)
    os.chmod(path, 0o640)
    with path.open("w") as lock_file:
        fcntl.flock(lock_file, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(lock_file, fcntl.LOCK_UN)


def load_requests(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    data = json.loads(path.read_text(encoding="utf-8") or "[]")
    if not isinstance(data, list) or any(not isinstance(item, dict) for item in data):
        raise ValueError(f"{path} must contain a JSON list of request objects")
    return data


def save_requests(path: Path, requests: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        temp_path.write_text(
            json.dumps(requests, ensure_ascii=False, default=str, indent=2) + "\n",
            encoding="utf-8",
        )
        os.chmod(temp_path, 0o640)
        temp_path.replace(path)
    finally:
        if temp_path.exists():
            try:
                temp_path.unlink()
            except OSError:
                pass


def append_request(path: Path, lock_path: Path, request: dict[str, Any]) -> None:
    request = dict(request)
    request_id = str(request.get("request_id") or "").strip()
    if not request_id:
        raise ValueError("manual P3 request is missing request_id")
    request.setdefault("status", "pending")
    with inbox_lock(lock_path):
        requests = load_requests(path)
        if any(str(item.get("request_id") or "") == request_id for item in requests):
            raise ValueError(f"manual P3 request {request_id} already exists")
        requests.append(request)
        save_requests(path, requests)


def pending_requests(path: Path, lock_path: Path) -> list[dict[str, Any]]:
    with inbox_lock(lock_path):
        return [
            dict(item)
            for item in load_requests(path)
            if str(item.get("status") or "pending") == "pending"
        ]


def has_pending_requests(path: Path, lock_path: Path) -> bool:
    return bool(pending_requests(path, lock_path))


def settle_requests(
    path: Path,
    lock_path: Path,
    *,
    applied_ids: set[str] | None = None,
    rejected: dict[str, str] | None = None,
    retry_errors: dict[str, str] | None = None,
    now: int | None = None,
) -> int:
    """Remove persisted requests or record outcomes without losing concurrent appends."""
    applied = applied_ids or set()
    rejected = rejected or {}
    retry_errors = retry_errors or {}
    if now is None:
        import time

        now = int(time.time())

    changed = 0
    with inbox_lock(lock_path):
        requests = load_requests(path)
        updated: list[dict[str, Any]] = []
        for item in requests:
            request_id = str(item.get("request_id") or "")
            if request_id in applied:
                changed += 1
                continue
            if request_id in rejected and str(item.get("status") or "pending") == "pending":
                item["status"] = "rejected"
                item["last_error"] = rejected[request_id]
                item["rejected_at"] = now
                changed += 1
            elif request_id in retry_errors and str(item.get("status") or "pending") == "pending":
                item["attempt_count"] = int(item.get("attempt_count") or 0) + 1
                item["last_attempt_at"] = now
                item["last_error"] = retry_errors[request_id]
                changed += 1
            updated.append(item)
        if changed:
            save_requests(path, updated)
    return changed
