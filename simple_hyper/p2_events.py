"""Durable, deduplicated Hyperliquid P2 event inbox."""
from __future__ import annotations

import hashlib
import json
import sqlite3
import time
import uuid
from contextlib import closing, contextmanager
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Iterator


def connect(path: Path) -> sqlite3.Connection:
    db = sqlite3.connect(path, timeout=15)
    try:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA busy_timeout=15000")
        db.executescript("""
        CREATE TABLE IF NOT EXISTS events (
            event_id TEXT PRIMARY KEY, network TEXT NOT NULL, account TEXT NOT NULL,
            oid INTEGER NOT NULL, kind TEXT NOT NULL, payload TEXT NOT NULL,
            received_at REAL NOT NULL
        );
        CREATE INDEX IF NOT EXISTS events_order ON events(network, account, oid, kind);
        CREATE TABLE IF NOT EXISTS jobs (
            network TEXT NOT NULL, account TEXT NOT NULL, oid INTEGER NOT NULL,
            revision INTEGER NOT NULL, done INTEGER NOT NULL DEFAULT 0,
            lease TEXT, lease_until REAL NOT NULL DEFAULT 0,
            next_at REAL NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0,
            last_error TEXT, PRIMARY KEY(network, account, oid)
        );
        CREATE TABLE IF NOT EXISTS stream_health (
            network TEXT NOT NULL, account TEXT NOT NULL, last_seen REAL NOT NULL DEFAULT 0,
            last_scan REAL NOT NULL DEFAULT 0, PRIMARY KEY(network, account)
        );
        CREATE TABLE IF NOT EXISTS fill_evidence (
            network TEXT NOT NULL, account TEXT NOT NULL, oid INTEGER NOT NULL,
            revision INTEGER NOT NULL, confirmed_at REAL NOT NULL,
            PRIMARY KEY(network, account, oid)
        );
        """)
    except BaseException:
        db.close()
        raise
    return db


@contextmanager
def session(path: Path) -> Iterator[sqlite3.Connection]:
    """Commit or roll back the transaction and always close the connection."""
    with closing(connect(path)) as db, db:
        yield db


def mark_health(path: Path, network: str, account: str, *, connected: bool) -> None:
    with session(path) as db:
        db.execute("""INSERT INTO stream_health(network,account,last_seen) VALUES(?,?,?)
            ON CONFLICT(network,account) DO UPDATE SET last_seen=excluded.last_seen,
                last_scan=CASE WHEN excluded.last_seen=0 THEN 0 ELSE last_scan END""",
                   (network, account.lower(), time.time() if connected else 0))


def scan_can_wait(path: Path, accounts: set[tuple[str, str]]) -> bool:
    """Only defer REST scans for confirmed, recently live subscriptions."""
    if not accounts or not path.exists() or any(not account for _, account in accounts):
        return False
    try:
        with session(path) as db:
            now = time.time()
            for network, account in accounts:
                row = db.execute("SELECT last_seen,last_scan FROM stream_health WHERE network=? AND account=?",
                                 (network, account.lower())).fetchone()
                if not row or not 0 <= now - row["last_seen"] < 50 or not 0 <= now - row["last_scan"] < 300:
                    return False
        return True
    except sqlite3.Error:
        return False


def mark_full_scan(path: Path, accounts: set[tuple[str, str]]) -> None:
    if not path.exists():
        return
    with session(path) as db:
        for network, account in accounts:
            if account:
                db.execute("UPDATE stream_health SET last_scan=? WHERE network=? AND account=?",
                           (time.time(), network, account.lower()))


def event_identity(kind: str, payload: dict[str, Any]) -> str:
    if kind == "fill" and payload.get("tid") is not None:
        identity = ["fill", str(payload.get("coin")), str(payload["tid"]), str(payload.get("oid"))]
    else:
        identity = [kind, payload]
    encoded = json.dumps(identity, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(encoded).hexdigest()


def ingest(path: Path, network: str, account: str, kind: str, payloads: list[dict[str, Any]]) -> int:
    account = account.lower()
    count = 0
    touched: set[int] = set()
    with session(path) as db:
        for payload in payloads:
            if not isinstance(payload, dict):
                continue
            order = payload if kind == "fill" else payload.get("order")
            if not isinstance(order, dict):
                continue
            try:
                oid = int(order["oid"])
                if oid <= 0:
                    continue
            except (KeyError, TypeError, ValueError):
                continue
            key = hashlib.sha256(f"{network}:{account}:{event_identity(kind, payload)}".encode()).hexdigest()
            cur = db.execute(
                "INSERT OR IGNORE INTO events VALUES (?, ?, ?, ?, ?, ?, ?)",
                (key, network, account, oid, kind, json.dumps(payload, sort_keys=True), time.time()),
            )
            if not cur.rowcount:
                continue
            db.execute("""
                INSERT INTO jobs(network, account, oid, revision) VALUES (?, ?, ?, 1)
                ON CONFLICT(network, account, oid) DO UPDATE SET
                    revision=revision+1, done=0, next_at=0, last_error=NULL
            """, (network, account, oid))
            count += 1
            touched.add(oid)
        for oid in touched:
            refresh_fill_evidence(db, network, account, oid)
    return count


def reduce_only_full_close(event: dict, fills: list[dict]) -> bool:
    """Prove a smaller execution from the exchange terminal event and signed positions."""
    try:
        order = event["order"]
        side = order["side"]
        original = Decimal(str(order["origSz"]))
        terminal = int(event["statusTimestamp"])
        if (event["status"] != "filled" or order.get("reduceOnly") is not True
                or side not in ("A", "B") or not order["coin"] or not order["oid"]
                or not original.is_finite() or original <= 0 or Decimal(str(order["sz"])) != 0
                or terminal <= 0 or not fills):
            return False
        # In units of the position being closed, both sides must descend to zero.
        sign, direction = (1, "Close Long") if side == "A" else (-1, "Close Short")
        trades = {}
        for fill in fills:
            if (str(fill["oid"]) != str(order["oid"]) or fill["coin"] != order["coin"]
                    or fill["side"] != side or fill.get("dir", direction) != direction
                    or fill.get("tid") in (None, "")):
                return False
            tid = str(fill["tid"])
            start = sign * Decimal(str(fill["startPosition"]))
            size = Decimal(str(fill["sz"]))
            price = Decimal(str(fill["px"]))
            fee = Decimal(str(fill["fee"]))
            timestamp = int(fill["time"])
            if (not all(n.is_finite() for n in (start, size, price, fee))
                    or not 0 < size <= start < original or price <= 0
                    or not 0 < timestamp <= terminal or timestamp < int(order.get("timestamp") or 0)):
                return False
            trade = (timestamp, -start, size, price, fee)
            if trades.setdefault(tid, trade) != trade:
                return False
        # Same-millisecond trades can arrive out of order. Validate the whole
        # position sequence rather than comparing the first position to one fill.
        remaining = None
        for timestamp, negative_start, size, _, _ in sorted(trades.values()):
            if remaining is not None and remaining != -negative_start:
                return False
            remaining = -negative_start - size
        return remaining == 0 and timestamp == terminal
    except (KeyError, ValueError, TypeError, InvalidOperation, AttributeError, OverflowError):
        return False


def refresh_fill_evidence(db: sqlite3.Connection, network: str, account: str, oid: int) -> None:
    """Confirm complete exchange trades from the feed, without touching trading state."""
    key = (network, account, oid)
    rows = db.execute(
        """SELECT kind,payload FROM events WHERE network=? AND account=? AND oid=?
           ORDER BY received_at DESC""", key,
    ).fetchall()
    try:
        orders = [json.loads(r["payload"]) for r in rows if r["kind"] == "order"]
        orders.sort(key=lambda e: int(e.get("statusTimestamp") or 0), reverse=True)
        event = orders[0] if orders else {}
        order = event.get("order") or {}
        original = Decimal(str(order.get("origSz")))
        remaining = Decimal(str(order.get("sz")))
        coin, side = order.get("coin"), order.get("side")
        if (event.get("status") != "filled" or str(order.get("oid")) != str(oid)
                or not coin or side not in {"A", "B"} or not original.is_finite()
                or not remaining.is_finite() or original <= 0 or remaining != 0):
            raise ValueError()
        trades = {}
        fills = []
        for r in rows:
            if r["kind"] != "fill":
                continue
            fill = json.loads(r["payload"])
            fills.append(fill)
            if (str(fill.get("oid")) != str(oid) or fill.get("coin") != coin
                    or fill.get("side") != side or fill.get("tid") is None or fill.get("fee") is None):
                raise ValueError()
            size = Decimal(str(fill.get("sz")))
            price = Decimal(str(fill.get("px")))
            fee = Decimal(str(fill.get("fee")))
            if not size.is_finite() or not price.is_finite() or not fee.is_finite() or size <= 0 or price <= 0:
                raise ValueError()
            tid = str(fill["tid"])
            if tid in trades and trades[tid] != size:
                raise ValueError()
            trades[tid] = size
        if not trades or (sum(trades.values(), Decimal(0)) != original
                          and not reduce_only_full_close(event, fills)):
            raise ValueError()
    except (ValueError, TypeError, InvalidOperation, AttributeError, OverflowError):
        db.execute("DELETE FROM fill_evidence WHERE network=? AND account=? AND oid=?", key)
        return
    revision = db.execute(
        "SELECT revision FROM jobs WHERE network=? AND account=? AND oid=?", key,
    ).fetchone()[0]
    db.execute("""INSERT INTO fill_evidence VALUES(?,?,?,?,?)
        ON CONFLICT(network,account,oid) DO UPDATE SET revision=excluded.revision""",
               (*key, revision, time.time()))


def after_cutoff(path, network, account, oid, cutoff, status=None, fill=None):
    """Defer the entire OID if a newer revision or REST terminal event exists."""
    if cutoff is None:
        return False
    wrapper = (status or {}).get("order") or {}
    for timestamp in (wrapper.get("statusTimestamp"), (fill or {}).get("time")):
        if timestamp and int(timestamp) >= cutoff * 1000:
            return True
    if not path.is_file():
        return False
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=2)) as db:
        return db.execute("""SELECT 1 FROM events WHERE network=? AND account=?
            AND oid=? AND received_at>=? LIMIT 1""",
            (network, account.lower(), oid, cutoff)).fetchone() is not None


def claim(path: Path, *, cutoff: float | None = None) -> dict[str, Any] | None:
    now, token = time.time(), uuid.uuid4().hex
    with session(path) as db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("""
            SELECT * FROM jobs WHERE done=0 AND next_at<=? AND lease_until<=?
            AND (? IS NULL OR NOT EXISTS (
                SELECT 1 FROM events e WHERE e.network=jobs.network AND e.account=jobs.account
                AND e.oid=jobs.oid AND e.received_at>=?
            ))
            ORDER BY next_at, rowid LIMIT 1
        """, (min(now, cutoff) if cutoff is not None else now, now, cutoff, cutoff)).fetchone()
        if row is None:
            return None
        db.execute("""
            UPDATE jobs SET lease=?, lease_until=?, attempts=attempts+1
            WHERE network=? AND account=? AND oid=?
        """, (token, now + 120, row["network"], row["account"], row["oid"]))
        return dict(row) | {"lease": token}


def has_ready(path: Path) -> bool:
    if not path.exists():
        return False
    db = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=2)
    try:
        return db.execute("""SELECT 1 FROM jobs WHERE done=0 AND next_at<=?
            AND lease_until<=? LIMIT 1""", (time.time(), time.time())).fetchone() is not None
    finally:
        db.close()


def settle(path: Path, job: dict[str, Any], *, done: bool, delay: float = 0, error: str | None = None) -> None:
    with session(path) as db:
        # A new event received during processing must remain eligible.
        db.execute("""
            UPDATE jobs SET done=CASE WHEN revision=? THEN ? ELSE 0 END,
                next_at=CASE WHEN revision=? THEN ? ELSE 0 END,
                lease=NULL, lease_until=0, last_error=?
            WHERE network=? AND account=? AND oid=? AND lease=?
        """, (job["revision"], int(done), job["revision"], time.time() + delay,
              error, job["network"], job["account"], job["oid"], job["lease"]))


def fills_for(path: Path, job: dict[str, Any]) -> list[dict[str, Any]]:
    with session(path) as db:
        rows = db.execute("""
            SELECT payload FROM events WHERE network=? AND account=? AND oid=? AND kind='fill'
        """, (job["network"], job["account"], job["oid"])).fetchall()
    return [json.loads(row["payload"]) for row in rows]


def aggregate_fills(fills: list[dict[str, Any]]) -> dict[str, Any] | None:
    """Return a volume-weighted order fill, deduplicating exchange trade IDs."""
    unique: dict[str, dict[str, Any]] = {}
    for fill in fills:
        if isinstance(fill, dict):
            unique[event_identity("fill", fill)] = fill
    try:
        ordered = sorted(unique.values(), key=lambda f: int(f.get("time") or 0))
        valid = [(f, Decimal(str(f["px"])), Decimal(str(f["sz"]))) for f in ordered]
        if not valid or any(not p.is_finite() or not s.is_finite() or p <= 0 or s <= 0 for _, p, s in valid):
            return None
        size = sum((s for _, _, s in valid), Decimal(0))
        price = sum((p * s for _, p, s in valid), Decimal(0)) / size
        result = dict(ordered[0])
        result.update(px=str(price), sz=str(size), time=max(int(f.get("time") or 0) for f in ordered))
        if all(f.get("fee") is not None for f in ordered) and len({f.get("feeToken") for f in ordered}) <= 1:
            result["fee"] = str(sum((Decimal(str(f["fee"])) for f in ordered), Decimal(0)))
        return result
    except (KeyError, ValueError, TypeError, InvalidOperation):
        return None
