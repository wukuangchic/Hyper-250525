"""Durable P0 execution pool. All quantities and cash amounts use decimal strings."""
from __future__ import annotations

import sqlite3
from decimal import Decimal
from pathlib import Path
from contextlib import closing

SCHEMA = """
CREATE TABLE IF NOT EXISTS executions (
 execution_id TEXT PRIMARY KEY, coin TEXT NOT NULL, oid TEXT NOT NULL,
 side TEXT NOT NULL, time_ms INTEGER NOT NULL, size TEXT NOT NULL,
 price TEXT NOT NULL, fee TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS claims (
 claim_id TEXT PRIMARY KEY, execution_id TEXT NOT NULL REFERENCES executions(execution_id),
 chain_id TEXT NOT NULL, size TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS claims_execution ON claims(execution_id);
CREATE TABLE IF NOT EXISTS claim_outbox (
 claim_id TEXT PRIMARY KEY REFERENCES claims(claim_id),
 applied_at INTEGER
);
CREATE TABLE IF NOT EXISTS claim_sources (
 claim_id TEXT PRIMARY KEY REFERENCES claims(claim_id),
 source_seq INTEGER NOT NULL
);
"""


def amount(value):
    d = Decimal(str(value))
    if not d.is_finite():
        raise ValueError("non-finite amount")
    return d


def connect(path):
    db = sqlite3.connect(path, timeout=10)
    db.execute("PRAGMA foreign_keys=ON")
    db.executescript(SCHEMA)
    return db


def record_execution(path, execution_id, coin, oid, side, time_ms, size, price, fee):
    """Record one actual exchange fill, identified by its unique trade ID."""
    size, price, fee = map(amount, (size, price, fee))
    if not execution_id or not coin or not oid or side not in ("buy", "sell") or size <= 0 or price <= 0:
        raise ValueError("invalid execution")
    values = (str(execution_id), str(coin), str(oid), side, int(time_ms),
              str(size), str(price), str(fee))
    with closing(connect(path)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        old = db.execute("SELECT * FROM executions WHERE execution_id=?", (values[0],)).fetchone()
        if old:
            if old[:5] != values[:5] or any(amount(a) != amount(b) for a, b in zip(old[5:], values[5:])):
                raise ValueError("conflicting execution")
            return False
        db.execute("INSERT INTO executions VALUES (?,?,?,?,?,?,?,?)", values)
        return True


def claim_execution(path, claim_id, execution_id, chain_id, size, source_seq=None):
    """Reserve a portion once. Caller must durably apply the claim to chain accounting."""
    size = amount(size)
    if not claim_id or not chain_id or size <= 0:
        raise ValueError("invalid claim")
    with closing(connect(path)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        old = db.execute("SELECT execution_id,chain_id,size FROM claims WHERE claim_id=?",
                         (claim_id,)).fetchone()
        if old:
            if old[:2] != (execution_id, chain_id) or amount(old[2]) != size:
                raise ValueError("conflicting claim")
            if source_seq is not None:
                source = db.execute("SELECT source_seq FROM claim_sources WHERE claim_id=?",
                                    (claim_id,)).fetchone()
                if not source or source[0] != int(source_seq):
                    raise ValueError("conflicting claim source")
            return False
        row = db.execute("SELECT size FROM executions WHERE execution_id=?", (execution_id,)).fetchone()
        if not row:
            raise ValueError("unknown execution")
        used = sum((amount(r[0]) for r in db.execute(
            "SELECT size FROM claims WHERE execution_id=?", (execution_id,))), Decimal(0))
        if used + size > amount(row[0]):
            raise ValueError("claim exceeds execution")
        db.execute("INSERT INTO claims VALUES (?,?,?,?)",
                   (claim_id, execution_id, chain_id, str(size)))
        db.execute("INSERT INTO claim_outbox(claim_id) VALUES (?)", (claim_id,))
        if source_seq is not None:
            db.execute("INSERT INTO claim_sources VALUES (?,?)", (claim_id, int(source_seq)))
        return True


def pending_claims(path):
    """Return durable claims awaiting idempotent application to the chain ledger."""
    path = Path(path)
    if not path.is_file():
        return []
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        rows = db.execute("""
            SELECT c.claim_id,c.execution_id,c.chain_id,c.size,
                   e.coin,e.oid,e.side,e.time_ms,e.price,e.fee,e.size,s.source_seq
            FROM claim_outbox o JOIN claims c USING(claim_id)
            JOIN executions e USING(execution_id)
            LEFT JOIN claim_sources s USING(claim_id)
            WHERE o.applied_at IS NULL ORDER BY e.time_ms,c.claim_id
        """).fetchall()
    return [dict(zip(("claim_id", "execution_id", "chain_id", "size", "coin",
                      "oid", "side", "time_ms", "price", "execution_fee",
                      "execution_size", "source_seq"), row)) for row in rows]


def chain_allocations(path):
    """Read absolute allocated quantities, including claims awaiting P3 creation."""
    path = Path(path)
    if not path.is_file():
        return []
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        rows = db.execute("""
            SELECT c.chain_id,c.size,e.side,e.price,e.fee,e.size,e.oid,e.time_ms
            FROM claims c JOIN executions e USING(execution_id)
            JOIN claim_sources s USING(claim_id)
        """).fetchall()
    return rows


def available_executions(path, coin, side):
    """Return unclaimed execution quantities in chronological order."""
    return sorted(
        (r for r in pool_view(path) if r["coin"] == coin and r["side"] == side
         and amount(r["remaining"]) > 0),
        key=lambda r: (r["time_ms"], r["execution_id"]),
    )


def acknowledge_claim(path, claim_id, applied_at):
    """Call only after the chain ledger has committed the same claim ID."""
    with closing(connect(path)) as db, db:
        cursor = db.execute("""
            UPDATE claim_outbox SET applied_at=COALESCE(applied_at,?)
            WHERE claim_id=?
        """, (int(applied_at), claim_id))
        if cursor.rowcount != 1:
            raise ValueError("unknown claim")


def pool_view(path):
    """Read-only view; never create a database from a web request."""
    path = Path(path)
    if not path.is_file():
        return []
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        rows = db.execute("SELECT * FROM executions ORDER BY time_ms DESC, execution_id").fetchall()
        used = {}
        for key, size in db.execute("SELECT execution_id,size FROM claims"):
            used[key] = used.get(key, Decimal(0)) + amount(size)
    result = []
    for key, coin, oid, side, ts, sz, px, fee in rows:
        claimed = used.get(key, Decimal(0))
        remaining = amount(sz) - claimed
        result.append(dict(execution_id=key, coin=coin, oid=oid, side=side, time_ms=ts,
                           size=sz, price=px, fee=fee, claimed=str(claimed),
                           remaining=str(remaining), remaining_value=str(remaining * amount(px))))
    return result


def plan_claims(execution, candidates, available_size):
    """Plan allocations in P3 sequence order without changing orders or balances.

    Candidates must be supplied by the caller after checking current chain
    accounting and remaining obligation. The execution side must match the
    candidate's reduction side.
    """
    remaining = amount(available_size)
    total = amount(execution["size"])
    if remaining < 0 or remaining > total:
        raise ValueError("invalid available size")
    fee = amount(execution["fee"])
    result = []
    seen = set()
    eligible = []
    for candidate in candidates:
        chain = str(candidate["chain_id"])
        if chain in seen:
            raise ValueError("duplicate chain candidate")
        seen.add(chain)
        if candidate.get("side") != execution["side"]:
            continue
        size = amount(candidate["size"])
        if size > 0:
            eligible.append((int(candidate["seq"]), chain, size))
    for seq, chain, size in sorted(eligible):
        if remaining == 0:
            break
        take = min(size, remaining)
        result.append({"chain_id": chain, "seq": seq, "size": str(take),
                       "price": str(amount(execution["price"])),
                       "fee": str(fee * take / total)})
        remaining -= take
    return result, remaining
