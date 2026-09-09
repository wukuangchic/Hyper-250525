#!/usr/bin/env python3
"""Rotate worker JSONL only while its writer and ledger are idle."""
import argparse
import contextlib
import fcntl
import gzip
import os
from pathlib import Path
import shutil
import time

from grid_economic_ledger import connect_db, ingest_audit, ledger_lock, meta_get


@contextlib.contextmanager
def exclusive(path):
    with path.open('a') as handle:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def rotate(path):
    stat = path.stat()
    archived = path.with_name(path.name + '.rotated-' + str(time.time_ns()))
    # The worker opens each append separately; its batch lock excludes writes.
    path.rename(archived)
    with path.open('x'):
        pass
    os.chmod(path, stat.st_mode & 0o777)
    return archived


def maintain(state_dir, max_bytes=32 * 1024 * 1024, retention_days=30):
    log_dir = state_dir / 'logs'
    audit = log_dir / 'trail-action-audit.jsonl'
    db = state_dir / 'grid-economic-ledger.sqlite3'
    rotated = []
    with exclusive(state_dir / 'log-maintenance.lock'):
        with exclusive(state_dir / 'server_batch.lock'), ledger_lock(db, blocking=False):
            # Never initialize an empty ledger merely to rotate its source.
            if not db.exists():
                raise RuntimeError('existing economic ledger is required')
            connection = connect_db(db)
            try:
                ingest_audit(connection, audit)
                connection.commit()
                if audit.exists() and int(meta_get(connection, 'audit_offset') or 0) != audit.stat().st_size:
                    raise RuntimeError('audit has an incomplete final record; rotation deferred')
                for name in ('trail-action-audit.jsonl', 'trail-api-timing.jsonl', 'trail-rate-limit.jsonl'):
                    path = log_dir / name
                    if path.exists() and path.stat().st_size >= max_bytes:
                        rotated.append(rotate(path))
                # Commit the new generation before compressing the old inode.
                ingest_audit(connection, audit)
                connection.commit()
            finally:
                connection.close()
        # Expensive compression does not block a worker round or ledger fetch.
        for name in ('trail-action-audit.jsonl', 'trail-api-timing.jsonl', 'trail-rate-limit.jsonl'):
            for archive in log_dir.glob(name + '.rotated-*'):
                if archive.name.endswith(('.gz', '.tmp')):
                    continue
                target = Path(str(archive) + '.gz')
                temporary = Path(str(target) + '.tmp')
                with archive.open('rb') as source, gzip.open(temporary, 'wb', compresslevel=6) as dest:
                    shutil.copyfileobj(source, dest, 1024 * 1024)
                temporary.replace(target)
                archive.unlink()
            for archive in log_dir.glob(name + '.rotated-*.gz'):
                if archive.stat().st_mtime < time.time() - retention_days * 86400:
                    archive.unlink()
    return [p.name for p in rotated]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--state-dir', type=Path, default=Path(os.environ.get('SIMPLE_HYPER_STATE_DIR', '/var/lib/simple-hyper')))
    args = parser.parse_args()
    try:
        print('simple-hyper-log-maintenance: rotated', maintain(args.state_dir))
    except BlockingIOError:
        print('simple-hyper-log-maintenance: worker or ledger busy; deferred')


if __name__ == '__main__':
    main()
