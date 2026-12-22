"""Parallel read-only inputs for the realtime P2 context."""
from __future__ import annotations

import copy
import threading
import time
from concurrent.futures import ThreadPoolExecutor, wait
from typing import Any


_executor = ThreadPoolExecutor(max_workers=3, thread_name_prefix="p2-context")
_thread = threading.local()


def _thread_info(raw: Any) -> Any:
    """Reuse a separate HTTP session per thread for read-only SDK calls."""
    from hl_order import CachedInfo
    from requests import Session

    if getattr(_thread, "source", None) is not raw:
        old = getattr(_thread, "session", None)
        if old is not None:
            old.close()
        session = Session()
        original = raw.session
        session.headers.update(original.headers)
        session.proxies.update(original.proxies)
        session.verify = original.verify
        session.cert = original.cert
        session.trust_env = original.trust_env
        session.auth = original.auth
        clone = copy.copy(raw)
        clone.session = session
        _thread.source, _thread.session, _thread.info = raw, session, clone
    return CachedInfo(_thread.info)


class _PrefetchedInfo:
    def __init__(self, original: Any, calls: dict) -> None:
        self.original = original
        self.calls = calls

    def __getattr__(self, name: str) -> Any:
        if name not in self.calls:
            return getattr(self.original, name)
        expected_args, expected_kwargs, future = self.calls[name]

        def read(*args: Any, **kwargs: Any) -> Any:
            if args != expected_args or kwargs != expected_kwargs:
                return getattr(self.original, name)(*args, **kwargs)
            return future.result()

        return read


def prefetch_context(info: Any, account: str, dex: str) -> tuple[Any, dict]:
    """Fetch independent inputs concurrently, preserving each call's error behavior."""
    from hl_order import CachedInfo
    from hyperliquid.info import Info

    # The worker wraps the SDK in its timing proxy. Only fork known SDK clients.
    proxy = vars(info).get("_info") if isinstance(info, CachedInfo) else None
    raw = vars(proxy).get("_worker_api_target") if proxy is not None else None
    if not isinstance(raw, Info) or not hasattr(raw, "session"):
        return info, {}

    specs = {
        "post": (("/info", {"type": "userRateLimit", "user": account}), {}),
        "all_mids": ((dex,), {}),
        "user_state": ((account,), {"dex": dex}),
        "spot_user_state": ((account,), {}),
        "frontend_open_orders": ((account,), {"dex": dex}),
    }
    timings: dict[str, float] = {}

    def fetch(name: str, args: tuple, kwargs: dict) -> Any:
        started = time.monotonic()
        try:
            return getattr(_thread_info(raw), name)(*args, **kwargs)
        finally:
            timings[name] = round((time.monotonic() - started) * 1000, 1)

    calls = {name: (args, kwargs, _executor.submit(fetch, name, args, kwargs))
             for name, (args, kwargs) in specs.items()}
    wait([call[2] for call in calls.values()])
    return _PrefetchedInfo(info, calls), timings
