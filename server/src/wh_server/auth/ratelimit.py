"""Failed-login rate limiting and client address resolution."""

from __future__ import annotations

import time
from collections import deque
from collections.abc import Callable
from ipaddress import ip_address

from starlette.requests import HTTPConnection


class LoginRateLimiter:
    """At most ``limit`` failed logins per ``window`` seconds for each key.

    Attempts are reserved before the password check so concurrent requests
    cannot exceed the limit while verification is in flight.
    """

    def __init__(
        self,
        limit: int = 5,
        window_seconds: float = 60.0,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self.limit = limit
        self.window = window_seconds
        self._monotonic = monotonic
        self._failures: dict[str, deque[float]] = {}
        self._in_flight: dict[str, int] = {}

    def _prune(self, key: str, now: float) -> deque[float]:
        bucket = self._failures.get(key)
        if bucket is None:
            return deque()
        while bucket and now - bucket[0] >= self.window:
            bucket.popleft()
        if not bucket:
            del self._failures[key]
        return bucket

    def reserve(self, keys: list[str]) -> int:
        """Reserve one attempt on every key; 0 on success, else Retry-After seconds."""
        now = self._monotonic()
        waits: list[float] = []
        for key in keys:
            bucket = self._prune(key, now)
            if len(bucket) + self._in_flight.get(key, 0) >= self.limit:
                waits.append(self.window - (now - bucket[0]) if bucket else 1.0)
        if waits:
            return max(1, int(max(waits) + 0.999))
        for key in keys:
            self._in_flight[key] = self._in_flight.get(key, 0) + 1
        return 0

    def release(self, keys: list[str], *, failed: bool) -> None:
        now = self._monotonic()
        for key in keys:
            remaining = self._in_flight.get(key, 0) - 1
            if remaining > 0:
                self._in_flight[key] = remaining
            else:
                self._in_flight.pop(key, None)
            if failed:
                self._failures.setdefault(key, deque()).append(now)


def client_address(connection: HTTPConnection, trusted_hops: int) -> str:
    """Peer address, or the browser address as appended by ``trusted_hops`` proxies.

    Entries left of the first trusted proxy's append are client-supplied and
    ignored; a header shorter than the hop count falls back to the peer.
    """
    peer = connection.client.host if connection.client else "unknown"
    if trusted_hops <= 0:
        return peer
    hops = [h.strip() for h in connection.headers.get("x-forwarded-for", "").split(",") if h.strip()]
    if len(hops) < trusted_hops:
        return peer
    try:
        return str(ip_address(hops[-trusted_hops]))
    except ValueError:
        return peer
