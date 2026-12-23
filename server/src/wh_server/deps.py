"""Everything a request handler may depend on, bundled once per process.

Routers read it with ``Depends(get_deps)``; tests build it with fakes.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field

from fastapi import Request

from .auth.credentials import PasswordService
from .auth.ratelimit import LoginRateLimiter
from .clock import Clock, system_clock
from .config import Config
from .database import Database
from .ports import HeadscaleClient, TailnetResolver, WorkerTransport

UpstreamResolver = Callable[[str, int], str]
"""Base URL (``http://host:port``) of a worker's Tailnet address and port (tunnel proxy)."""


def tailnet_upstream(address: str, port: int) -> str:
    """A worker port over the Tailnet. ``address`` is the worker's Tailnet IPv4: in
    userspace networking tailscaled forwards it to ``127.0.0.1:<port>`` on the worker."""
    return f"http://{address}:{port}"


@dataclass
class Deps:
    db: Database
    config: Config
    tailnet: TailnetResolver
    transport: WorkerTransport
    headscale: HeadscaleClient
    passwords: PasswordService
    clock: Clock = system_clock
    login_limiter: LoginRateLimiter = field(default_factory=LoginRateLimiter)
    tunnel_upstream: UpstreamResolver = tailnet_upstream
    started_at: float = field(init=False)
    """When this process started; worker silence before it is not counted."""

    def __post_init__(self) -> None:
        self.started_at = self.clock()


def get_deps(request: Request) -> Deps:
    return request.app.state.deps
