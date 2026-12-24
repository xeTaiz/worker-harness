"""Everything a request handler may depend on, bundled once per process.

Routers read it with ``Depends(get_deps)``; tests build it with fakes.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from fastapi import Request

from .auth.credentials import PasswordService
from .auth.ratelimit import LoginRateLimiter
from .clock import Clock, system_clock
from .config import Config
from .database import Database
from .ports import HeadscaleClient, TailnetResolver, WorkerTransport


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


def get_deps(request: Request) -> Deps:
    return request.app.state.deps
