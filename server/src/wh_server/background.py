"""Long-running server loops (dispatch, reconciliation, sweeps).

Extending: a slice adds ``async def loop(deps: Deps) -> None`` (runs forever,
sleeps between passes) and one entry in ``BACKGROUND_LOOPS``. A crashing loop is
logged and restarted after a short delay; it never takes the server down.
Tests call single passes directly, never these supervisors.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable

from .deps import Deps
from .services.leases import lease_expiry_loop
from .services.workers import offline_sweep_loop
from .services.reconcile import loop as reconcile_loop
from .services.ssh_access import loop as ssh_listener_loop
from .services.worker_updates import loop as worker_update_loop

Loop = Callable[[Deps], Awaitable[None]]

BACKGROUND_LOOPS: tuple[tuple[str, Loop], ...] = (
    ("lease_expiry", lease_expiry_loop),
    ("worker_offline_sweep", offline_sweep_loop),
    ("job_reconcile", reconcile_loop),
    ("ssh_listener_sweep", ssh_listener_loop),
    ("worker_update_sweep", worker_update_loop),
)

log = logging.getLogger(__name__)


async def _supervise(name: str, loop: Loop, deps: Deps, restart_delay: float) -> None:
    while True:
        try:
            await loop(deps)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("background loop %s crashed; restarting", name)
        await asyncio.sleep(restart_delay)


async def run_background(deps: Deps, *, restart_delay: float = 5.0) -> None:
    await asyncio.gather(*(_supervise(name, loop, deps, restart_delay) for name, loop in BACKGROUND_LOOPS))
