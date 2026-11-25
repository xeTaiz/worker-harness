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

Loop = Callable[[Deps], Awaitable[None]]

BACKGROUND_LOOPS: tuple[tuple[str, Loop], ...] = ()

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
