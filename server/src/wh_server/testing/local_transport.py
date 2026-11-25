"""Test-only ``WorkerTransport`` that runs commands on this host (end-to-end tests).

Stands in for ``tailscale ssh <user>@<worker>``: the command runs under
``bash -c`` locally, with the same stdin, timeout (exit 124) and output bounds
as the production transport. Every worker is assumed to be this host.
"""

from __future__ import annotations

from ..adapters.process import CommandRunner, run_command
from ..ports import TransportResult, WorkerRecord


class LocalShellTransport:
    def __init__(self, runner: CommandRunner = run_command) -> None:
        self._runner = runner
        self.commands: list[tuple[str, str]] = []

    async def run(
        self,
        worker: WorkerRecord,
        command: str,
        *,
        stdin: bytes | None = None,
        timeout: float = 60,
    ) -> TransportResult:
        self.commands.append((worker.id, command))
        return await self._runner(["bash", "-c", command], stdin=stdin, timeout=timeout)
