"""Tailscale CLI adapters: WhoIs resolution and ``tailscale ssh`` transport."""

from __future__ import annotations

import json
import logging
import shlex
from typing import Any

from ..ports import TailnetIdentity, TransportResult, WorkerRecord
from .process import CommandRunner, run_command

log = logging.getLogger(__name__)

WHOIS_TIMEOUT = 10.0


def _tailscale(socket: str, *args: str) -> list[str]:
    return ["tailscale", f"--socket={socket}", *args]


def parse_whois(payload: dict[str, Any]) -> TailnetIdentity | None:
    """Map ``tailscale whois --json`` output to an identity; None without a node."""
    node = payload.get("Node")
    if not isinstance(node, dict) or not node.get("ID"):
        return None
    return TailnetIdentity(
        node_id=str(node["ID"]),
        hostname=str((node.get("Hostinfo") or {}).get("Hostname") or node.get("ComputedName") or ""),
        dns_name=str(node.get("Name") or "").rstrip("."),
        addresses=[str(a).split("/")[0] for a in node.get("Addresses") or []],
        tags=[str(t) for t in node.get("Tags") or []],
    )


class TailscaleWhois:
    def __init__(self, socket: str, runner: CommandRunner = run_command) -> None:
        self._socket = socket
        self._runner = runner

    async def whois(self, peer_ip: str) -> TailnetIdentity | None:
        result = await self._runner(
            _tailscale(self._socket, "whois", "--json", peer_ip), stdin=None, timeout=WHOIS_TIMEOUT
        )
        if result.exit_code != 0:
            log.info("whois %s failed (%d): %s", peer_ip, result.exit_code, result.stderr.strip())
            return None
        try:
            payload = json.loads(result.stdout)
        except ValueError:
            log.warning("whois %s returned non-JSON output", peer_ip)
            return None
        return parse_whois(payload) if isinstance(payload, dict) else None


class TailscaleSshTransport:
    """``tailscale ssh <ssh_user>@<dns_name> -- <cmd>``; the command runs in the remote login shell."""

    def __init__(self, socket: str, runner: CommandRunner = run_command) -> None:
        self._socket = socket
        self._runner = runner

    def argv(self, worker: WorkerRecord, command: str) -> list[str]:
        if not worker.ssh_user or not worker.dns_name:
            raise ValueError(f"worker {worker.id} has no SSH address")
        target = f"{worker.ssh_user}@{worker.dns_name}"
        return _tailscale(self._socket, "ssh", target, "--", "bash", "-c", shlex.quote(command))

    async def run(
        self,
        worker: WorkerRecord,
        command: str,
        *,
        stdin: bytes | None = None,
        timeout: float = 60,
    ) -> TransportResult:
        return await self._runner(self.argv(worker, command), stdin=stdin, timeout=timeout)
