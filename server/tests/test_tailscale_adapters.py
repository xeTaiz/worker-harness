from __future__ import annotations

import json
import sys
from collections.abc import Sequence

import pytest

from wh_server.adapters.process import TIMEOUT_EXIT_CODE, run_command
from wh_server.adapters.tailscale import TailscaleSshTransport, TailscaleWhois
from wh_server.ports import TransportResult, WorkerRecord

SOCKET = "/run/ts.sock"


class RecordingRunner:
    def __init__(self, result: TransportResult) -> None:
        self.result = result
        self.calls: list[tuple[list[str], bytes | None, float]] = []

    async def __call__(
        self, argv: Sequence[str], *, stdin: bytes | None, timeout: float
    ) -> TransportResult:
        self.calls.append((list(argv), stdin, timeout))
        return self.result


WHOIS_OUTPUT = {
    "Node": {
        "ID": 12345,
        "Name": "gpu-1.wh.example.",
        "ComputedName": "gpu-1",
        "Addresses": ["100.64.0.5/32", "fd7a:115c:a1e0::5/128"],
        "Tags": ["tag:wh-worker-shared"],
        "Hostinfo": {"Hostname": "gpu-host"},
    },
    "UserProfile": {"LoginName": "tagged-devices"},
}


async def test_whois_parses_identity() -> None:
    runner = RecordingRunner(TransportResult(exit_code=0, stdout=json.dumps(WHOIS_OUTPUT), stderr=""))
    identity = await TailscaleWhois(SOCKET, runner).whois("100.64.0.5")
    assert runner.calls[0][0] == ["tailscale", f"--socket={SOCKET}", "whois", "--json", "100.64.0.5"]
    assert identity is not None
    assert identity.node_id == "12345"
    assert identity.hostname == "gpu-host"
    assert identity.dns_name == "gpu-1.wh.example"
    assert identity.addresses == ["100.64.0.5", "fd7a:115c:a1e0::5"]
    assert identity.tags == ["tag:wh-worker-shared"]


@pytest.mark.parametrize(
    "result",
    [
        TransportResult(exit_code=1, stdout="", stderr="no such peer"),
        TransportResult(exit_code=0, stdout="not json", stderr=""),
        TransportResult(exit_code=0, stdout=json.dumps({"UserProfile": {}}), stderr=""),
    ],
)
async def test_whois_unknown_peer_is_none(result: TransportResult) -> None:
    assert await TailscaleWhois(SOCKET, RecordingRunner(result)).whois("100.64.0.9") is None


async def test_ssh_transport_command_shape() -> None:
    runner = RecordingRunner(TransportResult(exit_code=0, stdout="ok", stderr=""))
    worker = WorkerRecord(
        id="w1", name="gpu-1", kind="shared", dns_name="gpu-1.wh.example",
        ssh_user="alice", harness_dir="/home/alice/.wh",
    )
    result = await TailscaleSshTransport(SOCKET, runner).run(
        worker, "echo 'hi' && ls", stdin=b"data", timeout=5
    )
    assert result.stdout == "ok"
    argv, stdin, timeout = runner.calls[0]
    assert argv == [
        "tailscale", f"--socket={SOCKET}", "ssh", "alice@gpu-1.wh.example", "--",
        "bash", "-c", "'echo '\"'\"'hi'\"'\"' && ls'",
    ]
    assert (stdin, timeout) == (b"data", 5)


async def test_run_command_passes_stdin_and_exit_code() -> None:
    result = await run_command(
        [sys.executable, "-c", "import sys; d=sys.stdin.read(); print(d.upper()); sys.exit(3)"],
        stdin=b"hello",
    )
    assert (result.exit_code, result.stdout.strip()) == (3, "HELLO")


async def test_run_command_times_out() -> None:
    result = await run_command([sys.executable, "-c", "import time; time.sleep(30)"], timeout=0.5)
    assert result.exit_code == TIMEOUT_EXIT_CODE
    assert "timed out" in result.stderr


async def test_run_command_bounds_output() -> None:
    result = await run_command(
        [sys.executable, "-c", "print('x' * 100000)"], max_output_bytes=1000
    )
    assert result.exit_code == 0
    assert len(result.stdout) == 1000
    assert "truncated" in result.stderr
