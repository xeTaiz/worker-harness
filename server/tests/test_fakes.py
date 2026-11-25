from __future__ import annotations

from wh_server.ports import WorkerRecord
from wh_server.testing.fakes import FakeWorkerTransport

WORKER = WorkerRecord(
    id="w1", name="w", kind="shared", dns_name="w.ts", ssh_user="u", harness_dir="/h"
)


async def test_transport_fake_uses_longest_matching_prefix() -> None:
    transport = FakeWorkerTransport()
    transport.script("python3", stdout="generic")
    transport.script("python3 /h/bin/wh_runner", stdout="runner")
    assert (await transport.run(WORKER, "python3 /h/bin/wh_runner probe x")).stdout == "runner"
    assert (await transport.run(WORKER, "python3 -V")).stdout == "generic"
    assert (await transport.run(WORKER, "ls")).exit_code == 0
    assert [c.command for c in transport.calls] == [
        "python3 /h/bin/wh_runner probe x", "python3 -V", "ls"
    ]
