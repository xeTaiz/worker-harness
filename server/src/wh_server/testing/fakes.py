"""In-memory fakes of the outbound ports, for tests only."""

from __future__ import annotations

from dataclasses import dataclass, field

from ..ports import TailnetIdentity, TransportResult, WorkerRecord


class FakeTailnetResolver:
    """Identities keyed by peer IP; unknown IPs resolve to None."""

    def __init__(self, identities: dict[str, TailnetIdentity] | None = None) -> None:
        self.identities: dict[str, TailnetIdentity] = dict(identities or {})
        self.calls: list[str] = []

    async def whois(self, peer_ip: str) -> TailnetIdentity | None:
        self.calls.append(peer_ip)
        return self.identities.get(peer_ip)


@dataclass(frozen=True)
class TransportCall:
    worker_id: str
    command: str
    stdin: bytes | None
    timeout: float


@dataclass
class FakeWorkerTransport:
    """Responses scripted by command prefix (longest match wins); default exit 0, no output."""

    responses: dict[str, TransportResult] = field(default_factory=dict)
    default: TransportResult = field(
        default_factory=lambda: TransportResult(exit_code=0, stdout="", stderr="")
    )
    calls: list[TransportCall] = field(default_factory=list)

    def script(self, prefix: str, *, exit_code: int = 0, stdout: str = "", stderr: str = "") -> None:
        self.responses[prefix] = TransportResult(exit_code=exit_code, stdout=stdout, stderr=stderr)

    async def run(
        self,
        worker: WorkerRecord,
        command: str,
        *,
        stdin: bytes | None = None,
        timeout: float = 60,
    ) -> TransportResult:
        self.calls.append(TransportCall(worker.id, command, stdin, timeout))
        matches = [prefix for prefix in self.responses if command.startswith(prefix)]
        if not matches:
            return self.default
        return self.responses[max(matches, key=len)]


@dataclass(frozen=True)
class PreauthKeyCall:
    tags: tuple[str, ...]
    ephemeral: bool
    reusable: bool
    expires_in_seconds: int


@dataclass
class FakeHeadscaleClient:
    """Records ensured tags, issued keys (``hskey-1``, ``hskey-2``, …) and deleted nodes."""

    tags: list[str] = field(default_factory=list)
    preauth_keys: list[PreauthKeyCall] = field(default_factory=list)
    deleted_nodes: list[str] = field(default_factory=list)

    async def ensure_tag(self, tag: str) -> None:
        if tag not in self.tags:
            self.tags.append(tag)

    async def create_preauth_key(
        self, *, tags: list[str], ephemeral: bool, reusable: bool, expires_in_seconds: int
    ) -> str:
        self.preauth_keys.append(PreauthKeyCall(tuple(tags), ephemeral, reusable, expires_in_seconds))
        return f"hskey-{len(self.preauth_keys)}"

    async def delete_node(self, node_id: str) -> None:
        self.deleted_nodes.append(node_id)


class FakeClock:
    """Manually advanced wall clock (Unix seconds)."""

    def __init__(self, now: float = 1_800_000_000.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds
