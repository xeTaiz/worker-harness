"""Outbound ports (CONTRACTS §2). Production adapters live in ``adapters/``; fakes in ``testing/fakes.py``."""

from __future__ import annotations

from typing import Literal, Protocol

from pydantic import BaseModel


class TailnetIdentity(BaseModel):
    node_id: str
    hostname: str
    dns_name: str
    addresses: list[str]
    tags: list[str]


class TailnetResolver(Protocol):
    async def whois(self, peer_ip: str) -> TailnetIdentity | None: ...


class TransportResult(BaseModel):
    exit_code: int
    stdout: str
    stderr: str


class WorkerRecord(BaseModel):
    """What a transport needs to reach one registered worker."""

    id: str
    name: str
    kind: Literal["personal", "shared", "ephemeral", "pool"]

    dns_name: str
    ssh_user: str
    harness_dir: str


class WorkerTransport(Protocol):
    async def run(
        self,
        worker: WorkerRecord,
        command: str,
        *,
        stdin: bytes | None = None,
        timeout: float = 60,
    ) -> TransportResult: ...


class HeadscaleClient(Protocol):
    async def ensure_tag(self, tag: str) -> None: ...

    async def create_preauth_key(
        self, *, tags: list[str], ephemeral: bool, reusable: bool, expires_in_seconds: int
    ) -> str: ...

    async def delete_node(self, node_id: str) -> None: ...
