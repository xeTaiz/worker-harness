"""Shared fixtures: tmp database, both apps wired to fakes, identity helpers.

Later slices reuse these: ``deps`` (fakes reachable as ``deps.tailnet``,
``deps.transport``, ``deps.headscale``, ``clock``), ``control``/``registration``
httpx clients, and ``identities`` to create users, admins, web sessions and keys.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path

import httpx
import pytest
from argon2 import PasswordHasher

from wh_server.app import create_control_app, create_registration_app
from wh_server.auth.credentials import PasswordService
from wh_server.auth.ratelimit import LoginRateLimiter
from wh_server.config import Config
from wh_server.database import Database, Row
from wh_server.deps import Deps
from wh_server.services import dispatch, identity
from wh_server.testing.fakes import (
    FakeClock,
    FakeHeadscaleClient,
    FakeTailnetResolver,
    FakeWorkerTransport,
)

WEB_ORIGIN = "https://wh.test"
PUBLIC_URL = "https://wh.test"
DEFAULT_PASSWORD = "correct horse battery"
TUNNEL_DOMAIN = "t.wh.test"


def make_config(tmp_path: Path, **overrides: object) -> Config:
    values: dict[str, object] = dict(
        db_path=tmp_path / "wh.sqlite",
        public_url=PUBLIC_URL,
        web_origin=WEB_ORIGIN,
        web_dir=None,
        tailscale_socket=str(tmp_path / "tailscaled.sock"),
        headscale_url="https://hs.test",
        headscale_api_key_file=tmp_path / "headscale_api_key",
        headscale_user="wh",
        worker_image="docker://example/wh-worker:test",
        trusted_proxy_hops=0,
        assets_dir=tmp_path / "assets",
        tunnel_domain=TUNNEL_DOMAIN,
    )
    values.update(overrides)
    return Config(**values)  # type: ignore[arg-type]


@pytest.fixture
def config(tmp_path: Path) -> Config:
    return make_config(tmp_path)


@pytest.fixture
async def db(config: Config) -> AsyncIterator[Database]:
    database = await Database.open(config.db_path)
    yield database
    await database.close()


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture(scope="session")
def passwords() -> PasswordService:
    """Argon2id with test-speed parameters (same algorithm, cheaper cost)."""
    return PasswordService(PasswordHasher(time_cost=1, memory_cost=8, parallelism=1))


@pytest.fixture
def deps(db: Database, config: Config, clock: FakeClock, passwords: PasswordService) -> Deps:
    return Deps(
        db=db,
        config=config,
        tailnet=FakeTailnetResolver(),
        transport=FakeWorkerTransport(),
        headscale=FakeHeadscaleClient(),
        passwords=passwords,
        clock=clock,
        login_limiter=LoginRateLimiter(monotonic=clock),
    )


@pytest.fixture
async def control(deps: Deps) -> AsyncIterator[httpx.AsyncClient]:
    """Control-API client; requests come from a loopback peer and send no Origin by default."""
    transport = httpx.ASGITransport(app=create_control_app(deps), client=("127.0.0.1", 50000))
    async with httpx.AsyncClient(transport=transport, base_url=PUBLIC_URL) as client:
        yield client


@pytest.fixture
async def registration(deps: Deps) -> AsyncIterator[httpx.AsyncClient]:
    """Registration-listener client from Tailnet peer 100.64.0.10 (resolve it via ``deps.tailnet``)."""
    transport = httpx.ASGITransport(
        app=create_registration_app(deps), client=("100.64.0.10", 50000)
    )
    async with httpx.AsyncClient(transport=transport, base_url="http://wh-orch:12888") as client:
        yield client


async def launched(deps: Deps) -> None:
    """Wait for the launches that run in the background."""
    await asyncio.gather(*dispatch._state(deps).launches.values())

@dataclass
class WebSession:
    """A logged-in browser: send ``headers`` on every request (cookie, Origin, CSRF)."""

    user: Row
    cookie: str
    csrf_token: str

    @property
    def headers(self) -> dict[str, str]:
        return {
            "Cookie": f"wh_session={self.cookie}",
            "Origin": WEB_ORIGIN,
            "X-CSRF-Token": self.csrf_token,
        }


@dataclass
class Identities:
    deps: Deps
    control: httpx.AsyncClient

    async def user(
        self,
        username: str = "alice",
        *,
        is_admin: bool = False,
        password: str = DEFAULT_PASSWORD,
    ) -> Row:
        return await identity.create_user(
            self.deps.db,
            username=username,
            display_name=username.title(),
            password_hash=await self.deps.passwords.hash(password),
            is_admin=is_admin,
            now=self.deps.clock(),
        )

    async def admin(self, username: str = "root", *, password: str = DEFAULT_PASSWORD) -> Row:
        """The bootstrap admin (also creates the ``shared`` group)."""
        return await identity.bootstrap_admin(
            self.deps.db,
            username=username,
            display_name=username.title(),
            password_hash=await self.deps.passwords.hash(password),
            now=self.deps.clock(),
        )

    async def web_session(self, user: Row, *, password: str = DEFAULT_PASSWORD) -> WebSession:
        response = await self.control.post(
            "/api/v1/auth/login",
            json={"username": user["username"], "password": password},
            headers={"Origin": WEB_ORIGIN},
        )
        assert response.status_code == 200, response.text
        cookie = response.cookies.get("wh_session")
        assert cookie
        self.control.cookies.clear()
        return WebSession(user=user, cookie=cookie, csrf_token=response.json()["csrf_token"])

    async def api_key(self, user: Row, label: str = "test") -> tuple[Row, str]:
        """(key row, ``whk_`` token); use ``bearer(token)`` as headers."""
        return await identity.issue_api_key(self.deps.db, user["id"], label, now=self.deps.clock())


def bearer(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


@pytest.fixture
def identities(deps: Deps, control: httpx.AsyncClient) -> Identities:
    return Identities(deps, control)
