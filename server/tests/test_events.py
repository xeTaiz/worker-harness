"""Event stream: caller scoping, recipient filter, cursor, JSON mode, SSE framing (CONTRACTS §4.6)."""

from __future__ import annotations

import asyncio
import json
from typing import Any

import httpx
import pytest
from conftest import Identities, bearer

from wh_server.app import create_control_app
from wh_server.database import Row
from wh_server.deps import Deps
from wh_server.repos import events as events_repo
from wh_server.routers.events import StreamSettings, get_stream_settings

EVENTS = "/api/v1/events"


@pytest.fixture
async def alice(identities: Identities) -> tuple[Row, str]:
    user = await identities.user("alice")
    _, token = await identities.api_key(user)
    return user, token


async def emit(deps: Deps, user_id: str, type: str = "job_started", **kw: Any) -> None:
    await events_repo.append_event(deps.db, user_id=user_id, type=type, now=deps.clock(), **kw)


async def test_once_returns_only_callers_events(
    control: httpx.AsyncClient, deps: Deps, identities: Identities, alice: tuple[Row, str]
) -> None:
    user, token = alice
    bob = await identities.user("bob")
    await emit(deps, user["id"], job_id="j1", details={"exit_code": 0})
    await emit(deps, bob["id"], job_id="j2")
    response = await control.get(EVENTS, params={"once": 1}, headers=bearer(token))
    assert response.status_code == 200
    events = response.json()
    assert len(events) == 1
    event = events[0]
    assert set(event) == {
        "sequence", "type", "worker_id", "job_id", "lease_id", "recipient", "details", "created_at"
    }
    assert (event["type"], event["job_id"], event["details"]) == ("job_started", "j1", {"exit_code": 0})


async def test_requires_authentication(control: httpx.AsyncClient) -> None:
    assert (await control.get(EVENTS, params={"once": 1})).status_code == 401


async def test_recipient_filter_and_after_cursor(
    control: httpx.AsyncClient, deps: Deps, alice: tuple[Row, str]
) -> None:
    user, token = alice
    await emit(deps, user["id"], job_id="untargeted")
    await emit(deps, user["id"], job_id="mine", recipient="session-a")
    await emit(deps, user["id"], job_id="other", recipient="session-b")

    async def job_ids(**params: Any) -> list[str]:
        response = await control.get(EVENTS, params={"once": 1, **params}, headers=bearer(token))
        assert response.status_code == 200
        return [event["job_id"] for event in response.json()]

    assert await job_ids() == ["untargeted", "mine", "other"]
    assert await job_ids(recipient="session-a") == ["untargeted", "mine"]
    all_events = (await control.get(EVENTS, params={"once": 1}, headers=bearer(token))).json()
    first = all_events[0]["sequence"]
    assert await job_ids(after=first) == ["mine", "other"]
    assert await job_ids(after=all_events[-1]["sequence"]) == []


async def _read_sse(
    deps: Deps, token: str, query: str, *, until: int, settings: StreamSettings
) -> list[str]:
    """Drive the ASGI app directly (httpx buffers streams) and collect ``until`` SSE blocks."""
    app = create_control_app(deps)
    app.dependency_overrides[get_stream_settings] = lambda: settings
    blocks: list[str] = []
    buffer = ""
    done = asyncio.Event()
    status: list[int] = []

    async def receive() -> dict[str, Any]:
        await done.wait()
        return {"type": "http.disconnect"}

    async def send(message: dict[str, Any]) -> None:
        nonlocal buffer
        if message["type"] == "http.response.start":
            status.append(message["status"])
            headers = dict(message["headers"])
            assert headers[b"content-type"].startswith(b"text/event-stream")
            return
        buffer += message.get("body", b"").decode()
        while "\n\n" in buffer and not done.is_set():
            block, buffer = buffer.split("\n\n", 1)
            blocks.append(block)
            if len(blocks) >= until:
                done.set()

    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "https",
        "path": EVENTS,
        "raw_path": EVENTS.encode(),
        "query_string": query.encode(),
        "root_path": "",
        "headers": [(b"host", b"wh.test"), (b"authorization", f"Bearer {token}".encode())],
        "client": ("127.0.0.1", 50000),
        "server": ("wh.test", 443),
    }
    await asyncio.wait_for(app(scope, receive, send), timeout=5)
    assert status == [200]
    return blocks


async def test_sse_frames_cursor_and_keepalive(deps: Deps, alice: tuple[Row, str]) -> None:
    user, token = alice
    await emit(deps, user["id"], job_id="skipped")
    await emit(deps, user["id"], job_id="j1", recipient="r1")
    await emit(deps, user["id"], job_id="j2", recipient="r2")
    rows = await deps.db.fetchall("SELECT sequence FROM events ORDER BY sequence")
    settings = StreamSettings(poll_seconds=0.01, keepalive_seconds=0.05)

    blocks = await _read_sse(
        deps, token, f"after={rows[0]['sequence']}&recipient=r1", until=2, settings=settings
    )
    frame, keepalive = blocks
    lines = frame.split("\n")
    assert lines[0] == f"id: {rows[1]['sequence']}"
    assert lines[1] == "event: wh-event"
    assert lines[2].startswith("data: ")
    data = json.loads(lines[2].removeprefix("data: "))
    assert (data["job_id"], data["recipient"], data["sequence"]) == ("j1", "r1", rows[1]["sequence"])
    assert keepalive.startswith(":")


async def test_sse_delivers_new_events(deps: Deps, alice: tuple[Row, str]) -> None:
    user, token = alice
    settings = StreamSettings(poll_seconds=0.01, keepalive_seconds=60)

    async def later() -> None:
        await asyncio.sleep(0.05)
        await emit(deps, user["id"], job_id="late")

    task = asyncio.create_task(later())
    blocks = await _read_sse(deps, token, "", until=1, settings=settings)
    await task
    assert json.loads(blocks[0].split("\n")[2].removeprefix("data: "))["job_id"] == "late"
