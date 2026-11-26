"""The caller's event stream (CONTRACTS §4.6).

SSE frames are ``id: <sequence>`` / ``event: wh-event`` / ``data: <Event JSON>``;
an idle stream sends a ``: keepalive`` comment every ``keepalive_seconds``.
The credential is re-validated on every keepalive tick; once the API key is
revoked, the session expired or the user disabled, the stream ends.
``?once=1`` returns the pending events as a JSON list instead. Timing comes from
the ``get_stream_settings`` dependency so tests can override it.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any

from fastapi import APIRouter, Depends, Header, Query
from fastapi.responses import JSONResponse, Response, StreamingResponse

from ..auth.principal import Principal, credential_valid, require_user
from ..database import Row
from ..deps import Deps, get_deps
from ..repos import events as events_repo

router = APIRouter(prefix="/api/v1/events", tags=["events"])


@dataclass(frozen=True)
class StreamSettings:
    poll_seconds: float = 1.0
    keepalive_seconds: float = 15.0


def get_stream_settings() -> StreamSettings:
    return StreamSettings()


def event_view(row: Row) -> dict[str, Any]:
    return {
        "sequence": row["sequence"],
        "type": row["type"],
        "worker_id": row["worker_id"],
        "job_id": row["job_id"],
        "lease_id": row["lease_id"],
        "recipient": row["recipient"],
        "details": json.loads(row["details"]),
        "created_at": row["created_at"],
    }


def sse_frame(event: dict[str, Any]) -> str:
    return f"id: {event['sequence']}\nevent: wh-event\ndata: {json.dumps(event, separators=(',', ':'))}\n\n"


async def _stream(
    deps: Deps, principal: Principal, after: int, recipient: str | None, settings: StreamSettings
) -> AsyncIterator[str]:
    loop = asyncio.get_running_loop()
    cursor = after
    last_output = last_check = loop.time()
    while True:
        if loop.time() - last_check >= settings.keepalive_seconds:
            if not await credential_valid(deps, principal):
                return
            last_check = loop.time()
        rows = await events_repo.list_events(
            deps.db, user_id=principal.user_id, after=cursor, recipient=recipient
        )
        for row in rows:
            cursor = row["sequence"]
            yield sse_frame(event_view(row))
        if rows:
            last_output = loop.time()
        elif loop.time() - last_output >= settings.keepalive_seconds:
            yield ": keepalive\n\n"
            last_output = loop.time()
        await asyncio.sleep(settings.poll_seconds)


@router.get("")
async def events(
    after: int | None = Query(default=None, ge=0),
    recipient: str | None = Query(default=None, max_length=200),
    once: bool = False,
    last_event_id: str | None = Header(default=None),
    principal: Principal = Depends(require_user),
    deps: Deps = Depends(get_deps),
    settings: StreamSettings = Depends(get_stream_settings),
) -> Response:
    if after is None:
        after = int(last_event_id) if last_event_id and last_event_id.isdecimal() else 0
    if once:
        rows = await events_repo.list_events(
            deps.db, user_id=principal.user_id, after=after, recipient=recipient
        )
        return JSONResponse([event_view(row) for row in rows])
    return StreamingResponse(
        _stream(deps, principal, after, recipient, settings),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )
