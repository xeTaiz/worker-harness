"""Jobs (CONTRACTS §4.4): submit, list, read, edit, stop, logs (tail and SSE stream)."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from typing import Any, Literal

from fastapi import APIRouter, Depends, Header, Query
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, ConfigDict, Field

from ..auth.principal import Principal, require_user
from ..deps import Deps, get_deps
from ..errors import ApiError
from ..repos import jobs as jobs_repo
from ..services import jobs as jobs_service
from ..services import runner_staging
from ..services import workers as workers_service
from ..services.jobs import JobCreate, JobUpdate

router = APIRouter(prefix="/api/v1/jobs", tags=["jobs"])

JobState = Literal[
    "queued", "starting", "running", "stopping", "finished", "failed", "stopped", "waiting_for_worker"
]

class StopRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    reason: str | None = Field(default=None, min_length=1, max_length=200)

@dataclass(frozen=True)
class LogStreamSettings:
    poll_seconds: float = 1.0
    keepalive_seconds: float = 15.0
    monotonic: Callable[[], float] = time.monotonic

def get_log_stream_settings() -> LogStreamSettings:
    return LogStreamSettings()


async def resolved_job_id(
    job_id: str, principal: Principal = Depends(require_user), deps: Deps = Depends(get_deps)
) -> str:
    """The path's job id, which may be a unique prefix of 8-35 characters."""
    return await jobs_service.resolve_job_id(deps.db, principal, job_id)

@router.post("", status_code=201)
async def submit(
    req: JobCreate, principal: Principal = Depends(require_user), deps: Deps = Depends(get_deps)
) -> Any:
    view, created = await jobs_service.submit_job(deps, principal, req)
    return view if created else JSONResponse(view, status_code=200)

@router.get("")
async def list_jobs(
    worker_id: str | None = None,
    state: JobState | None = None,
    limit: int = Query(default=100, ge=1, le=1000),
    all: bool = False,
    principal: Principal = Depends(require_user),
    deps: Deps = Depends(get_deps),
) -> list[dict[str, Any]]:
    return await jobs_service.list_jobs(
        deps, principal, all_users=all, worker_id=worker_id, state=state, limit=limit
    )

@router.get("/{job_id}")
async def get_job(
    job_id: str = Depends(resolved_job_id),
    principal: Principal = Depends(require_user),
    deps: Deps = Depends(get_deps),
) -> dict[str, Any]:
    return await jobs_service.get_job(deps, principal, job_id)

@router.patch("/{job_id}")
async def update_job(
    req: JobUpdate,
    job_id: str = Depends(resolved_job_id),
    principal: Principal = Depends(require_user),
    deps: Deps = Depends(get_deps),
) -> dict[str, Any]:
    return await jobs_service.update_job(deps, principal, job_id, req)

@router.post("/{job_id}/stop")
async def stop_job(
    req: StopRequest | None = None,
    job_id: str = Depends(resolved_job_id),
    principal: Principal = Depends(require_user),
    deps: Deps = Depends(get_deps),
) -> dict[str, Any]:
    return await jobs_service.stop_job(deps, principal, job_id, req.reason if req else None)

@router.get("/{job_id}/logs")
async def logs(
    job_id: str = Depends(resolved_job_id),
    tail: int | None = Query(default=None, ge=1, le=10000),
    after: int | None = Query(default=None, ge=0),
    principal: Principal = Depends(require_user),
    deps: Deps = Depends(get_deps),
) -> dict[str, Any]:
    if tail is not None and after is not None:
        raise ApiError(422, "INVALID_QUERY", "use either tail or after, not both")
    return await jobs_service.job_logs(
        deps, principal, job_id, tail=200 if tail is None else tail, after=after
    )

def _log_frame(line: bytes, cursor: int) -> str:
    text = runner_staging.collapse(line.decode(errors="replace"))
    return f"event: log\nid: {cursor}\ndata: {text}\n\n"

async def _log_stream(
    deps: Deps, job_id: str, settings: LogStreamSettings, start: int = 0
) -> AsyncIterator[str]:
    """Poll the log by byte offset; complete lines become ``event: log`` frames whose ``id``
    is the byte offset just after the line (the resume cursor); ends after the job.

    ``start`` must be a cursor this stream emitted (a complete-line boundary). While
    nothing is emitted for ``keepalive_seconds`` an SSE comment keeps proxies open.
    """
    cursor = start  # offset just after the last emitted line
    pending = b""  # bytes read after ``cursor`` that do not end a line yet
    last_sent = settings.monotonic()
    while True:
        job = await jobs_repo.get_job(deps.db, job_id)
        if job is None:
            return
        finished = job["state"] in jobs_repo.TERMINAL_STATES
        record = await workers_service.get_worker_record(deps.db, job["worker_id"]) if job["worker_id"] else None
        chunk = b""
        if record is not None and job["state"] not in ("queued", "waiting_for_worker"):
            chunk = await runner_staging.log_chunk(deps, record, job_id, cursor + len(pending)) or b""
        pending += chunk
        *lines, pending = pending.split(b"\n")
        for line in lines:
            cursor += len(line) + 1
            yield _log_frame(line, cursor)
            last_sent = settings.monotonic()
        if finished and len(chunk) < runner_staging.LOG_CHUNK_BYTES:
            if pending:
                yield _log_frame(pending, cursor + len(pending))
            yield f"event: end\ndata: {job['state']}\n\n"
            return
        if len(chunk) < runner_staging.LOG_CHUNK_BYTES:
            if settings.monotonic() - last_sent >= settings.keepalive_seconds:
                yield ": keepalive\n\n"
                last_sent = settings.monotonic()
            await asyncio.sleep(settings.poll_seconds)

def _resume_cursor(after: int | None, last_event_id: str | None) -> int:
    """``Last-Event-ID`` (set by a reconnecting EventSource) wins over ``?after``."""
    if last_event_id is not None and last_event_id.strip():
        try:
            value = int(last_event_id.strip())
        except ValueError:
            raise ApiError(422, "INVALID_CURSOR", "Last-Event-ID must be a byte offset") from None
        if value < 0:
            raise ApiError(422, "INVALID_CURSOR", "Last-Event-ID must be a byte offset")
        return value
    return after or 0

@router.get("/{job_id}/logs/stream")
async def stream_logs(
    job_id: str = Depends(resolved_job_id),
    after: int | None = Query(default=None, ge=0),
    last_event_id: str | None = Header(default=None),
    principal: Principal = Depends(require_user),
    deps: Deps = Depends(get_deps),
    settings: LogStreamSettings = Depends(get_log_stream_settings),
) -> StreamingResponse:
    await jobs_service.readable_job(deps.db, principal, job_id)
    start = _resume_cursor(after, last_event_id)
    return StreamingResponse(
        _log_stream(deps, job_id, settings, start),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )
