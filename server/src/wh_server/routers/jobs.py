"""Jobs (CONTRACTS §4.4): submit, list, read, edit, stop, logs (tail and SSE stream)."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any, Literal

from fastapi import APIRouter, Depends, Query
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, ConfigDict, Field

from ..auth.principal import Principal, require_user
from ..deps import Deps, get_deps
from ..repos import jobs as jobs_repo
from ..services import jobs as jobs_service
from ..services import runner_staging
from ..services import workers as workers_service
from ..services.jobs import JobCreate, JobUpdate

router = APIRouter(prefix="/api/v1/jobs", tags=["jobs"])

JobState = Literal[
    "queued", "starting", "running", "stopping", "finished", "failed", "stopped", "lost", "waiting_for_worker"
]

class StopRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    reason: str | None = Field(default=None, min_length=1, max_length=200)

@dataclass(frozen=True)
class LogStreamSettings:
    poll_seconds: float = 1.0

def get_log_stream_settings() -> LogStreamSettings:
    return LogStreamSettings()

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
    job_id: str, principal: Principal = Depends(require_user), deps: Deps = Depends(get_deps)
) -> dict[str, Any]:
    return await jobs_service.get_job(deps, principal, job_id)

@router.patch("/{job_id}")
async def update_job(
    job_id: str, req: JobUpdate, principal: Principal = Depends(require_user), deps: Deps = Depends(get_deps)
) -> dict[str, Any]:
    return await jobs_service.update_job(deps, principal, job_id, req)

@router.post("/{job_id}/stop")
async def stop_job(
    job_id: str,
    req: StopRequest | None = None,
    principal: Principal = Depends(require_user),
    deps: Deps = Depends(get_deps),
) -> dict[str, Any]:
    return await jobs_service.stop_job(deps, principal, job_id, req.reason if req else None)

@router.get("/{job_id}/logs")
async def logs(
    job_id: str,
    tail: int = Query(default=200, ge=1, le=10000),
    principal: Principal = Depends(require_user),
    deps: Deps = Depends(get_deps),
) -> dict[str, Any]:
    return await jobs_service.job_logs(deps, principal, job_id, tail)

async def _log_stream(deps: Deps, job_id: str, settings: LogStreamSettings) -> AsyncIterator[str]:
    """Poll the log by byte offset; complete lines become ``event: log`` frames; ends after the job."""
    offset = 0
    pending = b""
    while True:
        job = await jobs_repo.get_job(deps.db, job_id)
        if job is None:
            return
        finished = job["state"] in jobs_repo.TERMINAL_STATES
        record = await workers_service.get_worker_record(deps.db, job["worker_id"]) if job["worker_id"] else None
        chunk = b""
        if record is not None and job["state"] not in ("queued", "waiting_for_worker"):
            chunk = await runner_staging.log_chunk(deps, record, job_id, offset) or b""
        offset += len(chunk)
        pending += chunk
        *lines, pending = pending.split(b"\n")
        for line in lines:
            yield f"event: log\ndata: {line.decode(errors='replace')}\n\n"
        if finished and len(chunk) < runner_staging.LOG_CHUNK_BYTES:
            if pending:
                yield f"event: log\ndata: {pending.decode(errors='replace')}\n\n"
            yield f"event: end\ndata: {job['state']}\n\n"
            return
        if len(chunk) < runner_staging.LOG_CHUNK_BYTES:
            await asyncio.sleep(settings.poll_seconds)

@router.get("/{job_id}/logs/stream")
async def stream_logs(
    job_id: str,
    principal: Principal = Depends(require_user),
    deps: Deps = Depends(get_deps),
    settings: LogStreamSettings = Depends(get_log_stream_settings),
) -> StreamingResponse:
    await jobs_service.readable_job(deps.db, principal, job_id)
    return StreamingResponse(
        _log_stream(deps, job_id, settings),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )
