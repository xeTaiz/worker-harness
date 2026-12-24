"""Marimo notebooks: a CPU job running ``marimo edit`` on a reserved port (CONTRACTS §4.7).

* Port: the lowest port of ``NOTEBOOK_PORTS`` that no starting or running notebook
  on that worker uses (any owner: the worker's loopback is shared). The notebook row
  is inserted in the transaction that picks the port, before the job is submitted, so
  concurrent creations never share a port. If the job cannot be submitted, the row is
  deleted. A terminal or deleted notebook releases its port.
* Token: random; the job script pipes it to marimo's stdin
  (``--token-password-file -``) with the ``printf`` builtin, so it never shows
  in a process list. It lives in the owner's job command (others never see
  commands) and reaches the owner as ``marimo_token`` in NotebookView; marimo
  accepts it as ``?access_token=`` (or its login form) and swaps it for its own
  cookie.
* marimo binds ``127.0.0.1``: clients reach it through a tailcat forward, which ends
  on the worker's loopback.
* State follows the job: queued/starting/waiting → ``starting``; running/stopping
  → ``running``; finished/stopped → ``stopped``; failed → ``failed``. DELETE stops
  the job and removes the notebook.
"""

from __future__ import annotations

import secrets
import shlex
import uuid
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from ..auth.principal import Principal
from ..database import Conn, Row
from ..deps import Deps
from ..errors import ApiError, not_found
from ..repos import jobs as jobs_repo
from ..repos import notebooks as notebooks_repo
from . import jobs as jobs_service
from . import workers as workers_service

NOTEBOOK_PORTS = range(28000, 29000)
JOB_TO_NOTEBOOK_STATE = {
    "waiting_for_worker": "starting",
    "queued": "starting",
    "starting": "starting",
    "running": "running",
    "stopping": "running",
    "finished": "stopped",
    "stopped": "stopped",
    "failed": "failed",
}
TERMINAL = frozenset({"stopped", "failed"})

_creating: set[str] = set()
"""Notebooks whose job is being submitted in this process: they have no job yet."""


class NotebookCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    worker_id: str = Field(min_length=1, max_length=64)
    cwd: str = Field(min_length=1, max_length=4096)
    notebook_path: str | None = Field(default=None, min_length=1, max_length=4096)


def marimo_command(*, port: int, token: str, notebook_path: str | None) -> str:
    command = [
        "marimo", "-q", "edit", "--headless", "--skip-update-check",
        "--host", "127.0.0.1", "--port", str(port),
        "--token", "--token-password-file", "-",
    ]
    if notebook_path is not None:
        command.append(notebook_path)
    return f"printf '%s\\n' {shlex.quote(token)} | {shlex.join(command)}"


def free_port(used: set[int]) -> int:
    port = next((port for port in NOTEBOOK_PORTS if port not in used), None)
    if port is None:
        raise ApiError(409, "NO_FREE_PORT", "no free notebook port on this worker")
    return port


def notebook_view(row: Row) -> dict[str, Any]:
    return {
        "id": row["id"],
        "worker_id": row["worker_id"],
        "job_id": row["job_id"],
        "remote_port": row["remote_port"],
        "marimo_token": row["url_token"],
        "state": row["state"],
    }


async def _state(conn: Conn, row: Row) -> str:
    """The state that follows from the notebook's job; terminal states are final."""
    if row["state"] in TERMINAL or row["id"] in _creating:
        return row["state"]
    job = await jobs_repo.get_job(conn, row["job_id"]) if row["job_id"] else None
    return JOB_TO_NOTEBOOK_STATE[job["state"]] if job else "failed"


async def _sync(deps: Deps, row: Row) -> Row | None:
    """Bring the notebook's state in line with its job; None if it was deleted meanwhile."""
    if await _state(deps.db, row) == row["state"]:
        return row
    async with deps.db.transaction() as tx:
        # ``row`` may be older than the job id that a creation has set since.
        fresh = await notebooks_repo.get_owned_notebook(tx, row["id"], row["owner_user_id"])
        if fresh is None:
            return None
        state = await _state(tx, fresh)
        if state == fresh["state"]:
            return fresh
        await notebooks_repo.set_state(tx, row["id"], state, now=deps.clock())
        return await notebooks_repo.get_owned_notebook(tx, row["id"], row["owner_user_id"])


async def _synced_view(deps: Deps, row: Row | None) -> dict[str, Any]:
    fresh = await _sync(deps, row) if row is not None else None
    if fresh is None:
        raise not_found("notebook")
    return notebook_view(fresh)


async def create_notebook(deps: Deps, principal: Principal, req: NotebookCreate) -> dict[str, Any]:
    worker = await workers_service.visible_worker(deps.db, principal, req.worker_id)
    if worker is None:
        raise not_found("worker")
    if worker.kind == "pool":
        raise ApiError(409, "POOL_UNSUPPORTED", "notebooks are not supported on pool workers")
    notebook_id = str(uuid.uuid4())
    token = secrets.token_urlsafe(32)
    _creating.add(notebook_id)
    try:
        async with deps.db.transaction() as tx:  # pick and reserve the port atomically
            port = free_port(await notebooks_repo.reserved_ports(tx, req.worker_id))
            await notebooks_repo.insert_notebook(
                tx, notebook_id=notebook_id, owner_user_id=principal.user_id, worker_id=req.worker_id,
                remote_port=port, cwd=req.cwd, notebook_path=req.notebook_path, url_token=token,
                now=deps.clock(),
            )
        try:
            job, _ = await jobs_service.submit_job(deps, principal, jobs_service.JobCreate(
                worker_id=req.worker_id,
                name=f"marimo {req.notebook_path or req.cwd}"[:200],
                command=marimo_command(port=port, token=token, notebook_path=req.notebook_path),
                cwd=req.cwd,
            ))
        except BaseException:
            await notebooks_repo.delete_notebook(deps.db, notebook_id)
            raise
        async with deps.db.transaction() as tx:
            await notebooks_repo.set_job(tx, notebook_id, job["id"])
            row = await notebooks_repo.get_owned_notebook(tx, notebook_id, principal.user_id)
    finally:
        _creating.discard(notebook_id)
    if row is None:  # deleted by another request while the job was submitted
        await jobs_service.stop_job(deps, principal, job["id"], "notebook_deleted")
    return await _synced_view(deps, row)


async def list_notebooks(deps: Deps, principal: Principal) -> list[dict[str, Any]]:
    rows = await notebooks_repo.list_owned_notebooks(deps.db, principal.user_id)
    synced = [await _sync(deps, row) for row in rows]
    return [notebook_view(row) for row in synced if row is not None]


async def get_notebook(deps: Deps, principal: Principal, notebook_id: str) -> dict[str, Any]:
    row = await notebooks_repo.get_owned_notebook(deps.db, notebook_id, principal.user_id)
    return await _synced_view(deps, row)


async def delete_notebook(deps: Deps, principal: Principal, notebook_id: str) -> None:
    row = await notebooks_repo.get_owned_notebook(deps.db, notebook_id, principal.user_id)
    if row is None:
        raise not_found("notebook")
    if row["job_id"]:
        await jobs_service.stop_job(deps, principal, row["job_id"], "notebook_deleted")
    async with deps.db.transaction() as tx:
        fresh = await notebooks_repo.get_owned_notebook(tx, notebook_id, principal.user_id)
        await notebooks_repo.delete_notebook(tx, notebook_id)
    if fresh is not None and fresh["job_id"] != row["job_id"] and fresh["job_id"]:
        # The creation set the job after ``row`` was read.
        await jobs_service.stop_job(deps, principal, fresh["job_id"], "notebook_deleted")
