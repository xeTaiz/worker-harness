"""Marimo notebooks: a CPU job running ``marimo edit`` plus a tunnel to it (CONTRACTS §4.7).

* Port: the lowest port of ``NOTEBOOK_PORTS`` without an active tunnel on that
  worker (any owner: the worker's loopback is shared). The port is reserved by
  inserting the notebook's tunnel in the same transaction that picks it, before
  marimo is launched, so concurrent creations never pick the same port; if the
  job cannot be submitted the reservation is released (tunnel closed).
* Token: random; the job script pipes it to marimo's stdin
  (``--token-password-file -``) with the ``printf`` builtin, so it never shows
  in a process list. It lives in the owner's job command (others never see
  commands) and reaches the owner as ``marimo_token`` in NotebookView; marimo
  accepts it as ``?access_token=`` (or its login form) and swaps it for its own
  cookie on the tunnel origin.
* marimo binds ``127.0.0.1``: the worker's userspace tailscaled delivers Tailnet
  traffic for the port there. No ``--base-url``: the tunnel origin serves marimo
  at ``/``.
* State follows the job: queued/starting/waiting → ``starting``; running/stopping
  → ``running``; finished/stopped → ``stopped``; failed/lost → ``failed``. A
  terminal notebook's tunnel is closed. DELETE stops the job, closes the tunnel
  and removes the notebook.
"""

from __future__ import annotations

import secrets
import shlex
import uuid
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from ..auth.principal import Principal
from ..database import Row
from ..deps import Deps
from ..errors import ApiError, not_found
from ..repos import jobs as jobs_repo
from ..repos import notebooks as notebooks_repo
from ..repos import tunnels as tunnels_repo
from . import jobs as jobs_service
from . import tunnels as tunnels_service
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
    "lost": "failed",
}
TERMINAL = frozenset({"stopped", "failed"})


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


def notebook_view(deps: Deps, row: Row) -> dict[str, Any]:
    tunnel_id = row["tunnel_id"]
    origin = deps.config.tunnel_origin(tunnels_service.label_of(tunnel_id)) if tunnel_id else None
    return {
        "id": row["id"],
        "worker_id": row["worker_id"],
        "job_id": row["job_id"],
        "tunnel_id": tunnel_id,
        "origin": origin,
        "marimo_token": row["url_token"],
        "state": row["state"],
    }


async def _sync(deps: Deps, row: Row) -> Row:
    """Bring the notebook's state in line with its job; close the tunnel once terminal."""
    if row["state"] in TERMINAL:
        return row
    job = await jobs_repo.get_job(deps.db, row["job_id"]) if row["job_id"] else None
    state = JOB_TO_NOTEBOOK_STATE[job["state"]] if job else "failed"
    if state == row["state"]:
        return row
    now = deps.clock()
    async with deps.db.transaction() as tx:
        await notebooks_repo.set_state(tx, row["id"], state, now=now)
        if state in TERMINAL and row["tunnel_id"]:
            await tunnels_repo.close_tunnel(tx, row["tunnel_id"], now=now)
        fresh = await notebooks_repo.get_owned_notebook(tx, row["id"], row["owner_user_id"])
    assert fresh is not None
    return fresh


async def create_notebook(deps: Deps, principal: Principal, req: NotebookCreate) -> dict[str, Any]:
    worker = await workers_service.visible_worker(deps.db, principal, req.worker_id)
    if worker is None:
        raise not_found("worker")
    if worker.kind == "pool":
        raise ApiError(409, "POOL_UNSUPPORTED", "notebooks are not supported on pool workers")
    notebook_id = str(uuid.uuid4())
    async with deps.db.transaction() as tx:  # pick and reserve the port atomically
        port = free_port(await tunnels_repo.active_ports_on_worker(tx, req.worker_id))
        tunnel = await tunnels_service.insert_tunnel(
            tx, owner_user_id=principal.user_id, worker_id=req.worker_id,
            name=f"notebook {notebook_id}", remote_port=port, now=deps.clock(),
        )
    token = secrets.token_urlsafe(32)
    try:
        job, _ = await jobs_service.submit_job(deps, principal, jobs_service.JobCreate(
            worker_id=req.worker_id,
            name=f"marimo {req.notebook_path or req.cwd}"[:200],
            command=marimo_command(port=port, token=token, notebook_path=req.notebook_path),
            cwd=req.cwd,
        ))
    except BaseException:
        await tunnels_repo.close_tunnel(deps.db, tunnel["id"], now=deps.clock())
        raise
    async with deps.db.transaction() as tx:
        await notebooks_repo.insert_notebook(
            tx, notebook_id=notebook_id, owner_user_id=principal.user_id, worker_id=req.worker_id,
            job_id=job["id"], tunnel_id=tunnel["id"], cwd=req.cwd, notebook_path=req.notebook_path,
            url_token=token, now=deps.clock(),
        )
        row = await notebooks_repo.get_owned_notebook(tx, notebook_id, principal.user_id)
    assert row is not None
    return notebook_view(deps, await _sync(deps, row))


async def list_notebooks(deps: Deps, principal: Principal) -> list[dict[str, Any]]:
    rows = await notebooks_repo.list_owned_notebooks(deps.db, principal.user_id)
    return [notebook_view(deps, await _sync(deps, row)) for row in rows]


async def get_notebook(deps: Deps, principal: Principal, notebook_id: str) -> dict[str, Any]:
    row = await notebooks_repo.get_owned_notebook(deps.db, notebook_id, principal.user_id)
    if row is None:
        raise not_found("notebook")
    return notebook_view(deps, await _sync(deps, row))


async def delete_notebook(deps: Deps, principal: Principal, notebook_id: str) -> None:
    row = await notebooks_repo.get_owned_notebook(deps.db, notebook_id, principal.user_id)
    if row is None:
        raise not_found("notebook")
    if row["job_id"]:
        await jobs_service.stop_job(deps, principal, row["job_id"], "notebook_deleted")
    async with deps.db.transaction() as tx:
        if row["tunnel_id"]:
            await tunnels_repo.close_tunnel(tx, row["tunnel_id"], now=deps.clock())
        await notebooks_repo.delete_notebook(tx, notebook_id)
