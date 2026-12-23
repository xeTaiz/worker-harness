"""Remote updates of worker images (CONTRACTS §4.3, §5).

A restart ends everything in the worker's container, so an update waits until nothing runs there:

* ``waiting``: requested. No job of the worker starts from now on; running ones continue.
* ``installing``: the heartbeat response carried the update, which happens only when the server has
  no active job on the worker and the report shows no activity (``force``: at once). Job claims and
  this decision are transactions, so a job is either claimed first and blocks the update, or stays
  queued. The state is stored before the response leaves, so a restart of the server loses nothing.
* The worker checks its activity again and may ignore the update. Until it reports the update's id,
  every idle heartbeat repeats the update, and one with activity moves it back to ``waiting``.
  Both end ``REPEAT_SECONDS`` after the first sending.
* ``succeeded``/``failed``: the worker's result. ``failed`` also without one: when a report does not
  confirm the update ``CONFIRM_SECONDS`` after the last sending, or ``INSTALL_TIMEOUT_SECONDS`` after
  the confirmation (a worker that is silent since: after the first sending).

The hold must outlast the restart, or the restart would end the jobs that were just released. The
launcher gives up 24 minutes after it accepted the update, which is shorter than
``INSTALL_TIMEOUT_SECONDS`` after the confirmation. It looks for updates every 5 seconds, and reports
come every 30 seconds. So a report ``CONFIRM_SECONDS`` after the last sending names every update that
the launcher accepted.

Only results for the worker's latest update count. A cancelled update is kept until the next request:
the worker may have started before the cancel, and then the update is in progress again.
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from ..auth.principal import Principal
from ..config import Config
from ..database import Conn, Row, Transaction
from ..deps import Deps
from ..errors import ApiError, not_found
from ..repos import jobs as jobs_repo
from ..repos import worker_updates as updates_repo
from ..repos import workers as workers_repo

INSTALL_TIMEOUT_SECONDS = 30 * 60
REPEAT_SECONDS = 5 * 60
CONFIRM_SECONDS = 60
SWEEP_INTERVAL_SECONDS = 30.0

log = logging.getLogger(__name__)

class UpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    force: bool = False

class UpdateOrder(BaseModel):
    """The ``update`` of a heartbeat response."""

    id: str
    force: bool

class UpdateResult(BaseModel):
    """The ``update_result`` of a report."""

    model_config = ConfigDict(extra="ignore")
    id: str = Field(min_length=1, max_length=100)
    status: Literal["installing", "succeeded", "failed"]
    message: str = Field(default="", max_length=500)

def first_update_command(config: Config) -> str:
    return f"curl -fsSL {config.public_url}/worker-update.sh | bash"

# ── What an update waits for ──────────────────────────────────────────

async def activity(conn: Conn, worker: Row) -> dict[str, int | None]:
    """What a restart would end now. The worker also sees jobs the server no longer tracks, and the
    server also knows jobs started after the last report. ``sessions`` is None when not reported."""
    reported = worker["environment"].get("activity")
    jobs = await jobs_repo.count_active_jobs(conn, worker["id"])
    if reported is None:
        return {"jobs": jobs, "sessions": None}
    return {"jobs": max(jobs, reported["jobs"]), "sessions": reported["sessions"]}

def _count(number: int, noun: str) -> str:
    return f"{number} {noun}{'' if number == 1 else 's'}"

def _waiting_message(worker: Row, update: Row, running: dict[str, int | None]) -> str:
    if worker["status"] == "offline":
        return "waits until the worker is online"
    if not update["force"]:
        names = {"jobs": "job", "sessions": "session"}
        blockers = [_count(number, names[key]) for key, number in running.items() if number]
        if blockers:
            return f"waits for {' and '.join(blockers)} to end"
        if running["sessions"] is None:
            return "waits for the worker to report its activity"
    return "starts with the next report of the worker"

async def update_view(conn: Conn, worker: Row, running: dict[str, int | None]) -> dict[str, Any] | None:
    update = await updates_repo.get_update(conn, worker["id"])
    if update is None or update["state"] == "cancelled":
        return None
    waiting = update["state"] == "waiting"
    return {
        "id": update["id"],
        "state": update["state"],
        "force": update["force"],
        "message": _waiting_message(worker, update, running) if waiting else update["message"],
        "waiting_for": running if waiting else None,
        "requested_by": update["requested_by_username"],
        "requested_at": update["requested_at"],
        "finished_at": update["finished_at"],
    }

# ── Admin requests ────────────────────────────────────────────────────

def supported(worker: Row) -> bool:
    return worker["kind"] != "ephemeral" and worker["environment"].get("update_supported") is True

async def _request(tx: Transaction, worker: Row, admin: Principal, *, force: bool, now: float) -> None:
    await updates_repo.replace_update(
        tx, worker_id=worker["id"], update_id=str(uuid.uuid4()), force=force, requested_by=admin.user_id, now=now
    )
    log.info("update of worker %s requested by %s (force: %s)", worker["id"], admin.user_id, force)

async def request_update(deps: Deps, admin: Principal, worker_id: str, *, force: bool) -> None:
    """Request an update. Repeating it changes a waiting one only with ``force``."""
    async with deps.db.transaction() as tx:
        worker = await workers_repo.get_worker(tx, worker_id)
        if worker is None:
            raise not_found("worker")
        if worker["kind"] == "ephemeral":
            raise ApiError(409, "UPDATE_NOT_SUPPORTED", "an ephemeral worker keeps the image of its allocation")
        if not supported(worker):
            raise ApiError(
                409, "UPDATE_NOT_SUPPORTED",
                f"{worker['name']} cannot be updated remotely yet. "
                f"Run this once on its host: {first_update_command(deps.config)}",
            )
        hold = await updates_repo.hold_state(tx, worker_id)
        if hold == "installing":
            raise ApiError(409, "UPDATE_IN_PROGRESS", "the worker is already installing an update")
        if hold is None:
            await _request(tx, worker, admin, force=force, now=deps.clock())
        elif force:
            await updates_repo.set_fields(tx, worker_id, {"force": 1, "requested_by": admin.user_id})

async def request_all(deps: Deps, admin: Principal) -> dict[str, Any]:
    """Request an update of every persistent worker that supports it and has none pending."""
    requested, unsupported = [], []
    async with deps.db.transaction() as tx:
        for worker in await workers_repo.list_workers(tx):
            if worker["kind"] == "ephemeral" or worker["tailnet_node_id"] is None:
                continue  # without a node: never registered, or replaced by a newer worker id
            entry = {"worker_id": worker["id"], "name": worker["name"]}
            if not supported(worker):
                unsupported.append(entry)
                continue
            if await updates_repo.hold_state(tx, worker["id"]) is None:
                await _request(tx, worker, admin, force=False, now=deps.clock())
            requested.append(entry)
    return {"requested": requested, "unsupported": unsupported, "command": first_update_command(deps.config)}

async def cancel_update(deps: Deps, worker_id: str) -> None:
    """Cancel a waiting update and start the jobs it held back."""
    from . import dispatch

    async with deps.db.transaction() as tx:
        hold = await updates_repo.hold_state(tx, worker_id)
        if hold is None:
            raise not_found("pending update")
        if hold == "installing":
            raise ApiError(409, "UPDATE_IN_PROGRESS", "the worker already received the update")
        await updates_repo.set_fields(tx, worker_id, {"state": "cancelled", "finished_at": deps.clock()})
    await dispatch.dispatch_worker(deps, worker_id)

# ── Reports ───────────────────────────────────────────────────────────

async def _apply_result(tx: Transaction, update: Row, result: UpdateResult, *, now: float) -> None:
    fields: dict[str, Any] = {
        "state": result.status,
        "message": result.message or None,
        "started_at": update["started_at"] or now,
    }
    if result.status == "installing":
        if update["state"] in ("succeeded", "failed") and update["started_at"] is not None:
            return  # overdue: its jobs were released and stay released
        fields["finished_at"] = None
    elif update["state"] != result.status:
        fields["finished_at"] = now
        log.info("update %s of worker %s %s: %s", update["id"], update["worker_id"], result.status, result.message)
    if any(update[column] != value for column, value in fields.items()):
        await updates_repo.set_fields(tx, update["worker_id"], fields)

async def on_report(tx: Transaction, worker: Row, result: UpdateResult | None, *, now: float) -> UpdateOrder | None:
    """Record the result in a worker's report; returns the update its response must carry."""
    update = await updates_repo.get_update(tx, worker["id"])
    if update is None:
        return None
    if result is not None and result.id == update["id"]:
        await _apply_result(tx, update, result, now=now)
        return None
    if update["state"] not in updates_repo.HOLD_STATES or update["started_at"] is not None:
        return None
    if update["state"] == "installing" and now - update["sent_at"] > REPEAT_SECONDS:
        if now - update["sent_at"] > REPEAT_SECONDS + CONFIRM_SECONDS:
            await updates_repo.set_fields(tx, worker["id"], {
                "state": "failed", "message": "the worker did not accept the update", "finished_at": now,
            })
        return None
    if not supported(worker):
        await updates_repo.set_fields(tx, worker["id"], {
            "state": "failed", "message": "the worker no longer supports remote updates", "finished_at": now,
        })
        return None
    if update["force"] or await activity(tx, worker) == {"jobs": 0, "sessions": 0}:
        if update["state"] == "waiting":
            await updates_repo.set_fields(tx, worker["id"], {"state": "installing", "sent_at": now})
        return UpdateOrder(id=update["id"], force=update["force"])
    if update["state"] == "installing":
        await updates_repo.set_fields(tx, worker["id"], {"state": "waiting", "sent_at": None})
    return None

async def fail_overdue(deps: Deps) -> None:
    """A worker that never confirms or never finishes an update does not hold its jobs forever:
    they start again with the next reconcile pass."""
    now = deps.clock()
    failed = await updates_repo.fail_overdue(
        deps.db, before=now - INSTALL_TIMEOUT_SECONDS, now=now,
        message=f"the worker reported no result within {INSTALL_TIMEOUT_SECONDS // 60} minutes",
    )
    if failed:
        log.warning("%d worker update(s) reported no result in time", failed)

async def loop(deps: Deps) -> None:
    while True:
        await fail_overdue(deps)
        await asyncio.sleep(SWEEP_INTERVAL_SECONDS)
