"""SSH access to workers through tailcat: grants, the relay map and the listener sweep.

A listener is one ``tailcat serve`` process on a worker that admits one client key
of one user. The helper in the worker image starts and stops it; SSH data never
passes through the orchestrator.

* The row is written before the listener starts and deleted after it stopped, so
  every listener that may run has a row. An offline worker keeps its rows: its
  listeners may still run when it returns.
* Start and stop of one listener are serialized by an in-process lock, and both
  decide under it: a request that waited is authorized with the state of now, and
  the sweep never stops a listener that was granted again.
* The sweep skips a listener whose lock is held. Requests cannot use this to
  outlive a revocation: new ones are refused before they take the lock, and the
  ones already waiting are refused without a remote call.
* Neither the tailcat address nor the full client key is logged.
"""

from __future__ import annotations

import asyncio
import json
import logging
import shlex
import uuid
import weakref
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from ..auth.principal import Principal, actor_valid, unauthenticated
from ..config import Config
from ..database import Row
from ..deps import Deps
from ..errors import ApiError, not_found
from ..ports import TransportResult, WorkerRecord
from ..repos import ssh_listeners as listeners_repo
from ..repos import users as users_repo
from ..repos import workers as workers_repo
from . import workers as workers_service

HELPER = "/usr/local/lib/wh/wh_listener.py"
# The helper waits up to 20 s for the address, after replacing an outdated listener (up to 10 s).
START_TRANSPORT_TIMEOUT = 60
STOP_TRANSPORT_TIMEOUT = 30
UNUSED_SECONDS = 24 * 60 * 60
# A revocation must take effect within 2 minutes: running start + interval + stop.
SWEEP_INTERVAL_SECONDS = 30.0

DERPMAP_PATH = "/api/v1/derpmap.json"
DERP_REGION_ID = 900

log = logging.getLogger(__name__)

class SshAccessRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    client_key: str = Field(pattern=r"^nodekey:[0-9a-f]{64}$")

class SshAccessView(BaseModel):
    address: str
    derpmap_url: str

def derp_map(config: Config) -> dict[str, Any] | None:
    """The relay as a Tailscale DERP map with one region; None without ``WH_DERP_HOST``."""
    if config.derp_host is None:
        return None
    node = {
        "Name": f"{DERP_REGION_ID}a",
        "RegionID": DERP_REGION_ID,
        "HostName": config.derp_host,
        "DERPPort": config.derp_port,
        "STUNPort": config.derp_stun_port,
    }
    region = {
        "RegionID": DERP_REGION_ID,
        "RegionCode": "wh",
        "RegionName": "Worker Harness",
        "Nodes": [node],
    }
    return {"Regions": {str(DERP_REGION_ID): region}}

# ── Helper calls ──────────────────────────────────────────────────────

# Entries vanish with their last user: clients choose the keys, so the map must not grow with them.
_locks: weakref.WeakValueDictionary[tuple[str, str, str], asyncio.Lock] = weakref.WeakValueDictionary()

def _listener_lock(worker_id: str, user_id: str, client_key: str) -> asyncio.Lock:
    return _locks.setdefault((worker_id, user_id, client_key), asyncio.Lock())

def _listener_dir(worker: WorkerRecord, listener_id: str) -> str:
    return f"{worker.harness_dir.rstrip('/')}/ssh/{listener_id}"

def _helper_command(*args: str) -> str:
    return shlex.join(["python3", HELPER, *args])

def _helper_missing(result: TransportResult) -> bool:
    """The worker runs an image without SSH support. It restarted into that image, so no
    listener of an earlier image runs any more."""
    return result.exit_code == 2 and "can't open file" in result.stderr and "[Errno 2]" in result.stderr

def _address_or_error(result: TransportResult) -> tuple[str | None, str]:
    try:
        reply = json.loads(result.stdout)
    except ValueError:
        reply = None
    if isinstance(reply, dict):
        if result.exit_code == 0 and isinstance(reply.get("address"), str):
            return reply["address"], ""
        if isinstance(reply.get("error"), str):
            return None, reply["error"]
    return None, f"the listener helper failed ({result.exit_code}): {result.stderr.strip()}"

# ── Grant ─────────────────────────────────────────────────────────────

async def _current_principal(deps: Deps, actor_id: str, user_id: str) -> Principal | None:
    """The user as of now; None when the credential ``actor_id`` no longer authenticates."""
    if not await actor_valid(deps, actor_id, user_id):
        return None
    user = await users_repo.get_user(deps.db, user_id)
    assert user is not None
    return Principal(
        user_id=user["id"],
        username=user["username"],
        display_name=user["display_name"],
        is_admin=user["is_admin"],
        credential_kind=actor_id.partition(":")[0],
        actor_id=actor_id,
    )

async def _authorized_worker(deps: Deps, requester: Principal, worker_id: str) -> WorkerRecord:
    principal = await _current_principal(deps, requester.actor_id, requester.user_id)
    if principal is None:
        raise unauthenticated("invalid credentials")
    worker = await workers_service.visible_worker(deps.db, principal, worker_id)
    if worker is None:
        raise not_found("worker")
    if worker.kind == "pool":
        raise ApiError(409, "POOL_UNSUPPORTED", "SSH is not supported on pool workers")
    row = await workers_repo.get_worker(deps.db, worker_id)
    if row is None or row["status"] == "offline":
        raise ApiError(409, "WORKER_OFFLINE", "the worker is offline")
    if deps.config.derp_host is None:
        raise ApiError(503, "RELAY_NOT_CONFIGURED", "SSH needs a relay: WH_DERP_HOST is not set on the server")
    return worker

async def open_access(
    deps: Deps, principal: Principal, worker_id: str, client_key: str
) -> SshAccessView:
    """Start (or reuse) the caller's listener for ``client_key`` on a worker they may see."""
    derpmap_url = f"{deps.config.public_url}{DERPMAP_PATH}"
    await _authorized_worker(deps, principal, worker_id)  # refused requests never hold the lock
    async with _listener_lock(worker_id, principal.user_id, client_key):
        # One transaction: a revocation comes before it and refuses the request, or after it
        # and the sweep finds the row.
        async with deps.db.transaction() as tx:
            worker = await _authorized_worker(deps, principal, worker_id)
            listener_id = await listeners_repo.upsert_listener(
                tx, new_id=str(uuid.uuid4()), user_id=principal.user_id, worker_id=worker_id,
                client_key=client_key, actor_id=principal.actor_id, now=deps.clock(),
            )
        result = await deps.transport.run(
            worker,
            _helper_command(
                "start", _listener_dir(worker, listener_id),
                "--allow", client_key,
                "--derpmap-url", derpmap_url,
                "--records", f"{worker.harness_dir.rstrip('/')}/sessions",
                "--user", principal.username,
                "--hide-gpus", "1" if worker.kind == "shared" else "0",
            ),
            timeout=START_TRANSPORT_TIMEOUT,
        )
        if _helper_missing(result):
            await listeners_repo.delete_listener(deps.db, listener_id)
            raise ApiError(
                409, "WORKER_IMAGE_OUTDATED",
                "the worker image has no SSH support; restart the worker with the current image",
            )
        address, error = _address_or_error(result)
        if address is None:
            # The error may quote tailcat's log, so only the caller gets it.
            log.warning(
                "ssh listener %s did not start (exit %d): user %s, worker %s",
                listener_id, result.exit_code, principal.user_id, worker_id,
            )
            raise ApiError(502, "LISTENER_FAILED", error)
    log.info("ssh listener %s granted: user %s, worker %s", listener_id, principal.user_id, worker_id)
    return SshAccessView(address=address, derpmap_url=derpmap_url)

# ── Sweep ─────────────────────────────────────────────────────────────

async def _end_reason(deps: Deps, listener: Row, worker: Row) -> str | None:
    """Why the listener must stop now; None while its user may use it."""
    if deps.clock() - listener["last_used_at"] > UNUSED_SECONDS:
        return "unused for 24 hours"
    principal = await _current_principal(deps, listener["actor_id"], listener["user_id"])
    if principal is None:
        return "credential no longer valid"
    if not await workers_service.is_visible(deps.db, principal, worker):
        return "worker no longer visible"
    return None

async def _sweep_listener(deps: Deps, listed: Row) -> None:
    lock = _listener_lock(listed["worker_id"], listed["user_id"], listed["client_key"])
    if lock.locked():  # a grant or an earlier stop is running; the next pass looks again
        return
    async with lock:
        listener = await listeners_repo.get_listener(deps.db, listed["id"])
        worker = await workers_repo.get_worker(deps.db, listed["worker_id"])
        if listener is None or worker is None or worker["status"] == "offline":
            return
        reason = await _end_reason(deps, listener, worker)
        record = workers_service.record_of(worker)
        if reason is None or record is None:
            return
        result = await deps.transport.run(
            record, _helper_command("stop", _listener_dir(record, listener["id"])),
            timeout=STOP_TRANSPORT_TIMEOUT,
        )
        if result.exit_code != 0 and not _helper_missing(result):
            log.warning(
                "ssh listener %s could not be stopped (exit %d), retrying: user %s, worker %s",
                listener["id"], result.exit_code, listener["user_id"], listener["worker_id"],
            )
            return
        await listeners_repo.delete_listener(deps.db, listener["id"])
    log.info(
        "ssh listener %s stopped (%s): user %s, worker %s",
        listener["id"], reason, listener["user_id"], listener["worker_id"],
    )

async def sweep_once(deps: Deps) -> None:
    """Stop every listener its user may no longer use, all concurrently. A listener that could
    not be stopped keeps its row for the next pass."""
    async def sweep(listener: Row) -> None:
        try:
            await _sweep_listener(deps, listener)
        except Exception:
            log.exception("sweeping ssh listener %s failed", listener["id"])

    listeners = await listeners_repo.list_on_reachable_workers(deps.db)
    await asyncio.gather(*(sweep(listener) for listener in listeners))

async def loop(deps: Deps) -> None:
    """Start a pass every interval without waiting for the previous one, which a hanging worker
    may hold for ``STOP_TRANSPORT_TIMEOUT``."""
    async with asyncio.TaskGroup() as passes:
        while True:
            passes.create_task(sweep_once(deps))
            await asyncio.sleep(SWEEP_INTERVAL_SECONDS)
