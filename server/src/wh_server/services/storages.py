"""Storages: admin creation and the write-propagation probe (CONTRACTS §7)."""

from __future__ import annotations

import asyncio
import secrets
import shlex
import uuid
from collections.abc import Awaitable, Callable
from typing import Any

from ..database import Database, IntegrityError, Row
from ..deps import Deps
from ..errors import ApiError, not_found
from ..ports import WorkerRecord
from ..repos import storages as storages_repo
from ..repos import workers as workers_repo
from ..services.workers import record_of
from ..views import StorageView, storage_path_ok

PROBE_POLL_SECONDS = 0.25
PROBE_DEADLINE_SECONDS = 30.0
PROBE_COMMAND_TIMEOUT = 30.0

Sleep = Callable[[float], Awaitable[None]]

async def create_storage(db: Database, *, name: str, description: str, now: float) -> StorageView:
    storage_id = str(uuid.uuid4())
    try:
        async with db.transaction() as tx:
            await storages_repo.insert_storage(
                tx, storage_id=storage_id, name=name, description=description, now=now
            )
            row = await storages_repo.get_storage(tx, storage_id)
    except IntegrityError as exc:
        raise ApiError(409, "STORAGE_EXISTS", f"storage {name!r} exists") from exc
    assert row is not None
    return StorageView.of(row)

def _probe_path(path: str, probe: str) -> str:
    return f"{path.rstrip('/')}/{probe}"

def _write_command(path: str, probe: str) -> str:
    target = shlex.quote(_probe_path(path, probe))
    return f"umask 022 && cat > {target}.tmp && mv -f {target}.tmp {target}"

def _read_command(path: str, probe: str) -> str:
    return f"cat {shlex.quote(_probe_path(path, probe))}"

def _result(row: Row, role: str, ok: bool, verified_at: float | None, error: str | None) -> dict[str, Any]:
    return {
        "worker_id": row["id"],
        "worker_name": row["name"],
        "path": row["storage_path"],
        "role": role,
        "ok": ok,
        "write_verified_at": verified_at,
        "error": error,
    }

async def _read_until_seen(
    deps: Deps, worker: WorkerRecord, command: str, payload: str, sleep: Sleep
) -> str | None:
    """Poll a reader every 250 ms for up to 30 s; None when it saw the exact payload, else the last error."""
    elapsed = 0.0
    error = "probe not visible"
    while True:
        try:
            result = await deps.transport.run(worker, command, timeout=PROBE_COMMAND_TIMEOUT)
        except Exception as exc:  # transport failures count as "not seen yet"
            error = f"transport error: {exc}"
        else:
            if result.exit_code == 0 and result.stdout == payload:
                return None
            error = (
                "probe content mismatch"
                if result.exit_code == 0
                else f"read failed (exit {result.exit_code}): {result.stderr.strip()[:200]}"
            )
        if elapsed >= PROBE_DEADLINE_SECONDS:
            return error
        await sleep(PROBE_POLL_SECONDS)
        elapsed += PROBE_POLL_SECONDS

async def verify_storage(deps: Deps, storage_id: str, *, sleep: Sleep = asyncio.sleep) -> dict[str, Any]:
    """Write a probe through one online holder, read it on every other one; record verified holders.

    Only holders reporting the canonical ``/data/<name>`` take part; the others are listed with
    ``ok: false``. Probes are left in place. With no canonical online holder, ``writer`` is null.
    """
    storage = await storages_repo.get_storage(deps.db, storage_id)
    if storage is None:
        raise not_found("storage")
    holders: list[tuple[Row, WorkerRecord]] = []
    skipped: list[dict[str, Any]] = []
    for row in await workers_repo.list_online_storage_holders(deps.db, storage_id):
        if (record := record_of(row)) is None:
            continue
        if storage_path_ok(storage["name"], row["storage_path"]):
            holders.append((row, record))
        else:
            skipped.append(_result(row, "skipped", False, None, f"non-canonical path {row['storage_path']}"))
    verified_at = deps.clock()
    if not holders:
        return {"storage_id": storage_id, "verified_at": verified_at, "writer": None, "results": skipped}

    probe = f".wh-probe-{uuid.uuid4()}"
    payload = secrets.token_hex(32)
    (writer_row, writer), readers = holders[0], holders[1:]
    writer_info = {"worker_id": writer_row["id"], "worker_name": writer_row["name"], "path": writer_row["storage_path"]}
    try:
        written = await deps.transport.run(
            writer,
            _write_command(writer_row["storage_path"], probe),
            stdin=payload.encode(),
            timeout=PROBE_COMMAND_TIMEOUT,
        )
        write_error = (
            None if written.exit_code == 0
            else f"write failed (exit {written.exit_code}): {written.stderr.strip()[:200]}"
        )
    except Exception as exc:
        write_error = f"transport error: {exc}"
    if write_error is not None:
        return {
            "storage_id": storage_id,
            "verified_at": verified_at,
            "writer": writer_info,
            "results": [_result(writer_row, "writer", False, None, write_error), *skipped],
        }

    errors = await asyncio.gather(*(
        _read_until_seen(deps, record, _read_command(row["storage_path"], probe), payload, sleep)
        for row, record in readers
    ))
    now = deps.clock()
    await workers_repo.set_write_verified(deps.db, writer_row["id"], storage_id, now=now)
    results = [_result(writer_row, "writer", True, now, None)]
    for (row, _record), error in zip(readers, errors, strict=True):
        if error is None:
            await workers_repo.set_write_verified(deps.db, row["id"], storage_id, now=now)
        results.append(_result(row, "reader", error is None, now if error is None else None, error))
    return {"storage_id": storage_id, "verified_at": now, "writer": writer_info, "results": [*results, *skipped]}
