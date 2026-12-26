"""Versioned schema migrations tracked by ``PRAGMA user_version``.

Each step is a module ``mNNNN_<name>.py`` exposing ``VERSION`` and ``SQL`` and
listed in ``STEPS`` in order. A step runs in one ``BEGIN IMMEDIATE``
transaction together with the ``user_version`` bump, so a crash leaves the
database at the previous version. Applied steps are never edited; schema
changes add a new step.
"""

from __future__ import annotations

import sqlite3
from types import ModuleType

import aiosqlite

from . import (
    m0001_schema_v1,
    m0002_unique_worker_node,
    m0003_tunnel_origins,
    m0004_worker_environment,
    m0005_setup_tokens,
    m0006_pool_workers,
    m0007_ssh_listeners,
    m0008_worker_updates,
    m0009_notebook_ports,
    m0010_job_requests,
)

STEPS: tuple[ModuleType, ...] = (
    m0001_schema_v1, m0002_unique_worker_node, m0003_tunnel_origins, m0004_worker_environment,
    m0005_setup_tokens, m0006_pool_workers, m0007_ssh_listeners, m0008_worker_updates,
    m0009_notebook_ports, m0010_job_requests,
)
LATEST_VERSION = STEPS[-1].VERSION


class MigrationError(RuntimeError):
    """The database cannot be brought to the schema this code expects."""


def split_statements(sql: str) -> list[str]:
    """Split a script into complete SQL statements (no ``executescript`` auto-commit)."""
    statements: list[str] = []
    pending = ""
    for line in sql.splitlines(keepends=True):
        pending += line
        if sqlite3.complete_statement(pending):
            if pending.strip():
                statements.append(pending.strip())
            pending = ""
    if pending.strip():
        raise MigrationError("migration script ends with an incomplete statement")
    return statements


async def _current_version(connection: aiosqlite.Connection) -> int:
    async with connection.execute("PRAGMA user_version") as cursor:
        row = await cursor.fetchone()
    return int(row[0])


async def apply_migrations(connection: aiosqlite.Connection) -> int:
    """Apply every pending step in order; return the resulting version."""
    versions = [step.VERSION for step in STEPS]
    if versions != list(range(1, len(STEPS) + 1)):
        raise MigrationError(f"migration versions must be 1..N in order, got {versions}")
    current = await _current_version(connection)
    if current > LATEST_VERSION:
        raise MigrationError(
            f"database schema version {current} is newer than this server ({LATEST_VERSION})"
        )
    for step in STEPS[current:]:
        fk_off = bool(getattr(step, "FOREIGN_KEYS_OFF", False))
        if fk_off:
            await connection.execute("PRAGMA foreign_keys = OFF")
        try:
            await connection.execute("BEGIN IMMEDIATE")
            try:
                for statement in split_statements(step.SQL):
                    await connection.execute(statement)
                if fk_off:
                    async with connection.execute("PRAGMA foreign_key_check") as cursor:
                        violations = await cursor.fetchall()
                    if violations:
                        raise MigrationError(
                            f"migration v{step.VERSION} failed foreign_key_check: {violations[:5]}"
                        )
                await connection.execute(f"PRAGMA user_version = {int(step.VERSION)}")
            except BaseException:
                await connection.execute("ROLLBACK")
                raise
            await connection.execute("COMMIT")
        finally:
            if fk_off:
                await connection.execute("PRAGMA foreign_keys = ON")

    return await _current_version(connection)
