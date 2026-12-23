from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from wh_server.database import Database
from wh_server.migrations import LATEST_VERSION, MigrationError, split_statements

EXPECTED_TABLES = {
    "users", "api_keys", "web_sessions", "invites", "worker_groups", "group_members",
    "storages", "group_storages", "workers", "worker_storages", "install_tokens", "leases",
    "jobs", "queue_changes", "queue_change_impacts", "queue_previews", "events", "tunnels",
    "notebooks", "settings", "setup_tokens", "ssh_listeners", "worker_updates",
}


async def test_fresh_database_reaches_latest_version_with_full_schema(tmp_path: Path) -> None:
    db = await Database.open(tmp_path / "new" / "wh.sqlite")
    try:
        assert await db.user_version() == LATEST_VERSION
        rows = await db.fetchall("SELECT name FROM sqlite_master WHERE type='table'")
        assert EXPECTED_TABLES <= {row["name"] for row in rows}
        assert (await db.fetchone("SELECT COUNT(*) AS n FROM settings"))["n"] == 1
    finally:
        await db.close()


async def test_reopening_is_idempotent_and_keeps_data(tmp_path: Path) -> None:
    path = tmp_path / "wh.sqlite"
    db = await Database.open(path)
    await db.execute(
        "INSERT INTO users (id, username, display_name, created_at, updated_at) "
        "VALUES ('u1', 'alice', 'Alice', 1, 1)"
    )
    await db.close()
    db = await Database.open(path)
    try:
        assert await db.user_version() == LATEST_VERSION
        assert (await db.fetchone("SELECT username FROM users WHERE id='u1'"))["username"] == "alice"
        assert (await db.fetchone("SELECT COUNT(*) AS n FROM settings"))["n"] == 1
    finally:
        await db.close()


async def test_database_from_newer_server_is_refused(tmp_path: Path) -> None:
    path = tmp_path / "wh.sqlite"
    connection = sqlite3.connect(path)
    connection.execute(f"PRAGMA user_version = {LATEST_VERSION + 1}")
    connection.close()
    with pytest.raises(MigrationError):
        await Database.open(path)


async def test_failed_step_leaves_previous_version(tmp_path: Path, monkeypatch) -> None:
    from wh_server.migrations import m0001_schema_v1

    monkeypatch.setattr(m0001_schema_v1, "SQL", m0001_schema_v1.SQL + "\nCREATE TABLE users (x);")
    path = tmp_path / "wh.sqlite"
    with pytest.raises(sqlite3.OperationalError):
        await Database.open(path)
    connection = sqlite3.connect(path)
    try:
        assert connection.execute("PRAGMA user_version").fetchone()[0] == 0
        tables = connection.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
        assert tables == []
    finally:
        connection.close()


def test_split_statements_rejects_incomplete_script() -> None:
    assert split_statements("SELECT 1;\nSELECT ';';\n") == ["SELECT 1;", "SELECT ';';"]
    with pytest.raises(MigrationError):
        split_statements("SELECT 1;\nCREATE TABLE t (")


async def test_schema_enforces_identity_invariants(db: Database) -> None:
    await db.execute(
        "INSERT INTO users (id, username, display_name, created_at, updated_at) "
        "VALUES ('u1', 'alice', 'Alice', 1, 1)"
    )
    with pytest.raises(sqlite3.IntegrityError):
        await db.execute(
            "INSERT INTO users (id, username, display_name, created_at, updated_at) "
            "VALUES ('u2', 'alice', 'Other', 1, 1)"
        )
    await db.execute(
        "INSERT INTO worker_groups (id, name, kind, tailnet_tag, created_at) "
        "VALUES ('g1', 'shared', 'shared', 'tag:wh-worker-shared', 1)"
    )
    with pytest.raises(sqlite3.IntegrityError):  # only one shared group
        await db.execute(
            "INSERT INTO worker_groups (id, name, kind, tailnet_tag, created_at) "
            "VALUES ('g2', 'shared2', 'shared', 'tag:wh-worker-shared2', 1)"
        )
    with pytest.raises(sqlite3.IntegrityError):  # personal groups need an owner
        await db.execute(
            "INSERT INTO worker_groups (id, name, kind, tailnet_tag, created_at) "
            "VALUES ('g3', 'bob', 'personal', 'tag:wh-personal-bob', 1)"
        )
    with pytest.raises(sqlite3.IntegrityError):  # foreign keys are enforced
        await db.execute("INSERT INTO group_members (group_id, user_id) VALUES ('g1', 'nobody')")


async def test_job_submission_key_unique_per_owner(db: Database) -> None:
    for uid in ("u1", "u2"):
        await db.execute(
            "INSERT INTO users (id, username, display_name, created_at, updated_at) "
            f"VALUES ('{uid}', '{uid}', '{uid}', 1, 1)"
        )

    async def submit(job_id: str, owner: str) -> None:
        await db.execute(
            """INSERT INTO jobs (id, owner_user_id, actor_id, worker_name, name, command, state,
                   submission_key, submission_digest, created_at)
               VALUES (?, ?, 'api_key:k', 'w', 'n', 'true', 'queued', 'key-1', 'd', 1)""",
            (job_id, owner),
        )

    await submit("j1", "u1")
    await submit("j2", "u2")
    with pytest.raises(sqlite3.IntegrityError):
        await submit("j3", "u1")


async def test_transaction_rolls_back_on_error(db: Database) -> None:
    with pytest.raises(RuntimeError):
        async with db.transaction() as tx:
            await tx.execute(
                "INSERT INTO users (id, username, display_name, created_at, updated_at) "
                "VALUES ('u1', 'alice', 'Alice', 1, 1)"
            )
            raise RuntimeError("abort")
    assert await db.fetchone("SELECT id FROM users") is None


async def test_v2_unbinds_duplicate_node_rows(tmp_path: Path) -> None:
    """A v1 database with two rows on one Tailnet node keeps only the most recently heard one."""
    from wh_server.migrations import m0001_schema_v1

    path = tmp_path / "wh.sqlite"
    connection = sqlite3.connect(path)
    connection.executescript(m0001_schema_v1.SQL)
    connection.execute("PRAGMA user_version = 1")
    connection.execute(
        "INSERT INTO worker_groups (id, name, kind, tailnet_tag, created_at) "
        "VALUES ('g1', 'shared', 'shared', 'tag:wh-worker-shared', 1)"
    )
    for worker_id, heartbeat in (("old", 10), ("new", 20), ("never", None)):
        connection.execute(
            "INSERT INTO workers (id, name, kind, group_id, tailnet_node_id, status, created_at, last_heartbeat) "
            "VALUES (?, ?, 'shared', 'g1', 'n1', 'online', 1, ?)",
            (worker_id, worker_id, heartbeat),
        )
    connection.commit()
    connection.close()
    db = await Database.open(path)
    try:
        assert await db.user_version() == LATEST_VERSION
        rows = await db.fetchall("SELECT id, tailnet_node_id, status FROM workers ORDER BY id")
        assert rows == [
            {"id": "never", "tailnet_node_id": None, "status": "offline"},
            {"id": "new", "tailnet_node_id": "n1", "status": "online"},
            {"id": "old", "tailnet_node_id": None, "status": "offline"},
        ]
    finally:
        await db.close()
