from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from wh_server.database import Database
from wh_server.migrations import LATEST_VERSION, STEPS, MigrationError, split_statements

EXPECTED_TABLES = {
    "users", "api_keys", "web_sessions", "invites", "worker_groups", "group_members",
    "storages", "group_storages", "workers", "worker_storages", "install_tokens", "leases",
    "jobs", "queue_changes", "queue_change_impacts", "queue_previews", "events",
    "notebooks", "settings", "setup_tokens", "ssh_listeners", "worker_updates",
}


async def test_fresh_database_reaches_latest_version_with_full_schema(tmp_path: Path) -> None:
    db = await Database.open(tmp_path / "new" / "wh.sqlite")
    try:
        assert await db.user_version() == LATEST_VERSION
        rows = await db.fetchall("SELECT name FROM sqlite_master WHERE type='table'")
        tables = {row["name"] for row in rows}
        assert EXPECTED_TABLES <= tables
        assert not {name for name in tables if "tunnel" in name}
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


async def test_v9_moves_the_tunnel_port_to_the_notebook(tmp_path: Path) -> None:
    path = tmp_path / "wh.sqlite"
    connection = sqlite3.connect(path)
    for step in STEPS[:8]:
        connection.executescript(step.SQL)
    connection.executescript("""
        PRAGMA user_version = 8;
        INSERT INTO users (id, username, display_name, created_at, updated_at)
        VALUES ('u1', 'alice', 'Alice', 1, 1);
        INSERT INTO worker_groups (id, name, kind, tailnet_tag, created_at)
        VALUES ('g1', 'shared', 'shared', 'tag:wh-worker-shared', 1);
        INSERT INTO workers (id, name, kind, group_id, created_at) VALUES ('w1', 'w', 'shared', 'g1', 1);
        INSERT INTO jobs (id, owner_user_id, actor_id, worker_id, worker_name, name, command, state, created_at)
        VALUES ('j1', 'u1', 'api_key:k', 'w1', 'w', 'marimo', 'true', 'running', 1);
        INSERT INTO tunnels (id, label, owner_user_id, worker_id, name, remote_port, state, created_at)
        VALUES ('t1', 'l1', 'u1', 'w1', 'notebook n1', 28003, 'active', 1),
               ('t2', 'l2', 'u1', 'w1', 'app', 8080, 'active', 1);
        INSERT INTO tunnel_tickets VALUES ('h1', 't1', 'u1', 1, 2);
        INSERT INTO tunnel_sessions VALUES ('s1', 'h2', 't2', 'u1', 1, 2);
        INSERT INTO notebooks (id, owner_user_id, worker_id, job_id, tunnel_id, cwd, notebook_path,
                               url_token, state, created_at, stopped_at)
        VALUES ('n1', 'u1', 'w1', 'j1', 't1', '/d', 'nb.py', 'tok1', 'running', 5, NULL),
               ('n2', 'u1', 'w1', NULL, NULL, '/e', NULL, 'tok2', 'stopped', 6, 7);
    """)
    connection.close()
    db = await Database.open(path)
    try:
        assert await db.user_version() == LATEST_VERSION
        assert await db.fetchall("SELECT * FROM notebooks ORDER BY id") == [
            {"id": "n1", "owner_user_id": "u1", "worker_id": "w1", "job_id": "j1", "remote_port": 28003,
             "cwd": "/d", "notebook_path": "nb.py", "url_token": "tok1", "state": "running",
             "created_at": 5, "stopped_at": None},
            {"id": "n2", "owner_user_id": "u1", "worker_id": "w1", "job_id": None, "remote_port": None,
             "cwd": "/e", "notebook_path": None, "url_token": "tok2", "state": "stopped",
             "created_at": 6, "stopped_at": 7},
        ]
        assert await db.fetchall("SELECT name FROM sqlite_master WHERE name LIKE '%tunnel%'") == []
        assert await db.fetchall("SELECT name FROM sqlite_master WHERE name='notebooks_by_owner'")
        assert await db.fetchall("PRAGMA foreign_key_check") == []
        with pytest.raises(sqlite3.IntegrityError):
            await db.execute("UPDATE notebooks SET remote_port=65536 WHERE id='n1'")
        await db.execute("DELETE FROM jobs WHERE id='j1'")
        assert (await db.fetchone("SELECT job_id FROM notebooks WHERE id='n1'"))["job_id"] is None
    finally:
        await db.close()

async def test_v10_keeps_jobs_as_any_gpu_jobs_without_minimums(tmp_path: Path) -> None:
    path = tmp_path / "wh.sqlite"
    connection = sqlite3.connect(path)
    for step in STEPS[:9]:
        connection.executescript(step.SQL)
    connection.executescript("""
        PRAGMA user_version = 9;
        INSERT INTO users (id, username, display_name, created_at, updated_at)
        VALUES ('u1', 'alice', 'Alice', 1, 1);
        INSERT INTO worker_groups (id, name, kind, tailnet_tag, created_at)
        VALUES ('g1', 'shared', 'shared', 'tag:wh-worker-shared', 1);
        INSERT INTO workers (id, name, kind, group_id, created_at) VALUES ('w1', 'w', 'shared', 'g1', 1);
        INSERT INTO jobs (id, owner_user_id, actor_id, worker_id, worker_name, name, command, gpu_count,
                          gpu_indices, state, queue_position, created_at)
        VALUES ('j1', 'u1', 'api_key:k', 'w1', 'w', 'train', 'true', 2, '[0, 1]', 'running', NULL, 1),
               ('j2', 'u1', 'api_key:k', 'w1', 'w', 'next', 'true', 1, '[]', 'queued', 1, 2);
    """)
    connection.row_factory = sqlite3.Row
    before = [dict(row) for row in connection.execute("SELECT * FROM jobs ORDER BY id")]
    connection.close()
    db = await Database.open(path)
    try:
        assert await db.user_version() == LATEST_VERSION
        added = {"target_gpu_uuids": None, "min_vram_gb": None, "min_ram_gb": None, "min_cpus": None}
        assert await db.fetchall("SELECT * FROM jobs ORDER BY id") == [{**row, **added} for row in before]
    finally:
        await db.close()
