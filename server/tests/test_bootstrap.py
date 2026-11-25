from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from wh_server import cli
from wh_server.database import Database
from wh_server.repos import groups as groups_repo
from wh_server.repos import settings as settings_repo
from wh_server.repos import users as users_repo


@pytest.fixture
def db_path(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    path = tmp_path / "wh.sqlite"
    monkeypatch.setenv("WH_DB_PATH", str(path))
    return path


def answer(monkeypatch: pytest.MonkeyPatch, *replies: str) -> None:
    pending = list(replies)
    monkeypatch.setattr(cli.getpass, "getpass", lambda prompt="": pending.pop(0))


async def _state(path: Path):
    db = await Database.open(path)
    try:
        return (
            await users_repo.list_users(db),
            await groups_repo.list_groups(db),
            await settings_repo.get_settings(db),
        )
    finally:
        await db.close()


def test_bootstrap_creates_admin_shared_and_personal_groups_once(
    db_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    answer(monkeypatch, "admin password 1", "admin password 1")
    assert cli.main(["bootstrap-admin", "--username", "Root"]) == 0
    users, groups, settings = asyncio.run(_state(db_path))
    assert [(u["username"], u["is_admin"]) for u in users] == [("root", True)]
    by_kind = {g["kind"]: g for g in groups}
    assert by_kind["shared"]["name"] == "shared"
    assert by_kind["shared"]["tailnet_tag"] == "tag:wh-worker-shared"
    assert by_kind["personal"]["tailnet_tag"] == "tag:wh-personal-root"
    assert settings["bootstrap_user_id"] == users[0]["id"]
    assert settings["shared_group_id"] == by_kind["shared"]["id"]

    answer(monkeypatch, "other password 1", "other password 1")
    assert cli.main(["bootstrap-admin", "--username", "second"]) == 1
    assert "already bootstrapped" in capsys.readouterr().err
    users, groups, _ = asyncio.run(_state(db_path))
    assert len(users) == 1 and len(groups) == 2


def test_bootstrap_rejects_mismatched_or_weak_password(
    db_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    answer(monkeypatch, "admin password 1", "admin password 2")
    assert cli.main(["bootstrap-admin", "--username", "root"]) == 2
    answer(monkeypatch, "short", "short")
    assert cli.main(["bootstrap-admin", "--username", "root"]) == 2
    assert not db_path.exists()
