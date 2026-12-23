from __future__ import annotations

import json
from pathlib import Path

import httpx
import pytest

from wh_server import cli
from wh_server.adapters.headscale import HeadscaleHttpClient

STALE_RULE = {
    "action": "accept",
    "src": ["tag:wh-orchestrator"],
    "dst": ["tag:wh-personal-dome"],
    "users": ["autogroup:nonroot"],
}


@pytest.fixture
def env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    key = tmp_path / "hs.key"
    key.write_text("hs-api-key\n")
    monkeypatch.setenv("WH_DB_PATH", str(tmp_path / "wh.sqlite"))
    monkeypatch.setenv("WH_PUBLIC_URL", "https://wh.example")
    monkeypatch.setenv("WH_HEADSCALE_URL", "https://hs.example")
    monkeypatch.setenv("WH_HEADSCALE_API_KEY_FILE", str(key))
    return tmp_path


def fake_headscale(monkeypatch: pytest.MonkeyPatch, policy: dict) -> dict:
    state = {"policy": json.dumps(policy), "puts": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["authorization"] == "Bearer hs-api-key"
        if request.method == "GET":
            return httpx.Response(200, json={"policy": state["policy"]})
        state["policy"] = json.loads(request.content)["policy"]
        state["puts"] += 1
        return httpx.Response(200, json={"policy": state["policy"]})

    def create(base_url: str, api_key: str, *, user: str) -> HeadscaleHttpClient:
        assert (base_url, api_key, user) == ("https://hs.example", "hs-api-key", "wh")
        http = httpx.AsyncClient(
            base_url=base_url,
            headers={"Authorization": f"Bearer {api_key}"},
            transport=httpx.MockTransport(handler),
        )
        return HeadscaleHttpClient(http, user=user)

    monkeypatch.setattr(cli.HeadscaleHttpClient, "create", staticmethod(create))
    return state


def test_sync_policy_upgrades_every_group_tag_and_ephemeral(
    env: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    replies = ["admin password 1", "admin password 1"]
    monkeypatch.setattr(cli.getpass, "getpass", lambda prompt="": replies.pop(0))
    assert cli.main(["bootstrap-admin", "--username", "dome"]) == 0
    capsys.readouterr()
    state = fake_headscale(monkeypatch, {"ssh": [dict(STALE_RULE)]})

    assert cli.main(["sync-policy"]) == 0
    out = capsys.readouterr().out
    for tag in ("tag:wh-worker-shared", "tag:wh-personal-dome", "tag:wh-pool-dome", "tag:wh-ephemeral"):
        assert tag in out
    policy = json.loads(state["policy"])
    rules = {rule["dst"][0]: rule["users"] for rule in policy["ssh"]}
    assert rules == {
        tag: ["autogroup:nonroot", "root"]
        for tag in ("tag:wh-personal-dome", "tag:wh-pool-dome", "tag:wh-worker-shared", "tag:wh-ephemeral")
    }
    assert set(policy["tagOwners"]) == {
        "tag:wh-orchestrator", "tag:wh-worker-shared", "tag:wh-personal-dome", "tag:wh-pool-dome", "tag:wh-ephemeral"
    }


    puts = state["puts"]
    assert cli.main(["sync-policy"]) == 0
    assert state["puts"] == puts


def test_sync_policy_requires_configuration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("WH_DB_PATH", str(tmp_path / "wh.sqlite"))
    for name in ("WH_PUBLIC_URL", "WH_HEADSCALE_URL", "WH_HEADSCALE_API_KEY_FILE"):
        monkeypatch.delenv(name, raising=False)
    assert cli.main(["sync-policy"]) == 2
    assert "wh-server:" in capsys.readouterr().err
