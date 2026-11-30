"""One-command client setup tokens (CONTRACTS §4.1): issue, render, redeem."""

from __future__ import annotations

from pathlib import Path

import pytest

from conftest import Identities, bearer
from wh_server.deps import Deps
from wh_server.testing.fakes import FakeClock

TEMPLATE = "#!/bin/bash\nURL='{{PUBLIC_URL}}'\nTOKEN='{{TOKEN}}'\n"

@pytest.fixture
def setup_asset(deps: Deps) -> Path:
    path = deps.config.assets_dir / "client" / "install" / "setup.sh.tmpl"
    path.parent.mkdir(parents=True)
    path.write_text(TEMPLATE)
    return path

async def _issue(identities: Identities, user, **body) -> dict:
    session = await identities.web_session(user)
    response = await identities.control.post("/api/v1/setup-tokens", json=body, headers=session.headers)
    assert response.status_code == 200, response.text
    return response.json()

async def test_issue_needs_a_web_session(identities: Identities) -> None:
    alice = await identities.user("alice")
    _, key = await identities.api_key(alice)
    control = identities.control
    assert (await control.post("/api/v1/setup-tokens", json={}, headers=bearer(key))).status_code == 403
    assert (await control.post("/api/v1/setup-tokens", json={})).status_code == 401

async def test_issue_render_and_single_use_redeem(
    deps: Deps, identities: Identities, setup_asset: Path
) -> None:
    alice = await identities.user("alice")
    view = await _issue(identities, alice)
    token = view["token"]
    assert view["command"] == f"curl -fsSL https://wh.test/setup/{token} | bash"
    assert view["expires_at"] == deps.clock() + 3600
    assert view["worker"] == "none"
    control = identities.control

    for _ in range(2):  # rendering does not consume
        script = await control.get(f"/setup/{token}")
        assert script.status_code == 200
        assert script.headers["content-type"].startswith("text/x-shellscript")
        assert script.headers["cache-control"] == "no-store"
        assert script.text == f"#!/bin/bash\nURL='https://wh.test'\nTOKEN='{token}'\n"

    redeemed = await control.post(f"/api/v1/setup/{token}/redeem", json={"hostname": "laptop"})
    assert redeemed.status_code == 200, redeemed.text
    bundle = redeemed.json()
    assert bundle["orchestrator_url"] == "https://wh.test"
    assert bundle["worker_install_command"] is None
    assert bundle["api_key"].startswith("whk_")

    # The key belongs to the token's user and carries the default label.
    me = await control.get("/api/v1/workers", headers=bearer(bundle["api_key"]))
    assert me.status_code == 200
    session = await identities.web_session(alice)
    keys = (await control.get("/api/v1/auth/keys", headers=session.headers)).json()
    assert [key["label"] for key in keys] == ["setup laptop"]
    assert bundle["api_key"].startswith(keys[0]["prefix"])

    again = await control.post(f"/api/v1/setup/{token}/redeem", json={"hostname": "laptop"})
    assert again.status_code == 404
    assert (await control.get(f"/setup/{token}")).status_code == 404

async def test_labels_from_request_then_token(identities: Identities, setup_asset: Path) -> None:
    alice = await identities.user("alice")
    control = identities.control
    first = await _issue(identities, alice, label="work laptop")
    second = await _issue(identities, alice, label="ignored")
    third = await _issue(identities, alice)
    await control.post(f"/api/v1/setup/{first['token']}/redeem", json={"hostname": "h1"})
    await control.post(f"/api/v1/setup/{second['token']}/redeem", json={"hostname": "h2", "label": "from request"})
    await control.post(f"/api/v1/setup/{third['token']}/redeem", json={"hostname": "h3"})
    session = await identities.web_session(alice)
    keys = (await control.get("/api/v1/auth/keys", headers=session.headers)).json()
    assert sorted(key["label"] for key in keys) == ["from request", "setup h3", "work laptop"]

async def test_api_key_belongs_to_the_token_user(identities: Identities, setup_asset: Path) -> None:
    alice = await identities.user("alice")
    bob = await identities.user("bob")
    view = await _issue(identities, bob)
    bundle = (await identities.control.post(f"/api/v1/setup/{view['token']}/redeem", json={"hostname": "x"})).json()
    alice_keys = (await identities.control.get(
        "/api/v1/auth/keys", headers=(await identities.web_session(alice)).headers)).json()
    bob_keys = (await identities.control.get(
        "/api/v1/auth/keys", headers=(await identities.web_session(bob)).headers)).json()
    assert alice_keys == []
    assert len(bob_keys) == 1 and bundle["api_key"].startswith(bob_keys[0]["prefix"])

async def test_token_expires(clock: FakeClock, identities: Identities, setup_asset: Path) -> None:
    alice = await identities.user("alice")
    view = await _issue(identities, alice)
    clock.advance(3601)
    assert (await identities.control.get(f"/setup/{view['token']}")).status_code == 404
    redeem = await identities.control.post(f"/api/v1/setup/{view['token']}/redeem", json={"hostname": "h"})
    assert redeem.status_code == 404

async def test_disabled_user_token_is_404_and_not_consumed(
    deps: Deps, identities: Identities, setup_asset: Path
) -> None:
    alice = await identities.user("alice")
    view = await _issue(identities, alice)
    await deps.db.execute("UPDATE users SET disabled=1 WHERE id=?", (alice["id"],))
    control = identities.control
    assert (await control.get(f"/setup/{view['token']}")).status_code == 404
    assert (await control.post(f"/api/v1/setup/{view['token']}/redeem", json={"hostname": "h"})).status_code == 404
    assert (await deps.db.fetchone("SELECT COUNT(*) AS n FROM api_keys"))["n"] == 0
    row = await deps.db.fetchone("SELECT redeemed_at FROM setup_tokens")
    assert row["redeemed_at"] is None

async def test_unknown_token_and_missing_template(deps: Deps, identities: Identities) -> None:
    control = identities.control
    assert (await control.get("/setup/nope")).status_code == 404
    assert (await control.post("/api/v1/setup/nope/redeem", json={"hostname": "h"})).status_code == 404
    alice = await identities.user("alice")
    view = await _issue(identities, alice)
    missing = await control.get(f"/setup/{view['token']}")
    assert missing.status_code == 503
    assert missing.json()["detail"]["code"] == "ASSET_MISSING"

async def test_redeem_rejects_unknown_fields(identities: Identities, setup_asset: Path) -> None:
    alice = await identities.user("alice")
    view = await _issue(identities, alice)
    bad = await identities.control.post(f"/api/v1/setup/{view['token']}/redeem", json={"hostname": "h", "x": 1})
    assert bad.status_code == 422
    assert (await identities.control.get(f"/setup/{view['token']}")).status_code == 200

async def test_worker_install_command_is_a_personal_persistent_token(
    deps: Deps, identities: Identities, setup_asset: Path
) -> None:
    alice = await identities.user("alice")
    view = await _issue(identities, alice, worker="persistent")
    assert view["worker"] == "persistent"
    bundle = (await identities.control.post(f"/api/v1/setup/{view['token']}/redeem", json={"hostname": "box"})).json()
    command = bundle["worker_install_command"]
    prefix, suffix = "curl -fsSL https://wh.test/install/", " | bash"
    assert command.startswith(prefix) and command.endswith(suffix)
    install_token = command[len(prefix):-len(suffix)]
    row = await deps.db.fetchone("SELECT kind, group_id, created_by, expires_at FROM install_tokens")
    personal = await deps.db.fetchone(
        "SELECT id FROM worker_groups WHERE kind='personal' AND owner_user_id=?", (alice["id"],)
    )
    assert row["kind"] == "persistent" and row["group_id"] == personal["id"] and row["created_by"] == alice["id"]
    assert row["expires_at"] == deps.clock() + 3600
    # The worker installer itself is served for that token (asset missing → 503, not 404).
    assert (await identities.control.get(f"/install/{install_token}")).status_code == 503

async def test_issue_validates_body(identities: Identities) -> None:
    alice = await identities.user("alice")
    session = await identities.web_session(alice)
    control = identities.control
    for body in ({"worker": "ephemeral"}, {"label": ""}, {"extra": True}):
        assert (await control.post("/api/v1/setup-tokens", json=body, headers=session.headers)).status_code == 422
