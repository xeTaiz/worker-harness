from __future__ import annotations

import httpx

from conftest import PUBLIC_URL, Identities, WebSession, bearer
from wh_server.testing.fakes import FakeClock

ENROLL = "/api/v1/enroll"


async def invite(control: httpx.AsyncClient, session: WebSession, user_id: str, **body: int):
    return await control.post(
        f"/api/v1/admin/users/{user_id}/invites", json=body, headers=session.headers
    )


async def test_invite_enrolls_once_and_issues_working_key(
    control: httpx.AsyncClient, identities: Identities, clock: FakeClock
) -> None:
    session = await identities.web_session(await identities.admin())
    alice = await identities.user("alice")
    created = await invite(control, session, alice["id"])
    assert created.status_code == 201
    code = created.json()["code"]
    assert created.json()["expires_at"] == clock.now + 86400

    enrolled = await control.post(ENROLL, json={"invite_code": code, "label": "laptop"})
    assert enrolled.status_code == 200
    body = enrolled.json()
    assert body["user"]["id"] == alice["id"]
    assert body["orchestrator_url"] == PUBLIC_URL
    assert body["api_key"]["key"]["label"] == "laptop"
    token = body["api_key"]["token"]
    assert token.startswith("whk_")
    assert (await control.get("/api/v1/auth/keys", headers=bearer(token))).status_code == 403

    replay = await control.post(ENROLL, json={"invite_code": code, "label": "again"})
    assert replay.status_code == 401
    assert replay.json()["detail"]["code"] == "INVALID_INVITE"


async def test_expired_invite_is_rejected(
    control: httpx.AsyncClient, identities: Identities, clock: FakeClock
) -> None:
    session = await identities.web_session(await identities.admin())
    alice = await identities.user("alice")
    code = (await invite(control, session, alice["id"], ttl_seconds=600)).json()["code"]
    clock.advance(601)
    response = await control.post(ENROLL, json={"invite_code": code, "label": "x"})
    assert response.status_code == 401


async def test_enroll_sets_password_when_given(
    control: httpx.AsyncClient, identities: Identities
) -> None:
    session = await identities.web_session(await identities.admin())
    alice = await identities.user("alice")
    code = (await invite(control, session, alice["id"])).json()["code"]
    weak = await control.post(ENROLL, json={"invite_code": code, "label": "x", "password": "short"})
    assert weak.status_code == 422
    ok = await control.post(
        ENROLL, json={"invite_code": code, "label": "x", "password": "enrolled password"}
    )
    assert ok.status_code == 200
    await identities.web_session(alice, password="enrolled password")


async def test_unknown_code_and_disabled_user(
    control: httpx.AsyncClient, identities: Identities
) -> None:
    assert (await control.post(ENROLL, json={"invite_code": "bogus", "label": "x"})).status_code == 401
    session = await identities.web_session(await identities.admin())
    alice = await identities.user("alice")
    code = (await invite(control, session, alice["id"])).json()["code"]
    await control.patch(
        f"/api/v1/admin/users/{alice['id']}", json={"disabled": True}, headers=session.headers
    )
    assert (await control.post(ENROLL, json={"invite_code": code, "label": "x"})).status_code == 401


async def test_invite_for_unknown_user_and_ttl_bounds(
    control: httpx.AsyncClient, identities: Identities
) -> None:
    session = await identities.web_session(await identities.admin())
    assert (await invite(control, session, "missing")).status_code == 404
    alice = await identities.user("alice")
    assert (await invite(control, session, alice["id"], ttl_seconds=0)).status_code == 422
