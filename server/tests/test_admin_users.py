from __future__ import annotations

import httpx

from conftest import DEFAULT_PASSWORD, WEB_ORIGIN, Identities, bearer
from wh_server.deps import Deps
from wh_server.repos import groups as groups_repo

USERS = "/api/v1/admin/users"


async def test_admin_api_key_gets_web_session_required(
    control: httpx.AsyncClient, identities: Identities
) -> None:
    admin = await identities.admin()
    _, token = await identities.api_key(admin)
    response = await control.get(USERS, headers=bearer(token))
    assert response.status_code == 403
    assert response.json()["detail"]["code"] == "WEB_SESSION_REQUIRED"


async def test_non_admin_web_session_is_forbidden(
    control: httpx.AsyncClient, identities: Identities
) -> None:
    session = await identities.web_session(await identities.user("alice"))
    response = await control.get(USERS, headers=session.headers)
    assert response.status_code == 403
    assert response.json()["detail"]["code"] == "ADMIN_REQUIRED"


async def test_unauthenticated_admin_request_is_401(control: httpx.AsyncClient) -> None:
    assert (await control.get(USERS)).status_code == 401


async def test_create_user_creates_personal_group(
    control: httpx.AsyncClient, identities: Identities, deps: Deps
) -> None:
    session = await identities.web_session(await identities.admin())
    response = await control.post(
        USERS,
        json={"username": "Bob", "display_name": " Bob B ", "is_admin": False, "password": DEFAULT_PASSWORD},
        headers=session.headers,
    )
    assert response.status_code == 201
    user = response.json()
    assert user["username"] == "bob" and user["display_name"] == "Bob B"
    assert set(user) == {"id", "username", "display_name", "is_admin", "disabled", "created_at"}
    group = await groups_repo.get_personal_group(deps.db, user["id"])
    assert group is not None
    assert group["tailnet_tag"] == "tag:wh-personal-bob"
    assert await groups_repo.list_member_ids(deps.db, group["id"]) == [user["id"]]
    listed = await control.get(USERS, headers=session.headers)
    assert {u["username"] for u in listed.json()} == {"root", "bob"}


async def test_user_without_password_cannot_log_in(
    control: httpx.AsyncClient, identities: Identities
) -> None:
    session = await identities.web_session(await identities.admin())
    created = await control.post(
        USERS, json={"username": "carol", "display_name": "Carol", "is_admin": False},
        headers=session.headers,
    )
    assert created.status_code == 201
    login = await control.post(
        "/api/v1/auth/login", json={"username": "carol", "password": DEFAULT_PASSWORD},
        headers={"Origin": WEB_ORIGIN},
    )
    assert login.status_code == 401


async def test_duplicate_or_invalid_username(
    control: httpx.AsyncClient, identities: Identities
) -> None:
    session = await identities.web_session(await identities.admin())
    body = {"username": "dave", "display_name": "Dave", "is_admin": False}
    assert (await control.post(USERS, json=body, headers=session.headers)).status_code == 201
    duplicate = await control.post(USERS, json=body, headers=session.headers)
    assert duplicate.status_code == 409
    assert duplicate.json()["detail"]["code"] == "USERNAME_TAKEN"
    for bad in ("x", "has space", "under_score", "-dash", "a" * 33):
        response = await control.post(
            USERS, json={**body, "username": bad}, headers=session.headers
        )
        assert response.status_code == 422, bad


async def test_disable_revokes_credentials_and_last_admin_is_protected(
    control: httpx.AsyncClient, identities: Identities
) -> None:
    admin = await identities.admin()
    session = await identities.web_session(admin)
    alice = await identities.user("alice")
    _, token = await identities.api_key(alice)
    alice_session = await identities.web_session(alice)

    disabled = await control.patch(
        f"{USERS}/{alice['id']}", json={"disabled": True}, headers=session.headers
    )
    assert disabled.status_code == 200 and disabled.json()["disabled"] is True
    assert (await control.get("/api/v1/auth/me", headers=alice_session.headers)).status_code == 401
    assert (await control.get("/api/v1/auth/keys", headers=bearer(token))).status_code == 401

    # Re-enabling does not resurrect revoked keys.
    await control.patch(f"{USERS}/{alice['id']}", json={"disabled": False}, headers=session.headers)
    assert (await control.get("/api/v1/auth/keys", headers=bearer(token))).status_code == 401

    last = await control.patch(
        f"{USERS}/{admin['id']}", json={"is_admin": False}, headers=session.headers
    )
    assert last.status_code == 409 and last.json()["detail"]["code"] == "LAST_ADMIN"

    promoted = await control.patch(
        f"{USERS}/{alice['id']}", json={"is_admin": True, "display_name": "Alice A"},
        headers=session.headers,
    )
    assert promoted.json()["is_admin"] is True and promoted.json()["display_name"] == "Alice A"
    demoted = await control.patch(
        f"{USERS}/{admin['id']}", json={"is_admin": False}, headers=session.headers
    )
    assert demoted.status_code == 200


async def test_patch_unknown_user_is_404(control: httpx.AsyncClient, identities: Identities) -> None:
    session = await identities.web_session(await identities.admin())
    response = await control.patch(f"{USERS}/missing", json={"disabled": True}, headers=session.headers)
    assert response.status_code == 404


async def test_admin_password_reset_ends_sessions(
    control: httpx.AsyncClient, identities: Identities
) -> None:
    session = await identities.web_session(await identities.admin())
    alice = await identities.user("alice")
    alice_session = await identities.web_session(alice)
    reset = await control.post(
        f"{USERS}/{alice['id']}/password", json={"password": "reset password 1"},
        headers=session.headers,
    )
    assert reset.status_code == 204
    assert (await control.get("/api/v1/auth/me", headers=alice_session.headers)).status_code == 401
    await identities.web_session(alice, password="reset password 1")
    missing = await control.post(
        f"{USERS}/missing/password", json={"password": "reset password 1"}, headers=session.headers
    )
    assert missing.status_code == 404
