from __future__ import annotations

import httpx

from conftest import DEFAULT_PASSWORD, WEB_ORIGIN, Identities, bearer
from wh_server.auth.principal import SESSION_COOKIE
from wh_server.deps import Deps
from wh_server.testing.fakes import FakeClock

LOGIN = "/api/v1/auth/login"


async def login(control: httpx.AsyncClient, username: str, password: str, **headers: str):
    response = await control.post(
        LOGIN, json={"username": username, "password": password}, headers={"Origin": WEB_ORIGIN, **headers}
    )
    control.cookies.clear()
    return response


async def test_login_sets_strict_cookie_and_returns_csrf(
    control: httpx.AsyncClient, identities: Identities
) -> None:
    user = await identities.user("alice")
    response = await login(control, "Alice", DEFAULT_PASSWORD)
    assert response.status_code == 200
    body = response.json()
    assert body["user"]["id"] == user["id"]
    assert body["csrf_token"]
    cookie = response.headers["set-cookie"].lower()
    assert "httponly" in cookie and "samesite=strict" in cookie and "secure" in cookie
    assert "domain" not in cookie


async def test_wrong_password_and_unknown_user_get_the_same_401(
    control: httpx.AsyncClient, identities: Identities
) -> None:
    await identities.user("alice")
    wrong = await login(control, "alice", "not the password!")
    unknown = await login(control, "nobody", "not the password!")
    assert wrong.status_code == unknown.status_code == 401
    assert wrong.json() == unknown.json()
    assert wrong.json()["detail"]["code"] == "INVALID_CREDENTIALS"


async def test_login_requires_origin(control: httpx.AsyncClient, identities: Identities) -> None:
    await identities.user("alice")
    response = await control.post(LOGIN, json={"username": "alice", "password": DEFAULT_PASSWORD})
    assert response.status_code == 403
    assert response.json()["detail"]["code"] == "ORIGIN_NOT_ALLOWED"


async def test_five_failures_per_username_then_429_until_window_passes(
    control: httpx.AsyncClient, identities: Identities, clock: FakeClock
) -> None:
    await identities.user("alice")
    for _ in range(5):
        assert (await login(control, "alice", "wrong password!!")).status_code == 401
    limited = await login(control, "alice", DEFAULT_PASSWORD)
    assert limited.status_code == 429
    assert limited.json()["detail"]["code"] == "RATE_LIMITED"
    assert int(limited.headers["retry-after"]) >= 1
    clock.advance(61)
    assert (await login(control, "alice", DEFAULT_PASSWORD)).status_code == 200


async def test_rate_limit_also_applies_per_client_address(
    control: httpx.AsyncClient, identities: Identities
) -> None:
    await identities.user("alice")
    for index in range(5):
        assert (await login(control, f"nobody{index}", "wrong password!!")).status_code == 401
    assert (await login(control, "alice", DEFAULT_PASSWORD)).status_code == 429


async def test_disabled_user_cannot_log_in(
    control: httpx.AsyncClient, identities: Identities, deps: Deps
) -> None:
    user = await identities.user("alice")
    await deps.db.execute("UPDATE users SET disabled=1 WHERE id=?", (user["id"],))
    assert (await login(control, "alice", DEFAULT_PASSWORD)).status_code == 401


async def test_me_and_logout(control: httpx.AsyncClient, identities: Identities) -> None:
    session = await identities.web_session(await identities.user("alice"))
    me = await control.get("/api/v1/auth/me", headers=session.headers)
    assert me.status_code == 200
    assert me.json()["csrf_token"] == session.csrf_token
    assert (await control.post("/api/v1/auth/logout", headers=session.headers)).status_code == 204
    assert (await control.get("/api/v1/auth/me", headers=session.headers)).status_code == 401


async def test_session_expires_after_twelve_hours(
    control: httpx.AsyncClient, identities: Identities, clock: FakeClock
) -> None:
    session = await identities.web_session(await identities.user("alice"))
    clock.advance(12 * 3600 + 1)
    response = await control.get("/api/v1/auth/me", headers=session.headers)
    assert response.status_code == 401
    assert response.json()["detail"]["code"] == "UNAUTHENTICATED"


async def test_cookie_mutation_needs_exact_origin_and_csrf(
    control: httpx.AsyncClient, identities: Identities
) -> None:
    session = await identities.web_session(await identities.user("alice"))
    cookie = {"Cookie": f"{SESSION_COOKIE}={session.cookie}"}
    no_origin = await control.post("/api/v1/auth/keys", json={"label": "x"}, headers={**cookie, "X-CSRF-Token": session.csrf_token})
    assert no_origin.json()["detail"]["code"] == "ORIGIN_NOT_ALLOWED"
    other_origin = await control.post(
        "/api/v1/auth/keys", json={"label": "x"},
        headers={**session.headers, "Origin": "https://evil.test"},
    )
    assert other_origin.status_code == 403
    no_csrf = await control.post(
        "/api/v1/auth/keys", json={"label": "x"}, headers={**cookie, "Origin": WEB_ORIGIN}
    )
    assert no_csrf.status_code == 403 and no_csrf.json()["detail"]["code"] == "CSRF_FAILED"
    bad_csrf = await control.post(
        "/api/v1/auth/keys", json={"label": "x"}, headers={**session.headers, "X-CSRF-Token": "nope"}
    )
    assert bad_csrf.status_code == 403
    ok = await control.post("/api/v1/auth/keys", json={"label": "x"}, headers=session.headers)
    assert ok.status_code == 201
    safe = await control.get("/api/v1/auth/keys", headers=cookie)
    assert safe.status_code == 200


async def test_invalid_bearer_never_falls_back_to_cookie(
    control: httpx.AsyncClient, identities: Identities
) -> None:
    session = await identities.web_session(await identities.user("alice"))
    for header in ("Bearer whk_invalid", "Basic abc", "Bearer not-a-key"):
        response = await control.get(
            "/api/v1/auth/me", headers={**session.headers, "Authorization": header}
        )
        assert response.status_code == 401, header


async def test_api_key_lifecycle_and_revocation(
    control: httpx.AsyncClient, identities: Identities
) -> None:
    alice = await identities.user("alice")
    session = await identities.web_session(alice)
    created = await control.post("/api/v1/auth/keys", json={"label": "laptop"}, headers=session.headers)
    assert created.status_code == 201
    token = created.json()["token"]
    key = created.json()["key"]
    assert token.startswith("whk_") and token.startswith(key["prefix"]) and key["prefix"] != token
    listed = await control.get("/api/v1/auth/keys", headers=session.headers)
    assert [k["id"] for k in listed.json()] == [key["id"]]
    assert "token" not in listed.json()[0] and "token_hash" not in listed.json()[0]

    # API keys authenticate but are not web sessions.
    via_key = await control.get("/api/v1/auth/keys", headers=bearer(token))
    assert via_key.status_code == 403
    assert via_key.json()["detail"]["code"] == "WEB_SESSION_REQUIRED"

    revoked = await control.delete(f"/api/v1/auth/keys/{key['id']}", headers=session.headers)
    assert revoked.status_code == 204
    after = await control.get("/api/v1/auth/keys", headers=bearer(token))
    assert after.status_code == 401
    listed = await control.get("/api/v1/auth/keys", headers=session.headers)
    assert listed.json()[0]["revoked_at"] is not None


async def test_cannot_revoke_another_users_key(
    control: httpx.AsyncClient, identities: Identities
) -> None:
    alice = await identities.user("alice")
    bob = await identities.user("bob")
    key, token = await identities.api_key(bob)
    session = await identities.web_session(alice)
    response = await control.delete(f"/api/v1/auth/keys/{key['id']}", headers=session.headers)
    assert response.status_code == 404
    assert response.json()["detail"]["code"] == "NOT_FOUND"
    assert (await control.get("/api/v1/auth/keys", headers=bearer(token))).status_code == 403


async def test_disabled_user_api_key_and_session_stop_working(
    control: httpx.AsyncClient, identities: Identities, deps: Deps
) -> None:
    alice = await identities.user("alice")
    _, token = await identities.api_key(alice)
    session = await identities.web_session(alice)
    await deps.db.execute("UPDATE users SET disabled=1 WHERE id=?", (alice["id"],))
    assert (await control.get("/api/v1/auth/keys", headers=bearer(token))).status_code == 401
    assert (await control.get("/api/v1/auth/me", headers=session.headers)).status_code == 401


async def test_password_change_revokes_sessions(
    control: httpx.AsyncClient, identities: Identities
) -> None:
    alice = await identities.user("alice")
    session = await identities.web_session(alice)
    other = await identities.web_session(alice)
    wrong = await control.post(
        "/api/v1/auth/password",
        json={"current_password": "not my password", "new_password": "a brand new secret"},
        headers=session.headers,
    )
    assert wrong.status_code == 403
    changed = await control.post(
        "/api/v1/auth/password",
        json={"current_password": DEFAULT_PASSWORD, "new_password": "a brand new secret"},
        headers=session.headers,
    )
    assert changed.status_code == 204
    for s in (session, other):
        assert (await control.get("/api/v1/auth/me", headers=s.headers)).status_code == 401
    assert (await login(control, "alice", DEFAULT_PASSWORD)).status_code == 401
    assert (await login(control, "alice", "a brand new secret")).status_code == 200


async def test_short_password_is_validation_error(
    control: httpx.AsyncClient, identities: Identities
) -> None:
    session = await identities.web_session(await identities.user("alice"))
    response = await control.post(
        "/api/v1/auth/password",
        json={"current_password": DEFAULT_PASSWORD, "new_password": "short"},
        headers=session.headers,
    )
    assert response.status_code == 422


async def test_unknown_route_uses_error_shape(control: httpx.AsyncClient) -> None:
    response = await control.get("/api/v1/nope")
    assert response.status_code == 404
    assert response.json()["detail"]["code"] == "NOT_FOUND"


async def test_health_is_public(control: httpx.AsyncClient) -> None:
    response = await control.get("/api/v1/health")
    assert response.status_code == 200 and response.json() == {"status": "ok"}
