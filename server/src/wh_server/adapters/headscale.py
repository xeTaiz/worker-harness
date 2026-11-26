"""Headscale admin REST API v1 client (``HeadscaleClient`` port).

Endpoints: ``GET/PUT /api/v1/policy`` (database policy mode),
``GET /api/v1/user?name=``, ``POST /api/v1/preauthkey``, ``DELETE /api/v1/node/{id}``.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx

from ..errors import HeadscaleError
from ..tailnet_tags import ORCHESTRATOR_TAG
from . import hujson

ORCHESTRATOR_TO_WORKER_PORTS = "*"
REGISTRATION_PORT = 12888
SSH_USERS = ["autogroup:nonroot"]


def worker_tag_rules(tag: str) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """The ACL and SSH rules CONTRACTS §8 requires for one worker tag."""
    acls = [
        {"action": "accept", "src": [ORCHESTRATOR_TAG], "dst": [f"{tag}:{ORCHESTRATOR_TO_WORKER_PORTS}"]},
        {"action": "accept", "src": [tag], "dst": [f"{ORCHESTRATOR_TAG}:{REGISTRATION_PORT}"]},
    ]
    ssh = [{"action": "accept", "src": [ORCHESTRATOR_TAG], "dst": [tag], "users": list(SSH_USERS)}]
    return acls, ssh


def add_worker_tag(policy: dict[str, Any], tag: str, owner: str) -> bool:
    """Add tag owner and rules for ``tag`` to ``policy`` in place; return whether it changed."""
    changed = False
    owners = policy.setdefault("tagOwners", {})
    if tag not in owners:
        owners[tag] = [owner]
        changed = True
    acls, ssh = worker_tag_rules(tag)
    for section, rules in (("acls", acls), ("ssh", ssh)):
        existing = policy.setdefault(section, [])
        for rule in rules:
            if rule not in existing:
                existing.append(rule)
                changed = True
    return changed


class HeadscaleHttpClient:
    def __init__(
        self,
        client: httpx.AsyncClient,
        *,
        user: str,
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        """``client`` must carry the base URL and ``Authorization: Bearer <api key>``."""
        self._client = client
        self._user = user
        self._now = now
        self._policy_lock = asyncio.Lock()

    @classmethod
    def create(cls, base_url: str, api_key: str, *, user: str) -> HeadscaleHttpClient:
        client = httpx.AsyncClient(
            base_url=base_url,
            headers={"Authorization": f"Bearer {api_key}"},
            timeout=httpx.Timeout(15.0),
        )
        return cls(client, user=user)

    async def aclose(self) -> None:
        await self._client.aclose()

    async def _request(self, method: str, path: str, **kwargs: Any) -> dict[str, Any]:
        try:
            response = await self._client.request(method, path, **kwargs)
        except httpx.HTTPError as exc:
            raise HeadscaleError(f"{method} {path}: {exc}") from exc
        if response.status_code >= 400:
            raise HeadscaleError(f"{method} {path}: HTTP {response.status_code}: {response.text[:500]}")
        if not response.content:
            return {}
        try:
            body = response.json()
        except ValueError as exc:
            raise HeadscaleError(f"{method} {path}: response is not JSON") from exc
        if not isinstance(body, dict):
            raise HeadscaleError(f"{method} {path}: response is not a JSON object")
        return body

    async def ensure_tag(self, tag: str) -> None:
        # Headscale's policy API has no conditional write: serialize the read-modify-write
        # in-process (the orchestrator is the only policy writer) and re-read under the lock
        # so a concurrent caller never PUTs a document missing another caller's tag.
        async with self._policy_lock:
            body = await self._request("GET", "/api/v1/policy")
            raw = body.get("policy") or ""
            try:
                policy = hujson.loads(raw)
            except ValueError as exc:
                raise HeadscaleError(f"stored policy is not valid HuJSON: {exc}") from exc
            if not isinstance(policy, dict):
                raise HeadscaleError("stored policy is not a JSON object")
            if add_worker_tag(policy, tag, f"{self._user}@"):
                await self._request("PUT", "/api/v1/policy", json={"policy": json.dumps(policy, indent=2)})

    async def _user_id(self) -> str:
        body = await self._request("GET", "/api/v1/user", params={"name": self._user})
        for user in body.get("users") or []:
            if user.get("name") == self._user and user.get("id") is not None:
                return str(user["id"])
        raise HeadscaleError(f"Headscale user {self._user!r} does not exist")

    async def create_preauth_key(
        self, *, tags: list[str], ephemeral: bool, reusable: bool, expires_in_seconds: int
    ) -> str:
        if expires_in_seconds <= 0:
            raise ValueError("expires_in_seconds must be positive")
        expiration = self._now() + timedelta(seconds=expires_in_seconds)
        body = await self._request(
            "POST",
            "/api/v1/preauthkey",
            json={
                "user": await self._user_id(),
                "reusable": reusable,
                "ephemeral": ephemeral,
                "expiration": expiration.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "aclTags": list(tags),
            },
        )
        key = (body.get("preAuthKey") or {}).get("key")
        if not isinstance(key, str) or not key:
            raise HeadscaleError("preauthkey response carries no key")
        return key

    async def delete_node(self, node_id: str) -> None:
        if not node_id.isdecimal():
            raise ValueError("Headscale node ids are decimal")
        await self._request("DELETE", f"/api/v1/node/{node_id}")
