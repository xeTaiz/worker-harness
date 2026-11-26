from __future__ import annotations

import json
from datetime import UTC, datetime

import httpx
import pytest

from wh_server.adapters.headscale import HeadscaleError, HeadscaleHttpClient

BASE = "https://hs.test"
FIXED_NOW = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
STORED_POLICY = """{
  // managed by worker-harness
  "groups": {"group:admin": ["dome@"]},
  "tagOwners": {
    "tag:wh-orchestrator": ["wh@"], /* orchestrator */
  },
  "acls": [
    {"action": "accept", "src": ["autogroup:member"], "dst": ["tag:wh-orchestrator:443"]},
  ],
}"""


class FakeHeadscale:
    """Minimal in-memory Headscale API recording every request."""

    def __init__(self, policy: str = STORED_POLICY) -> None:
        self.policy = policy
        self.requests: list[httpx.Request] = []

    def handler(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        path = request.url.path
        if request.headers.get("authorization") != "Bearer hs-api-key":
            return httpx.Response(401, text="unauthorized")
        if path == "/api/v1/policy" and request.method == "GET":
            return httpx.Response(200, json={"policy": self.policy, "updatedAt": "x"})
        if path == "/api/v1/policy" and request.method == "PUT":
            self.policy = json.loads(request.content)["policy"]
            return httpx.Response(200, json={"policy": self.policy})
        if path == "/api/v1/preauthkey" and request.method == "POST":
            return httpx.Response(200, json={"preAuthKey": {"key": "hs-preauth-1", "id": "3"}})
        if path.startswith("/api/v1/node/") and request.method == "DELETE":
            return httpx.Response(200, json={})
        return httpx.Response(404, text="not found")

    def puts(self) -> list[httpx.Request]:
        return [r for r in self.requests if r.method == "PUT"]


@pytest.fixture
def server() -> FakeHeadscale:
    return FakeHeadscale()


@pytest.fixture
async def client(server: FakeHeadscale):
    http = httpx.AsyncClient(
        base_url=BASE,
        headers={"Authorization": "Bearer hs-api-key"},
        transport=httpx.MockTransport(server.handler),
    )
    yield HeadscaleHttpClient(http, user="wh", now=lambda: FIXED_NOW)
    await http.aclose()


async def test_ensure_tag_adds_owner_acls_and_ssh_rules(
    client: HeadscaleHttpClient, server: FakeHeadscale
) -> None:
    await client.ensure_tag("tag:wh-worker-gpu")
    assert len(server.puts()) == 1
    policy = json.loads(server.policy)
    assert policy["groups"] == {"group:admin": ["dome@"]}
    assert policy["tagOwners"] == {"tag:wh-orchestrator": ["wh@"], "tag:wh-worker-gpu": ["wh@"]}
    assert policy["acls"] == [
        {"action": "accept", "src": ["autogroup:member"], "dst": ["tag:wh-orchestrator:443"]},
        {"action": "accept", "src": ["tag:wh-orchestrator"], "dst": ["tag:wh-worker-gpu:*"]},
        {"action": "accept", "src": ["tag:wh-worker-gpu"], "dst": ["tag:wh-orchestrator:12888"]},
    ]
    assert policy["ssh"] == [
        {
            "action": "accept",
            "src": ["tag:wh-orchestrator"],
            "dst": ["tag:wh-worker-gpu"],
            "users": ["autogroup:nonroot", "root"],
        }
    ]


async def test_ensure_tag_is_idempotent(client: HeadscaleHttpClient, server: FakeHeadscale) -> None:
    await client.ensure_tag("tag:wh-worker-gpu")
    first = server.policy
    await client.ensure_tag("tag:wh-worker-gpu")
    assert server.policy == first
    assert len(server.puts()) == 1


async def test_ensure_tag_completes_partially_present_rules(server: FakeHeadscale) -> None:
    server.policy = json.dumps(
        {"tagOwners": {"tag:wh-personal-bob": ["admin@"]}, "acls": [], "ssh": []}
    )
    http = httpx.AsyncClient(
        base_url=BASE, headers={"Authorization": "Bearer hs-api-key"},
        transport=httpx.MockTransport(server.handler),
    )
    await HeadscaleHttpClient(http, user="wh").ensure_tag("tag:wh-personal-bob")
    policy = json.loads(server.policy)
    assert policy["tagOwners"]["tag:wh-personal-bob"] == ["admin@"]  # existing entry untouched
    assert len(policy["acls"]) == 2 and len(policy["ssh"]) == 1
    await http.aclose()


async def test_ensure_tag_adds_root_to_existing_ssh_rule_once(server: FakeHeadscale) -> None:
    tag = "tag:wh-personal-dome"
    other = {"action": "accept", "src": ["autogroup:member"], "dst": [tag], "users": ["dome"]}
    server.policy = json.dumps(
        {
            "tagOwners": {"tag:wh-orchestrator": ["wh@"], tag: ["wh@"]},
            "acls": [
                {"action": "accept", "src": ["tag:wh-orchestrator"], "dst": [f"{tag}:*"]},
                {"action": "accept", "src": [tag], "dst": ["tag:wh-orchestrator:12888"]},
            ],
            "ssh": [
                other,
                {
                    "action": "accept",
                    "src": ["tag:wh-orchestrator"],
                    "dst": [tag],
                    "users": ["autogroup:nonroot"],
                },
            ],
        }
    )
    http = httpx.AsyncClient(
        base_url=BASE, headers={"Authorization": "Bearer hs-api-key"},
        transport=httpx.MockTransport(server.handler),
    )
    client = HeadscaleHttpClient(http, user="wh")
    await client.ensure_tag(tag)
    policy = json.loads(server.policy)
    assert policy["ssh"] == [
        other,
        {
            "action": "accept",
            "src": ["tag:wh-orchestrator"],
            "dst": [tag],
            "users": ["autogroup:nonroot", "root"],
        },
    ]
    upgraded = server.policy
    await client.ensure_tag(tag)
    assert server.policy == upgraded
    assert len(server.puts()) == 1
    await http.aclose()


async def test_ensure_tag_on_empty_policy(server: FakeHeadscale, client: HeadscaleHttpClient) -> None:
    server.policy = ""
    await client.ensure_tag("tag:wh-ephemeral")
    policy = json.loads(server.policy)
    # Rules name tag:wh-orchestrator, which Headscale requires to be in tagOwners.
    assert policy["tagOwners"] == {"tag:wh-orchestrator": ["wh@"], "tag:wh-ephemeral": ["wh@"]}


async def test_ensure_tag_without_stored_policy(server: FakeHeadscale) -> None:
    # Headscale 0.28 database mode before the first `policy set` (grpcv1.go GetPolicy).
    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == "/api/v1/policy":
            server.requests.append(request)
            return httpx.Response(
                500, json={"code": 2, "message": "loading ACL from database: acl policy not found", "details": []}
            )
        return server.handler(request)

    http = httpx.AsyncClient(
        base_url=BASE, headers={"Authorization": "Bearer hs-api-key"}, transport=httpx.MockTransport(handler)
    )
    await HeadscaleHttpClient(http, user="wh").ensure_tag("tag:wh-ephemeral")
    assert set(json.loads(server.policy)["tagOwners"]) == {"tag:wh-orchestrator", "tag:wh-ephemeral"}
    await http.aclose()



async def test_create_preauth_key_request_shape(
    client: HeadscaleHttpClient, server: FakeHeadscale
) -> None:
    key = await client.create_preauth_key(
        tags=["tag:wh-ephemeral"], ephemeral=True, reusable=False, expires_in_seconds=900
    )
    assert key == "hs-preauth-1"
    (create,) = server.requests
    assert create.headers["authorization"] == "Bearer hs-api-key"
    # Tags-only key (no "user"): Headscale 0.28 makes the key's tags the node's owner.
    assert json.loads(create.content) == {
        "reusable": False,
        "ephemeral": True,
        "expiration": "2026-01-01T12:15:00Z",
        "aclTags": ["tag:wh-ephemeral"],
    }


async def test_delete_node_request(client: HeadscaleHttpClient, server: FakeHeadscale) -> None:
    await client.delete_node("42")
    assert [(r.method, r.url.path) for r in server.requests] == [("DELETE", "/api/v1/node/42")]
    with pytest.raises(ValueError):
        await client.delete_node("../user")


async def test_http_errors_surface_as_headscale_error(server: FakeHeadscale) -> None:
    http = httpx.AsyncClient(base_url=BASE, transport=httpx.MockTransport(server.handler))
    with pytest.raises(HeadscaleError, match="401"):
        await HeadscaleHttpClient(http, user="wh").ensure_tag("tag:wh-worker-x")
    await http.aclose()


async def test_untagged_preauth_key_is_refused(client: HeadscaleHttpClient, server: FakeHeadscale) -> None:
    with pytest.raises(ValueError, match="tag"):
        await client.create_preauth_key(tags=[], ephemeral=False, reusable=False, expires_in_seconds=60)
    assert server.requests == []


async def test_concurrent_ensure_tag_keeps_every_tag(server: FakeHeadscale) -> None:
    """R9: concurrent read-modify-writes are serialized, so no tag owner is lost."""
    import asyncio

    async def slow_handler(request: httpx.Request) -> httpx.Response:
        await asyncio.sleep(0.01)  # let the other caller interleave between GET and PUT
        return server.handler(request)

    http = httpx.AsyncClient(
        base_url=BASE, headers={"Authorization": "Bearer hs-api-key"}, transport=httpx.MockTransport(slow_handler)
    )
    client = HeadscaleHttpClient(http, user="wh")
    tags = [f"tag:wh-worker-g{i}" for i in range(5)]
    await asyncio.gather(*(client.ensure_tag(tag) for tag in tags))
    await http.aclose()
    owners = json.loads(server.policy)["tagOwners"]
    assert set(tags) <= set(owners)


async def test_transport_errors_surface_as_headscale_error() -> None:
    def refuse(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused", request=request)

    http = httpx.AsyncClient(base_url=BASE, transport=httpx.MockTransport(refuse))
    with pytest.raises(HeadscaleError, match="connection refused"):
        await HeadscaleHttpClient(http, user="wh").ensure_tag("tag:wh-worker-x")
    await http.aclose()
