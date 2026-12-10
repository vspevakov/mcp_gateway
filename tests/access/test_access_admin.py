import asyncio

import httpx
import jwt
import psycopg
import pytest

from mcp_gateway import access_repository as access
from mcp_gateway.api import GatewaySettings, create_app
from mcp_gateway.config import GatewayConfig, ServerConfig
from mcp_gateway.service import Gateway
from tests.helpers.auth import PUBLIC, headers

BASE = "/internal/admin/servers/jira/access"


def admin_headers(owner="administrator", **overrides):
    return headers(
        owner,
        **{
            "aud": "mcp-gateway-admin",
            "permissions": ["mcp:access:manage"],
            **overrides,
        },
    )


@pytest.fixture
async def admin_client(pg_database):
    gateway = Gateway(
        GatewayConfig(
            servers=(
                ServerConfig(id="jira", endpoint="https://jira.test/mcp"),
                ServerConfig(id="disabled", endpoint="https://disabled.test/mcp", enabled=False),
            )
        )
    )
    application = create_app(GatewaySettings(gateway_core_public_key=PUBLIC), gateway=gateway)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(application),
        base_url="http://localhost",
        headers=admin_headers(),
    ) as client:
        yield client


async def test_grant_list_revoke_and_idempotency(admin_client, pg_database):
    assert (await admin_client.get(BASE)).json() == {"mcp_id": "jira", "user_ids": []}
    assert (await admin_client.head(BASE)).status_code == 200
    first = await admin_client.put(
        BASE + "/alice", headers={"X-User-Id": "forged-admin"}, json={"granted_by": "forged-admin"}
    )
    assert first.status_code == 200
    assert first.json() == {"mcp_id": "jira", "user_id": "alice", "allowed": True, "changed": True}
    assert first.headers["cache-control"] == "no-store"
    with psycopg.connect(pg_database) as db:
        original = db.execute("SELECT granted_by,granted_at FROM mcp_access").fetchone()
    assert original[0] == "administrator"
    assert not (
        await admin_client.put(BASE + "/alice", headers=admin_headers("other-admin"))
    ).json()["changed"]
    with psycopg.connect(pg_database) as db:
        assert db.execute("SELECT granted_by,granted_at FROM mcp_access").fetchone() == original
    assert (await admin_client.get(BASE)).json()["user_ids"] == ["alice"]
    revoked = await admin_client.delete(BASE + "/alice")
    assert revoked.json()["changed"] and not revoked.json()["allowed"]
    assert not (await admin_client.delete(BASE + "/alice")).json()["changed"]
    assert not access.has_access("alice", "jira")


@pytest.mark.parametrize(
    "claims,status",
    [
        ({"aud": "mcp-gateway"}, 401),
        ({"permissions": []}, 403),
        ({"permissions": ["admin"]}, 403),
        ({"permissions": [], "role": "admin", "is_admin": True}, 403),
        ({"permissions": "mcp:access:manage"}, 401),
        ({"permissions": None}, 401),
        ({"permissions": [True]}, 401),
        ({"aud": ["mcp-gateway", "mcp-gateway-admin"]}, 401),
        ({"exp": 1}, 401),
    ],
)
async def test_only_exact_signed_admin_authority_is_accepted(admin_client, claims, status):
    auth = admin_headers(**claims)
    auth.update(
        {"X-Admin": "true", "X-Permissions": "mcp:access:manage", "X-User-Id": "administrator"}
    )
    for method, path in (("GET", BASE), ("PUT", BASE + "/alice"), ("DELETE", BASE + "/alice")):
        response = await admin_client.request(method, path, headers=auth)
        assert response.status_code == status
    assert not access.has_access("alice", "jira")


async def test_forged_unsigned_and_missing_admin_token_rejected(admin_client):
    token = admin_headers()["Authorization"][7:]
    payload = jwt.decode(token, options={"verify_signature": False})
    for bad in (
        "",
        "Bearer invalid",
        "Bearer " + jwt.encode(payload, "", algorithm="none", headers={"kid": "core-v1"}),
    ):
        result = await admin_client.put(BASE + "/alice", headers={"Authorization": bad})
        assert result.status_code == 401
    assert not access.has_access("alice", "jira")


async def test_admin_token_is_not_accepted_as_agent_token(admin_client):
    assert (await admin_client.get("/internal/servers/jira")).status_code == 401
    assert (await admin_client.post("/mcp/", json={})).status_code == 401
    assert not access.has_access("administrator", "jira")


async def test_unknown_server_and_invalid_user_do_not_create_grants(admin_client):
    for method in ("GET", "PUT", "DELETE"):
        suffix = "" if method == "GET" else "/alice"
        response = await admin_client.request(
            method, "/internal/admin/servers/missing/access" + suffix
        )
        assert response.status_code == 404
    for user in ("%20", "a" * 201, "%00", "%D1%8F"):
        assert (await admin_client.put(BASE + "/" + user)).status_code == 400
    assert access.list_allowed_users("jira") == []
    assert (
        await admin_client.put("/internal/admin/servers/disabled/access/alice")
    ).status_code == 200
    assert (
        await admin_client.delete("/internal/admin/servers/disabled/access/alice")
    ).status_code == 200


async def test_database_failure_is_not_reported_as_success(admin_client, pg_database):
    with psycopg.connect(pg_database) as db:
        db.execute("DROP TABLE mcp_access")
    for method, path in (("GET", BASE), ("PUT", BASE + "/alice"), ("DELETE", BASE + "/alice")):
        response = await admin_client.request(method, path)
        assert response.status_code == 503
        assert response.json() == {"error": "access_store_unavailable"}


async def test_concurrent_grants_are_idempotent(admin_client):
    replies = await asyncio.gather(*(admin_client.put(BASE + "/alice") for _ in range(8)))
    assert all(r.status_code == 200 for r in replies)
    assert sum(r.json()["changed"] for r in replies) == 1
    assert access.list_allowed_users("jira") == ["alice"]


async def test_admin_api_controls_real_mcp_search_call_and_connections(service):
    from tests.helpers.gateway import app, client, serve

    gateway, contacted, invoked = service
    async with (
        serve(app(gateway)) as url,
        client(url, "alice") as alice,
        client(url, "bob") as bob,
        httpx.AsyncClient(base_url=url, headers=admin_headers(), trust_env=False) as admin,
    ):
        assert (await alice.call_tool("search_tools", {"query": "*"})).structuredContent[
            "tools"
        ] == []
        assert (await admin.put(BASE + "/alice")).status_code == 200
        found = (await alice.call_tool("search_tools", {"query": "*"})).structuredContent
        tool = next(t for t in found["tools"] if t["invocable"])
        args = {
            "name": tool["name"],
            "schema_hash": tool["schema_hash"],
            "arguments": {},
            "config_digest": found["config_digest"],
        }
        assert (await alice.call_tool("invoke_tool", args)).structuredContent["result"][
            "structuredContent"
        ] == {"owner": "alice"}
        assert (await bob.call_tool("invoke_tool", args)).structuredContent == {
            "error": "tool_not_found"
        }
        listing = await admin.get("/internal/connections", headers=headers("alice"))
        assert [s["id"] for s in listing.json()["servers"]] == ["jira"]
        # Управление правами не добавляет инструмент администрирования в каталог агента.
        names = {t.name for t in (await alice.list_tools()).tools}
        assert not any("admin" in name or "access" in name for name in names)
        assert (await admin.delete(BASE + "/alice")).status_code == 200
        before = list(contacted)
        assert (await alice.call_tool("search_tools", {"query": "*"})).structuredContent[
            "tools"
        ] == []
        assert (await alice.call_tool("invoke_tool", args)).structuredContent == {
            "error": "tool_not_found"
        }
        assert (await admin.get("/internal/connections", headers=headers("alice"))).json() == {
            "servers": []
        }
        assert contacted == before
        assert invoked == [("jira", "alice", "read")]


def test_admin_audience_cannot_equal_agent_audience():
    from mcp_gateway.core_auth import CoreAuth

    with pytest.raises(ValueError, match="Admin audience must differ"):
        CoreAuth(
            None,
            public_key=PUBLIC,
            key_id="core-v1",
            issuer="agent-core",
            audience="mcp-gateway",
            admin_audience="mcp-gateway",
        )


async def test_admin_catalog_includes_disabled_without_private_config(admin_client):
    response = await admin_client.get("/internal/admin/servers")
    assert response.status_code == 200
    assert response.headers["cache-control"] == "no-store"
    servers = response.json()["servers"]
    assert [s["id"] for s in servers] == ["jira", "disabled"]
    assert servers[1]["enabled"] is False
    assert all(set(s) == {"id", "description", "enabled"} for s in servers)
    denied = await admin_client.get("/internal/admin/servers", headers=headers("alice"))
    assert denied.status_code == 401
