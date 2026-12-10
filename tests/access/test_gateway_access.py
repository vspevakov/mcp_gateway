import asyncio
import json

import httpx
import pytest

from mcp_gateway import access_repository as access
from mcp_gateway.api import GatewaySettings, create_app
from mcp_gateway.selection import CapabilitySelection
from mcp_gateway.service import public_name
from mcp_gateway.upstream import GatewayError
from tests.helpers.auth import PUBLIC, headers


async def test_pg_grants_filter_search_before_contact_and_one_query(
    pg_database, service, monkeypatch
):
    gateway, contacted, _ = service
    assert (await gateway.search("legacy-user", "*", 10))["servers"] == []
    assert contacted == []
    access.grant_access("alice", "jira", "admin")
    access.grant_access("bob", "private", "admin")
    queries = []
    real = access.async_list_allowed_mcp

    def counted(owner):
        queries.append(owner)
        return real(owner)

    monkeypatch.setattr(access, "async_list_allowed_mcp", counted)
    alice, bob = await asyncio.gather(
        gateway.search("alice", "*", 10),
        gateway.search("bob", "*", 10),
    )
    assert sorted(queries) == ["alice", "alice", "bob", "bob"]
    assert [s["id"] for s in alice["servers"]] == ["jira"]
    assert [s["id"] for s in bob["servers"]] == ["private"]
    assert "private" not in json.dumps(alice)
    assert {tuple(c) for c in contacted} == {("jira", "alice"), ("private", "bob")}


async def test_read_rechecks_grant_after_search_and_never_contacts_denied_server(
    pg_database, service
):
    gateway, contacted, invoked = service
    access.grant_access("alice", "jira", "admin")
    result = await gateway.search("alice", "*", 10)
    tool = next(t for t in result["tools"] if t["invocable"])
    args = (tool["name"], {}, tool["schema_hash"], result["config_digest"])
    await gateway.invoke("alice", *args)
    assert invoked == [("jira", "alice", "read")]
    access.revoke_access("alice", "jira")
    contacted.clear()
    for owner in ("alice", "bob"):
        with pytest.raises(GatewayError, match="^tool_not_found$"):
            await gateway.invoke(owner, *args)
    hidden = await gateway.search("alice", "*", 10)
    assert hidden["tools"] == hidden["servers"] == hidden["unavailable_servers"] == []
    assert contacted == []


async def test_config_and_run_disable_still_restrict_pg_grants(pg_database, service):
    gateway, contacted, _ = service
    for server in ("jira", "disabled"):
        access.grant_access("alice", server, "admin")
    scoped = gateway.restricted(CapabilitySelection(disabled_servers=["jira"]))
    assert (await scoped.search("alice", "*", 10))["servers"] == []
    for server in ("jira", "disabled"):
        with pytest.raises(GatewayError, match="tool_not_found"):
            await scoped.invoke(
                "alice",
                public_name(server, "read"),
                {},
                "hash",
                gateway.catalog_digest(await gateway.visible_servers("alice")),
            )
    assert contacted == []


async def test_no_bypass_through_skills_details_or_connections(pg_database, service):
    gateway, contacted, _ = service
    assert (await gateway.search_skills("alice", "*", 10))["skills"] == []
    with pytest.raises(GatewayError, match="skill_not_found"):
        await gateway.load_skill(
            "alice",
            public_name("jira", "skill"),
            "1.0.0",
            "0" * 64,
            gateway.catalog_digest(await gateway.visible_servers("alice")),
        )
    app = create_app(GatewaySettings(gateway_core_public_key=PUBLIC), gateway=gateway)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app), base_url="http://localhost", headers=headers("alice")
    ) as client:
        assert (await client.get("/internal/connections")).json() == {"servers": []}
        for path in ["/internal/servers/jira", "/internal/servers/unknown"]:
            assert (await client.get(path)).status_code == 404
        for method in ("PUT", "DELETE"):
            response = await client.request(
                method, "/internal/connections/jira", json={"token": "candidate"}
            )
            assert response.status_code == 404
        access.grant_access("alice", "jira", "admin")
        assert (await client.get("/internal/servers/jira")).status_code == 200
        assert [s["id"] for s in (await client.get("/internal/connections")).json()["servers"]] == [
            "jira"
        ]
        access.revoke_access("alice", "jira")
        assert (await client.get("/internal/servers/jira")).status_code == 404
    assert contacted == [("jira", "alice")]


async def test_database_failure_blocks_discovery_and_calls(pg_database, service):
    import psycopg

    gateway, contacted, invoked = service
    access.grant_access("alice", "jira", "admin")
    found = await gateway.search("alice", "*", 10)
    contacted.clear()
    # Даже прогретый кеш не должен скрывать ошибку проверки прав в Pg.
    with psycopg.connect(pg_database) as db:
        db.execute("DROP TABLE mcp_access")
    for operation in (
        gateway.search("alice", "*", 10),
        gateway.search_skills("alice", "*", 10),
        gateway.invoke(
            "alice",
            public_name("jira", "read"),
            {},
            "hash",
            found["config_digest"],
        ),
    ):
        with pytest.raises(GatewayError, match="connection_store_unavailable"):
            await operation
    app = create_app(GatewaySettings(gateway_core_public_key=PUBLIC), gateway=gateway)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app), base_url="http://localhost", headers=headers("alice")
    ) as client:
        response = await client.get("/internal/connections")
        assert response.status_code == 503
        assert response.json() == {"error": "catalog_unavailable"}
    assert contacted == invoked == []


async def test_real_mcp_facade_uses_signed_owner_and_revoked_permissions(pg_database, service):
    from tests.helpers.gateway import app, client, serve

    gateway, contacted, invoked = service
    access.grant_access("alice", "jira", "admin")
    async with (
        serve(app(gateway)) as url,
        client(url, owner="alice") as alice,
        client(url, owner="bob") as bob,
    ):
        found = (await alice.call_tool("search_tools", {"query": "*"})).structuredContent
        read = next(t for t in found["tools"] if t["invocable"])
        arguments = {
            "name": read["name"],
            "arguments": {},
            "schema_hash": read["schema_hash"],
            "config_digest": found["config_digest"],
        }
        hidden = (await bob.call_tool("search_tools", {"query": "*"})).structuredContent
        assert hidden["tools"] == hidden["servers"] == []
        assert (await bob.call_tool("invoke_tool", arguments)).structuredContent == {
            "error": "tool_not_found"
        }
        assert (await alice.call_tool("invoke_tool", arguments)).structuredContent["result"][
            "structuredContent"
        ] == {"owner": "alice"}
        access.revoke_access("alice", "jira")
        before = list(contacted)
        assert (await alice.call_tool("invoke_tool", arguments)).structuredContent == {
            "error": "tool_not_found"
        }
        assert contacted == before
    assert invoked == [("jira", "alice", "read")]


async def test_user_catalog_hides_denied_disabled_and_private_configuration(service):
    from tests.helpers.gateway import serve

    gateway, contacted, _ = service
    access.grant_access("alice", "jira", "admin")
    access.grant_access("alice", "disabled", "admin")
    access.grant_access("bob", "private", "admin")
    cfg = GatewaySettings(gateway_core_public_key=PUBLIC)
    async with (
        serve(create_app(cfg, gateway=gateway)) as url,
        httpx.AsyncClient(base_url=url) as client,
    ):
        alice = await client.get("/internal/servers", headers=headers("alice"))
        assert alice.status_code == 200
        assert alice.headers["cache-control"] == "no-store"
        assert [s["id"] for s in alice.json()["items"]] == ["jira"]
        assert all(set(s) == {"id", "description", "enabled"} for s in alice.json()["items"])
        assert "private" not in alice.text and "endpoint" not in alice.text
        bob = await client.get("/internal/servers", headers=headers("bob"))
        assert [s["id"] for s in bob.json()["items"]] == ["private"]
        stranger = await client.get("/internal/servers", headers=headers("stranger"))
        assert stranger.json() == {"items": []}
        assert (await client.get("/internal/servers")).status_code == 401
        assert (
            await client.get(
                "/internal/servers",
                headers=headers(
                    "alice", aud="mcp-gateway-admin", permissions=["mcp:access:manage"]
                ),
            )
        ).status_code == 401
        selected = await client.get(
            "/internal/servers",
            headers=headers("alice", selection={"disabled_servers": ["jira"]}),
        )
        assert selected.json() == {"items": []}
        access.revoke_access("alice", "jira")
        assert (await client.get("/internal/servers", headers=headers("alice"))).json() == {
            "items": []
        }
    assert contacted == []
