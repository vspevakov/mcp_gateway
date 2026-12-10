"""Non-disclosure at the discovery/invocation boundary, including concurrent revocation."""

from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from mcp.types import CallToolResult, Tool, ToolAnnotations

from mcp_gateway import access_repository as access
from mcp_gateway.config import GatewayConfig, ServerConfig
from mcp_gateway.service import Gateway
from mcp_gateway.upstream import GatewayError


@pytest.fixture
def boundary(monkeypatch):
    allowed = {"reader": {"visible", "hidden"}}
    calls = []
    revoke_on = set()
    monkeypatch.setattr(
        access,
        "async_list_allowed_mcp",
        AsyncMock(side_effect=lambda owner: sorted(allowed.get(owner, set()))),
    )
    monkeypatch.setattr(
        access,
        "async_has_access",
        AsyncMock(side_effect=lambda owner, server: server in allowed.get(owner, set())),
    )

    @asynccontextmanager
    async def connector(server, profile, owner):
        calls.append(server.id)

        async def list_tools(cursor=None):
            if "search" in revoke_on:
                allowed[owner].discard(server.id)
            return SimpleNamespace(
                tools=[
                    Tool(
                        name="read",
                        description="private marker " + server.id,
                        inputSchema={"type": "object"},
                        annotations=ToolAnnotations(readOnlyHint=True),
                    )
                ],
                nextCursor=None,
            )

        async def call_tool(name, arguments):
            if "invoke" in revoke_on:
                allowed[owner].discard(server.id)
            return CallToolResult(
                content=[], structuredContent={"secret": "must not escape after revoke"}
            )

        yield SimpleNamespace(list_tools=list_tools, call_tool=call_tool)

    return SimpleNamespace(allowed=allowed, calls=calls, connector=connector, revoke_on=revoke_on)


def gateway(boundary, *, hidden=None):
    servers = [
        ServerConfig(
            id="visible", endpoint="https://visible.test/mcp", trust_read_only_annotations=True
        )
    ]
    if hidden is not None:
        servers.append(
            ServerConfig(
                id="hidden",
                endpoint="https://hidden.test/mcp",
                description="confidential hidden description",
                enabled=hidden,
                skill_manifest_sha256="0" * 64,
            )
        )
    return Gateway(GatewayConfig(servers=tuple(servers)), connector=boundary.connector)


@pytest.mark.parametrize("query", ["*", "hidden", "confidential"])
async def test_disabled_absent_and_ungranted_have_identical_discovery(boundary, query):
    absent = gateway(boundary)
    disabled = gateway(boundary, hidden=False)
    expected = await absent.search("reader", query, 10)
    assert await disabled.search("reader", query, 10) == expected
    boundary.allowed["reader"].discard("hidden")
    ungranted = gateway(boundary, hidden=True)
    assert await ungranted.search("reader", query, 10) == expected
    assert await disabled.search_skills("reader", "*", 10) == await absent.search_skills(
        "reader", "*", 10
    )
    assert set(boundary.calls) <= {"visible"}


@pytest.mark.parametrize("revision", ["old-revision", "0" * 64])
async def test_guessing_hidden_name_does_not_reveal_status(boundary, revision):
    for g in [gateway(boundary), gateway(boundary, hidden=False)]:
        for name in ["hidden", "unknown"]:
            with pytest.raises(GatewayError, match="^tool_not_found$"):
                await g.invoke("reader", name + "__read", {}, "0" * 64, revision)
            with pytest.raises(GatewayError, match="^skill_not_found$"):
                await g.load_skill("reader", name + "__skill", "1.0.0", "0" * 64, revision)
            with pytest.raises(GatewayError, match="^server_not_found$"):
                await g.describe_server("reader", name)
    assert boundary.calls == []


async def test_revocation_during_discovery_hides_result_and_metadata(boundary):
    g = gateway(boundary)
    boundary.revoke_on.add("search")
    result = await g.search("reader", "*", 10)
    assert result["tools"] == result["servers"] == result["unavailable_servers"] == []
    assert result["search_scope"]["queried_servers"] == []
    assert result["config_digest"] == g.catalog_digest(())


async def test_revocation_during_invocation_suppresses_result(boundary):
    g = gateway(boundary)
    found = await g.search("reader", "*", 10)
    tool = found["tools"][0]
    boundary.revoke_on.add("invoke")
    with pytest.raises(GatewayError, match="^tool_not_found$"):
        await g.invoke("reader", tool["name"], {}, tool["schema_hash"], found["config_digest"])
