import json
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from mcp.types import Tool, ToolAnnotations

from mcp_gateway.api import GatewaySettings, create_app
from mcp_gateway.config import GatewayConfig
from mcp_gateway.service import Gateway
from mcp_gateway.upstream import GatewayError
from tests.helpers.auth import PUBLIC
from tests.helpers.auth import headers as core_headers


@pytest.fixture
def gateway():
    config = GatewayConfig.model_validate(
        {
            "servers": [
                {
                    "id": "knowledge",
                    "endpoint": "https://private.example/mcp",
                    "description": "База знаний",
                    "allowed_users": ["alice"],
                    "trust_read_only_annotations": True,
                }
            ]
        }
    )
    tools = [
        Tool(
            name=f"tool_{i:03}",
            description=f"Описание {i}",
            inputSchema={"type": "object", "private": "schema"},
            annotations=ToolAnnotations(readOnlyHint=True),
        )
        for i in range(23)
    ]
    connection = SimpleNamespace(
        list_tools=AsyncMock(return_value=SimpleNamespace(tools=tools, nextCursor=None)),
        call_tool=AsyncMock(),
    )

    @asynccontextmanager
    async def connect(server, auth, owner):
        assert owner == "alice"
        yield connection

    return Gateway(config, connector=connect), connection


async def test_full_tool_catalog_pagination_is_metadata_only(gateway):
    service, session = gateway
    first = await service.describe_server("alice", "knowledge")
    second = await service.describe_server("alice", "knowledge", first["next_offset"])
    assert first["description"] == "База знаний"
    assert first["tool_count"] == 23 and len(first["tools"]) == 20
    assert len(second["tools"]) == 3 and second["next_offset"] is None
    assert len({t["name"] for t in first["tools"] + second["tools"]}) == 23
    assert not any(
        key in json.dumps(first)
        for key in ("inputSchema", "endpoint", "private.example", '"private"')
    )
    session.call_tool.assert_not_awaited()


async def test_hidden_and_unknown_servers_are_indistinguishable(gateway):
    service, session = gateway
    for owner, server in (("bob", "knowledge"), ("alice", "unknown")):
        with pytest.raises(GatewayError, match="^server_not_found$"):
            await service.describe_server(owner, server)
    session.list_tools.assert_not_awaited()


async def test_upstream_failure_does_not_leak_diagnostics(gateway):
    service, session = gateway
    session.list_tools.side_effect = GatewayError("credential_unavailable")
    result = await service.describe_server("alice", "knowledge")
    assert result["status"] == "unavailable" and result["tools"] == []
    assert "credential" not in json.dumps(result)


async def test_large_descriptions_produce_a_bounded_nonempty_page(gateway):
    service, session = gateway
    session.list_tools.return_value.tools = [
        Tool(name=f"tool_{i:03}", description="Ж" * 4000, inputSchema={"type": "object"})
        for i in range(20)
    ]
    result = await service.describe_server("alice", "knowledge")
    assert 0 < len(result["tools"]) < 20
    assert len(json.dumps(result, ensure_ascii=False).encode()) <= 65536
    assert result["next_offset"] == len(result["tools"])


async def test_gateway_http_details_auth_identity_and_pagination(gateway):
    service, _ = gateway
    app = create_app(GatewaySettings(gateway_core_public_key=PUBLIC), gateway=service)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app), base_url="http://gateway"
    ) as http:
        url = "/internal/servers/knowledge"
        assert (await http.get(url)).status_code == 401
        http.headers.update(core_headers("alice"))
        result = await http.get(url)
        assert result.status_code == 200 and result.json()["tool_count"] == 23
        assert result.headers["cache-control"] == "no-store"
        assert len((await http.get(url + "?offset=20")).json()["tools"]) == 3
        for query in ("offset=-1", "limit=100", "offset=257", "offset=bad"):
            assert (await http.get(url + "?" + query)).status_code == 400
        assert (await http.get(url, headers=core_headers("bob"))).status_code == 404


@pytest.fixture(autouse=True)
def database_grants(pg_database):
    from mcp_gateway.access_repository import grant_access

    for server in ["knowledge"]:
        grant_access("alice", server, "test-admin")
