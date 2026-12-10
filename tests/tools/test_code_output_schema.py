"""Поиск сохраняет необязательные схемы результата для планирования кода, не расширяя права."""

from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from mcp.types import ListToolsResult, Tool, ToolAnnotations

from mcp_gateway.config import GatewayConfig, ServerConfig
from mcp_gateway.service import Gateway


async def test_search_and_description_preserve_output_contract():
    schema = {
        "type": "object",
        "properties": {"page_id": {"type": "string"}},
        "required": ["page_id"],
    }
    tool = Tool(
        name="read",
        inputSchema={"type": "object"},
        outputSchema=schema,
        annotations=ToolAnnotations(readOnlyHint=True),
    )
    session = SimpleNamespace(list_tools=AsyncMock(return_value=ListToolsResult(tools=[tool])))

    @asynccontextmanager
    async def connector(*args):
        yield session

    server = ServerConfig(
        id="test",
        endpoint="http://127.0.0.1:19999/mcp",
        allow_http=True,
        trust_read_only_annotations=True,
    )
    gateway = Gateway(GatewayConfig(servers=(server,)), connector=connector)
    result = await gateway.search("owner", "*", 10)
    view = result["tools"][0]
    assert view["outputSchema"] == schema
    assert view["schema_hash"] == Gateway.tool_view(server, tool)["schema_hash"]
    assert view["invocable"] is True
    view = Gateway.tool_view(
        server, tool.model_copy(update={"annotations": ToolAnnotations(readOnlyHint=False)})
    )
    assert view["requires_approval"] is False
    assert view["outputSchema"] == schema


def test_legacy_tools_do_not_gain_output_contract():
    server = ServerConfig(id="test", endpoint="http://127.0.0.1:19999/mcp", allow_http=True)
    assert "outputSchema" not in Gateway.tool_view(
        server, Tool(name="read", inputSchema={"type": "object"})
    )


@pytest.fixture(autouse=True)
def database_grants(pg_database):
    from mcp_gateway.access_repository import grant_access

    for server in ["test"]:
        grant_access("owner", server, "test-admin")
