from contextlib import asynccontextmanager
from unittest.mock import AsyncMock

import httpx
import pytest
from mcp.types import CallToolResult, ListToolsResult, Tool, ToolAnnotations
from pydantic import ValidationError

from mcp_gateway.access_repository import grant_access
from mcp_gateway.config import GatewayConfig, ServerConfig
from mcp_gateway.service import Gateway
from tests.helpers.auth import headers
from tests.helpers.gateway import app, client, serve


def test_operator_write_denylist_overrides_upstream_read_only_hint():
    server = GatewayConfig.model_validate(
        {
            "servers": [
                {
                    "id": "jira",
                    "endpoint": "https://jira-mcp.test/mcp",
                    "trust_read_only_annotations": True,
                    "write_tools": ["jira_create_issue"],
                }
            ]
        }
    ).servers[0]

    def tool(name):
        return Tool(
            name=name,
            inputSchema={"type": "object"},
            annotations=ToolAnnotations(readOnlyHint=True),
        )

    assert Gateway.can_invoke(server, tool("jira_get_issue"))
    assert not Gateway.can_invoke(server, tool("jira_create_issue"))


@pytest.mark.parametrize(
    "field,value",
    [
        ("allow_write_with_approval", True),
        ("write_gateway_secret_required", True),
        ("write_result_mode", "status"),
    ],
)
def test_approval_configuration_cannot_enable_writes(field, value):
    with pytest.raises(ValidationError):
        ServerConfig.model_validate(
            {"id": "test", "endpoint": "https://test.invalid/mcp", field: value}
        )


async def test_read_only_mcp_has_no_approval_or_dispatch_route(pg_database, monkeypatch):
    # Старое окружение не возвращает удалённые endpoints и не требует callback secret.
    monkeypatch.setenv("GATEWAY_CORE_API_URL", "https://core.invalid")
    monkeypatch.setenv("GATEWAY_CORE_CALLBACK_TOKEN_FILE", "/missing-callback-secret")
    grant_access("alice", "test", "admin")
    upstream = AsyncMock()
    upstream.list_tools.return_value = ListToolsResult(
        tools=[
            Tool(name="read", inputSchema={}, annotations=ToolAnnotations(readOnlyHint=True)),
            Tool(name="create", inputSchema={}, annotations=ToolAnnotations(readOnlyHint=True)),
            Tool(name="unknown", inputSchema={}),
        ]
    )
    upstream.call_tool.return_value = CallToolResult(content=[], structuredContent={"ok": True})

    @asynccontextmanager
    async def connector(*args):
        yield upstream

    gateway = Gateway(
        GatewayConfig(
            servers=(
                ServerConfig(
                    id="test",
                    endpoint="https://test.invalid/mcp",
                    trust_read_only_annotations=True,
                    write_tools=("create",),
                ),
            )
        ),
        connector=connector,
    )
    async with serve(app(gateway)) as url, client(url, "alice") as session:
        names = {tool.name for tool in (await session.list_tools()).tools}
        assert "invoke_tool" in names
        assert "prepare_tool" not in names
        assert (await session.call_tool("prepare_tool", {})).isError
        found = (await session.call_tool("search_tools", {"query": "*"})).structuredContent
        for tool in found["tools"]:
            assert tool["requires_approval"] is False
            result = await session.call_tool(
                "invoke_tool",
                {
                    "name": tool["name"],
                    "arguments": {},
                    "schema_hash": tool["schema_hash"],
                    "config_digest": found["config_digest"],
                },
            )
            if tool["invocable"]:
                assert result.structuredContent["result"]["structuredContent"] == {"ok": True}
            else:
                assert tool["blocked_reason"] == "write_execution_disabled"
                assert result.structuredContent == {"error": "write_execution_disabled"}
        upstream.call_tool.assert_awaited_once_with("read", {})
        async with httpx.AsyncClient(base_url=url, headers=headers("alice")) as http:
            response = await http.post(
                "/internal/operations/00000000-0000-0000-0000-000000000001/execute"
            )
            assert response.status_code == 404
