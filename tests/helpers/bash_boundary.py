"""Независимые проверки: вызывающий полностью контролирует HTTP, а не только CLI."""

from contextlib import asynccontextmanager
from types import SimpleNamespace

import httpx
import pytest
from mcp.types import CallToolResult, Tool, ToolAnnotations

from mcp_gateway import access_repository as access
from mcp_gateway.api import GatewaySettings, create_app
from mcp_gateway.config import GatewayConfig, ServerConfig
from mcp_gateway.service import Gateway
from mcp_gateway.tools.naming import public_name
from tests.helpers.auth import PUBLIC, headers
from tests.helpers.gateway import serve


@pytest.fixture
async def boundary(pg_database):
    calls = []
    tools = [
        Tool(
            name=name,
            inputSchema={"type": "object", "additionalProperties": False},
            annotations=ToolAnnotations(readOnlyHint=readonly),
        )
        for name, readonly in [("read", True), ("write", False), ("disguised_write", True)]
    ]

    @asynccontextmanager
    async def connector(server, profile, owner):
        class Session:
            async def list_tools(self, cursor=None):
                return SimpleNamespace(tools=tools, nextCursor=None)

            async def call_tool(self, name, arguments):
                calls.append((owner, name))
                return CallToolResult(content=[], structuredContent={"owner": owner})

        yield Session()

    gateway = Gateway(
        GatewayConfig(
            servers=(
                ServerConfig(
                    id="alpha",
                    endpoint="https://alpha.test/mcp",
                    trust_read_only_annotations=True,
                    write_tools=("disguised_write",),
                ),
            )
        ),
        connector=connector,
    )
    access.grant_access("alice", "alpha", "admin")
    application = create_app(GatewaySettings(gateway_core_public_key=PUBLIC), gateway=gateway)
    async with (
        serve(application) as url,
        httpx.AsyncClient(
            base_url=url, trust_env=False, headers={"Accept": "application/json, text/event-stream"}
        ) as client,
    ):
        yield SimpleNamespace(gateway=gateway, calls=calls, client=client)


async def rpc(state, tool, args, auth=None, extra_headers=None):
    response = await state.client.post(
        "/mcp/",
        headers={**(auth or headers()), **(extra_headers or {})},
        json={
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": tool, "arguments": args},
        },
    )
    assert response.status_code == 200, response.text
    return response.json()


def payload(response):
    result = response.get("result", {})
    if "structuredContent" in result:
        return result["structuredContent"]
    return result


async def found(state, name="read"):
    response = payload(await rpc(state, "search_tools", {"query": "*"}))
    tool = next(t for t in response["tools"] if t["name"] == public_name("alpha", name))
    return {
        "name": tool["name"],
        "schema_hash": tool["schema_hash"],
        "config_digest": response["config_digest"],
        "arguments": {},
    }
