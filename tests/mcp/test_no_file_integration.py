from pathlib import Path

import httpx
import pytest
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client
from mcp.server.fastmcp import Context, FastMCP
from mcp.types import Tool, ToolAnnotations
from pydantic import ValidationError

from mcp_gateway.access_repository import grant_access
from mcp_gateway.config import AuthProfile, GatewayConfig, ServerConfig
from mcp_gateway.service import Gateway
from tests.helpers.auth import headers
from tests.helpers.gateway import app, serve


@pytest.mark.parametrize("field", ["accepts_chat_files", "creates_chat_files"])
def test_removed_file_config_is_rejected(field):
    with pytest.raises(ValidationError):
        ServerConfig.model_validate(
            {"id": "legacy", "endpoint": "https://legacy.test/mcp", field: True}
        )


def test_removed_document_auth_profile_is_rejected():
    with pytest.raises(ValidationError):
        AuthProfile(mode="development_documents")


def test_create_docx_has_no_special_permission():
    server = ServerConfig(id="external", endpoint="https://external.test/mcp")
    tool = Tool(name="create_docx", inputSchema={}, annotations=ToolAnnotations(readOnlyHint=False))
    assert not Gateway.can_invoke(server, tool)
    assert Gateway.tool_view(server, tool)["requires_approval"] is False


def test_catalog_has_no_documents():
    import importlib.util

    root = Path(__file__).resolve().parents[2]
    spec = importlib.util.spec_from_file_location(
        "compiler_no_files", root / "scripts/compile_catalog.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    catalog = module.compile_catalog(root / "catalog")
    assert {s["id"] for s in catalog["servers"]} == {"demo"}
    assert all(
        "accepts_chat_files" not in s and "creates_chat_files" not in s for s in catalog["servers"]
    )


async def test_old_file_claims_and_headers_are_not_forwarded(pg_database):
    peer = FastMCP("generic-service", stateless_http=True, json_response=True)
    received = []

    @peer.tool(annotations=ToolAnnotations(readOnlyHint=True))
    def inspect_headers(ctx: Context) -> dict:
        incoming = ctx.request_context.request.headers
        received.append(
            (incoming.get("X-Chat-File-Grant"), incoming.get("X-Chat-File-Create-Grant"))
        )
        return {"ok": True}

    grant_access("alice", "generic", "test-admin")
    async with serve(peer.streamable_http_app()) as origin:
        gateway = Gateway(
            GatewayConfig(
                servers=(
                    ServerConfig(
                        id="generic",
                        endpoint=origin + "/mcp",
                        allow_http=True,
                        trust_read_only_annotations=True,
                    ),
                )
            )
        )
        signed = headers(
            "alice", file_grant="old-file-secret", file_create_grant="old-create-secret"
        )
        signed.update(
            {
                "X-Chat-File-Grant": "forged-file-secret",
                "X-Chat-File-Create-Grant": "forged-create-secret",
            }
        )
        async with (
            serve(app(gateway)) as url,
            httpx.AsyncClient(headers=signed, trust_env=False) as http,
            streamable_http_client(url + "/mcp/", http_client=http) as (read, write, _),
            ClientSession(read, write) as session,
        ):
            await session.initialize()
            found = (await session.call_tool("search_tools", {"query": "*"})).structuredContent
            tool = found["tools"][0]
            result = await session.call_tool(
                "invoke_tool",
                {
                    "name": tool["name"],
                    "arguments": {},
                    "schema_hash": tool["schema_hash"],
                    "config_digest": found["config_digest"],
                },
            )
            assert "error" not in result.structuredContent
            assert received == [(None, None)]
