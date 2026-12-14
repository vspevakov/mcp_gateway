import json
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock

import httpx
import pytest
from cryptography.fernet import Fernet
from mcp.types import CallToolResult, ListToolsResult, TextContent, Tool, ToolAnnotations

from mcp_gateway.api import GatewaySettings, create_app
from mcp_gateway.config import AuthProfile, GatewayConfig, ServerConfig
from mcp_gateway.connections import ConnectionStore, binding, verify_connection
from mcp_gateway.service import Gateway
from mcp_gateway.upstream import GatewayError
from tests.helpers.auth import PUBLIC
from tests.helpers.auth import headers as core_headers


def fixture(**updates):
    server = ServerConfig(
        id="gitlab",
        endpoint="https://gitlab.test/mcp",
        auth_profile="gitlab",
        connection_identity_tool="whoami",
        trust_read_only_annotations=True,
    ).model_copy(update=updates)
    profile = AuthProfile(mode="per_user_token", connection_key="gitlab")
    gateway = Gateway(GatewayConfig(auth_profiles={"gitlab": profile}, servers=(server,)))
    tool = Tool(
        name="whoami",
        inputSchema={"type": "object"},
        annotations=ToolAnnotations(readOnlyHint=True),
    )
    session = AsyncMock()
    session.list_tools.return_value = ListToolsResult(tools=[tool])
    session.call_tool.return_value = CallToolResult(
        content=[], structuredContent={"username": "alice"}
    )
    return gateway, server, profile, tool, session


@pytest.mark.parametrize(
    "data",
    [
        None,
        {},
        [],
        {"username": " "},
        {"username": 1},
        {"username": "alice", "error": "secret"},
        {"username": "alice", "status": "error"},
        {"username": "alice", "status": "needs_connection"},
    ],
)
async def test_invalid_identity_rejected_without_response_leak(data):
    gateway, server, _, _, session = fixture()
    session.call_tool.return_value = CallToolResult(
        content=[TextContent(type="text", text=json.dumps(data))]
    )
    with pytest.raises(GatewayError, match="^invalid_credential$"):
        await verify_connection(gateway, session, server)


@pytest.mark.parametrize("text", [False, True])
async def test_identity_success_and_pagination(text):
    gateway, server, _, tool, session = fixture()
    session.list_tools.side_effect = [
        ListToolsResult(tools=[], nextCursor="page2"),
        ListToolsResult(tools=[tool]),
    ]
    if text:
        session.call_tool.return_value = CallToolResult(
            content=[TextContent(type="text", text='{"username":"alice"}')]
        )
    await verify_connection(gateway, session, server)
    session.list_tools.assert_any_await(cursor="page2")
    session.call_tool.assert_awaited_once_with("whoami", {})


@pytest.mark.parametrize(
    "mode", ["missing", "untrusted", "write", "approval", "no_annotation", "not_readonly"]
)
async def test_unsafe_probe_never_called(mode):
    updates = {"trust_read_only_annotations": False} if mode == "untrusted" else {}
    if mode == "write":
        updates["write_tools"] = ("whoami",)
    if mode == "approval":
        updates["approval_tools"] = ("whoami",)
    gateway, server, _, tool, session = fixture(**updates)
    if mode == "no_annotation":
        tool.annotations = None
    elif mode == "not_readonly":
        tool.annotations.readOnlyHint = False
    session.list_tools.return_value = ListToolsResult(tools=[] if mode == "missing" else [tool])
    with pytest.raises(GatewayError, match="identity_probe_unavailable"):
        await verify_connection(gateway, session, server)
    session.call_tool.assert_not_awaited()


async def test_mcp_error_even_with_username_rejected():
    gateway, server, _, _, session = fixture()
    session.call_tool.return_value.isError = True
    with pytest.raises(GatewayError, match="invalid_credential"):
        await verify_connection(gateway, session, server)


async def test_legacy_connection_does_not_call_tool():
    gateway, server, _, _, session = fixture(connection_identity_tool=None)
    await verify_connection(gateway, session, server)
    session.list_tools.assert_awaited_once_with()
    session.call_tool.assert_not_awaited()


async def test_failed_replacement_preserves_saved_key(tmp_path, monkeypatch, pg_database):
    from mcp_gateway.access_repository import grant_access

    grant_access("alice", "gitlab", "test-admin")
    gateway, server, profile, _, session = fixture()
    key = tmp_path / "key"
    key.write_bytes(Fernet.generate_key())
    monkeypatch.setenv("GATEWAY_CONNECTION_KEY_FILE", str(key))
    store = ConnectionStore(key)
    target = binding(profile, server.endpoint)
    store.put("alice", target, "old-key")

    @asynccontextmanager
    async def connect(server, candidate, owner):
        assert candidate.candidate_token.get_secret_value() == "candidate-key"
        assert owner == "alice"
        yield session

    monkeypatch.setattr("mcp_gateway.upstream.connect", connect)
    app = create_app(GatewaySettings(gateway_core_public_key=PUBLIC), gateway=gateway)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app), base_url="http://localhost"
    ) as client:
        session.call_tool.return_value = CallToolResult(
            content=[], structuredContent={"error": "candidate-key"}
        )
        response = await client.put(
            "/internal/connections/gitlab",
            headers=core_headers("alice"),
            json={"token": "candidate-key"},
        )
        assert response.status_code == 400
        assert response.json() == {"error": "invalid_credential"}
        assert store.get("alice", target) == "old-key"
        session.call_tool.return_value = CallToolResult(
            content=[], structuredContent={"username": "alice"}
        )
        response = await client.put(
            "/internal/connections/gitlab",
            headers=core_headers("alice"),
            json={"token": "candidate-key"},
        )
        assert response.status_code == 200
        assert store.get("alice", target) == "candidate-key"
