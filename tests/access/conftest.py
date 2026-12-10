from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest
from mcp.types import CallToolResult, Tool, ToolAnnotations

from mcp_gateway.config import AuthProfile, GatewayConfig, ServerConfig
from mcp_gateway.service import Gateway


@pytest.fixture
def service(pg_database, tmp_path, monkeypatch):
    contacted, invoked = [], []
    tools = [
        Tool(
            name="read",
            inputSchema={"type": "object"},
            annotations=ToolAnnotations(readOnlyHint=True),
        ),
        Tool(
            name="write",
            inputSchema={"type": "object"},
            annotations=ToolAnnotations(readOnlyHint=False),
        ),
    ]

    @asynccontextmanager
    async def connector(server, profile, owner):
        contacted.append((server.id, owner))

        async def call_tool(name, arguments):
            invoked.append((server.id, owner, name))
            return CallToolResult(content=[], structuredContent={"owner": owner})

        async def list_tools(cursor=None):
            return SimpleNamespace(tools=tools, nextCursor=None)

        yield SimpleNamespace(list_tools=list_tools, call_tool=call_tool)

    cfg = GatewayConfig(
        auth_profiles={"personal": AuthProfile(mode="per_user_token", connection_key="test")},
        servers=tuple(
            ServerConfig(
                id=name,
                endpoint=f"https://{name}.test/mcp",
                auth_profile="personal",
                allowed_users=("legacy-user",),
                trust_read_only_annotations=True,
                skill_manifest_sha256="0" * 64,
                enabled=name != "disabled",
            )
            for name in ["jira", "private", "disabled"]
        ),
    )
    from cryptography.fernet import Fernet

    from mcp_gateway.connections import binding, configured_store

    key = tmp_path / "key"
    key.write_bytes(Fernet.generate_key())
    monkeypatch.setenv("GATEWAY_CONNECTION_KEY_FILE", str(key))
    store = configured_store()
    for owner in ("alice", "bob"):
        for server in cfg.servers:
            store.put(owner, binding(cfg.auth_profiles["personal"], server.endpoint), "test-token")
    return Gateway(cfg, connector=connector), contacted, invoked
