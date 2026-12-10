"""Настройки интерфейса задают неизменяемые ограничения, не выдают права и не инструктируют модель."""

from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from mcp_gateway.config import GatewayConfig, ServerConfig
from mcp_gateway.selection import CapabilitySelection
from mcp_gateway.service import Gateway
from mcp_gateway.upstream import GatewayError


async def test_disabled_service_is_never_contacted_and_cannot_be_invoked():
    calls = []

    @asynccontextmanager
    async def connector(server, _auth, _owner):
        calls.append(server.id)
        yield SimpleNamespace(
            list_tools=AsyncMock(return_value=SimpleNamespace(tools=[], nextCursor=None))
        )

    config = GatewayConfig(
        servers=tuple(
            ServerConfig(id=name, endpoint=f"https://{name}.test/mcp")
            for name in ["jira", "knowledge", "admin"]
        )
    )
    original = Gateway(config, connector=connector)
    scoped = original.restricted(CapabilitySelection(disabled_servers=["jira"]))
    result = await scoped.search("alice", "*", 10)
    assert calls == ["knowledge"]
    assert [s["id"] for s in result["servers"]] == ["knowledge"]
    assert await original.visible(config.servers[0], "alice")
    assert not await scoped.visible(config.servers[2], "alice")
    with pytest.raises(GatewayError, match="tool_not_found"):
        await scoped.invoke("alice", "jira__read_12345678", {}, "hash", "frozen")
    assert calls == ["knowledge"]
    assert scoped.connections is original.connections


async def test_disabled_skill_cannot_be_loaded_even_by_known_name():
    scoped = Gateway(GatewayConfig()).restricted(
        CapabilitySelection(disabled_skills=["jira__tasks_12345678"])
    )
    with pytest.raises(GatewayError, match="skill_not_found"):
        await scoped.load_skill("alice", "jira__tasks_12345678", "1.0.0", "hash", "config")


@pytest.fixture(autouse=True)
def database_grants(pg_database):
    from mcp_gateway.access_repository import grant_access

    for server in ["jira", "knowledge"]:
        grant_access("alice", server, "test-admin")
    for server in ["admin"]:
        grant_access("bob", server, "test-admin")
