import asyncio
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, Mock

import httpx
import pytest
from mcp.types import ListToolsResult

from gateway_common.errors import GatewayError
from mcp_gateway.api import GatewaySettings, create_app
from mcp_gateway.config import AuthProfile, GatewayConfig, ServerConfig
from mcp_gateway.service import Gateway
from tests.helpers.auth import PUBLIC, headers


@pytest.fixture
async def connection_case(monkeypatch):
    profile = AuthProfile(mode="per_user_token", connection_key="jira")
    server = ServerConfig(id="jira", endpoint="https://jira.invalid/mcp", auth_profile="jira")
    gateway = Gateway(
        GatewayConfig(auth_profiles={"jira": profile}, servers=(server,)),
        max_concurrent_connections=1,
    )
    store = Mock()
    store.async_get = AsyncMock(return_value="saved-token")
    session = AsyncMock()
    session.list_tools.return_value = ListToolsResult(tools=[])
    contacts = []

    @asynccontextmanager
    async def connector(*args):
        contacts.append(args)
        yield session

    monkeypatch.setattr("mcp_gateway.connections.configured_store", lambda: store)
    monkeypatch.setattr("mcp_gateway.upstream.connect", connector)
    monkeypatch.setattr(
        "mcp_gateway.access_repository.async_has_access", AsyncMock(return_value=True)
    )
    monkeypatch.setattr(
        "mcp_gateway.access_repository.async_list_allowed_mcp", AsyncMock(return_value=["jira"])
    )
    app = create_app(GatewaySettings(gateway_core_public_key=PUBLIC), gateway=gateway)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app), base_url="http://localhost", headers=headers("alice")
    ) as client:
        yield client, gateway, store, contacts


@pytest.mark.parametrize(
    "error",
    [
        "user_authorization_required",
        "connection_store_unavailable",
        "credential_unavailable",
        "connections_not_configured",
    ],
)
async def test_listing_distinguishes_missing_token_from_store_failure(connection_case, error):
    client, _, store, _ = connection_case
    store.async_get.side_effect = GatewayError(error)
    result = await client.get("/internal/connections")
    assert result.status_code == 200
    entry = result.json()["servers"][0]
    assert entry["connected"] is False
    assert entry.get("unavailable", False) is (error != "user_authorization_required")
    assert error not in result.text


async def test_oversized_stream_stops_before_reading_remaining_body(connection_case):
    client, _, store, contacts = connection_case
    chunks_read = 0

    async def body():
        nonlocal chunks_read
        for _ in range(100):
            chunks_read += 1
            yield b"x" * 6000

    result = await client.put("/internal/connections/jira", content=body())
    assert result.status_code == 413
    assert chunks_read == 2
    assert contacts == []
    store.put.assert_not_called()


async def test_normal_chunked_credential_is_preserved(connection_case):
    client, _, store, contacts = connection_case

    async def body():
        yield b'{"token":'
        yield b'"candidate"}'

    result = await client.put("/internal/connections/jira", content=body())
    assert result.status_code == 200
    assert len(contacts) == 1
    assert store.put.call_args.args[2] == "candidate"


@pytest.mark.parametrize(
    "token", [{"x": 1}, ["value"], 42, True, None, "", "x\ny", "ю", "x" * 8193]
)
async def test_invalid_token_types_and_values_return_400(connection_case, token):
    client, _, store, contacts = connection_case
    result = await client.put("/internal/connections/jira", json={"token": token})
    assert result.status_code == 400
    assert result.json() == {"error": "invalid_credential"}
    assert contacts == []
    store.put.assert_not_called()


@pytest.mark.parametrize("body", [[], None, {}, {"token": "candidate", "owner": "bob"}])
async def test_invalid_credential_envelope_is_rejected(connection_case, body):
    client, _, store, contacts = connection_case
    result = await client.put("/internal/connections/jira", json=body)
    assert result.status_code == 400
    assert contacts == []
    store.put.assert_not_called()


async def test_connect_waits_for_shared_capacity(connection_case):
    client, gateway, store, contacts = connection_case
    async with gateway.connections:
        task = asyncio.create_task(
            client.put("/internal/connections/jira", json={"token": "candidate"})
        )
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(asyncio.shield(task), 0.05)
        assert contacts == []
        store.put.assert_not_called()
    assert (await asyncio.wait_for(task, 1)).status_code == 200
    assert len(contacts) == 1


async def test_connect_capacity_wait_has_deadline(connection_case):
    client, gateway, store, contacts = connection_case
    server = gateway.config.servers[0].model_copy(update={"timeout_seconds": 0.1})
    gateway.config = gateway.config.model_copy(update={"servers": (server,)})
    async with gateway.connections:
        result = await asyncio.wait_for(
            client.put("/internal/connections/jira", json={"token": "candidate"}), 1
        )
    assert result.status_code == 504
    assert contacts == []
    store.put.assert_not_called()


async def test_signed_disabled_server_applies_to_all_connection_routes(connection_case):
    client, _, store, contacts = connection_case
    restricted = headers("alice", selection={"disabled_servers": ["jira"]})
    assert (await client.get("/internal/connections", headers=restricted)).json() == {"servers": []}
    for method in ("PUT", "DELETE"):
        result = await client.request(
            method, "/internal/connections/jira", headers=restricted, json={"token": "candidate"}
        )
        assert result.status_code == 404
    assert contacts == []
    store.async_get.assert_not_called()
    store.put.assert_not_called()
    store.delete.assert_not_called()
    # Ограниченный запрос не меняет базовый Gateway для следующего пользователя/запуска.
    assert (await client.get("/internal/connections")).json()["servers"][0]["id"] == "jira"
