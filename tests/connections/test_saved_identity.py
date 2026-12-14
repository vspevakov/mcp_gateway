"""GET /internal/connections must verify the saved identity, not just discover tools."""

import asyncio
from unittest.mock import AsyncMock, Mock

import httpx
import pytest
from mcp.server.fastmcp import Context, FastMCP
from mcp.types import ToolAnnotations
from starlette.applications import Starlette
from starlette.responses import JSONResponse
from starlette.routing import Route

from mcp_gateway import access_repository, connections
from mcp_gateway.config import AuthProfile, GatewayConfig, ServerConfig
from mcp_gateway.service import Gateway
from tests.helpers.auth import headers
from tests.helpers.gateway import app, serve

METHODS = [{"id": "pat", "title": "PAT", "fields": {"token": "required"}}]


def client_for(origin, profile, monkeypatch, **options):
    monkeypatch.setattr(
        access_repository, "async_list_allowed_mcp", AsyncMock(return_value=["jira"])
    )
    server = ServerConfig(
        id="jira",
        endpoint=origin + "/mcp",
        allow_http=True,
        trust_read_only_annotations=True,
        **options,
    )
    gateway = Gateway(GatewayConfig(auth_profiles={"public": profile}, servers=(server,)))
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app(gateway)), base_url="http://localhost"
    )


async def listing(client, owner="alice"):
    response = await client.get("/internal/connections", headers=headers(owner))
    assert response.status_code == 200
    assert response.headers["cache-control"] == "no-store"
    assert "private" not in response.text
    (entry,) = response.json()["servers"]
    assert "version" not in entry
    return entry


async def test_managed_jira_rechecks_real_identity(tmp_path, monkeypatch):
    secret = tmp_path / "secret"
    secret.write_text("private-service")
    profile = AuthProfile(mode="trusted_header", managed_connection=True, secret_file=secret)
    mcp = FastMCP("jira", stateless_http=True, json_response=True)
    versions = {"alice": "a" * 32, "bob": "b" * 32}
    calls = []
    rejected = False
    reconnect = False

    @mcp.custom_route("/mcp/connection", methods=["GET"])
    async def status(request):
        owner = request.headers["X-User-Id"]
        if owner not in versions:
            return JSONResponse({"connected": False, "methods": METHODS})
        # The old plugin still says connected even after Jira rejects its token.
        return JSONResponse(
            {"connected": True, "account": owner, "version": versions[owner], "methods": METHODS}
        )

    @mcp.tool(annotations=ToolAnnotations(readOnlyHint=True))
    async def jira_whoami(ctx: Context) -> dict:
        h = ctx.request_context.request.headers
        owner = h["X-User-Id"]
        assert h["X-MCP-Secret"] == "private-service"
        assert "X-MCP-Write-Secret" not in h
        version = h["X-MCP-Connection-Version"]
        calls.append((owner, version))
        if version == "a" * 32 and rejected:
            if reconnect:
                versions[owner] = "c" * 32
            return {"status": "error", "message": "Сохранённый токен Jira больше не действует."}
        return {"status": "ok", "username": owner, "email": "private@example.test"}

    async with (
        serve(mcp.streamable_http_app()) as origin,
        client_for(origin, profile, monkeypatch, connection_identity_tool="jira_whoami") as client,
    ):
        assert (await listing(client))["account"] == "alice"
        rejected = True
        expired = await listing(client)
        assert expired["connected"] is False
        assert expired["reauth_required"] is True
        assert expired["methods"] == METHODS
        assert "unavailable" not in expired and "account" not in expired
        assert (await listing(client, "bob"))["account"] == "bob"
        reconnect = True
        assert (await listing(client))["connected"] is True
        del versions["alice"]
        absent = await listing(client)
        assert not absent["connected"] and "reauth_required" not in absent
        assert calls == [
            ("alice", "a" * 32),
            ("alice", "a" * 32),
            ("bob", "b" * 32),
            ("alice", "a" * 32),
            ("alice", "c" * 32),
        ]


@pytest.mark.parametrize(
    "reply,expected",
    [
        ({"status": "needs_connection"}, "reauth_required"),
        ({"status": "error", "http_status": 401}, "reauth_required"),
        ({"error": "invalid_token"}, "reauth_required"),
        ({"status": "error", "http_status": 403}, "unavailable"),
        ({"status": "error", "http_status": 503}, "unavailable"),
        ({"status": "error", "message": "private"}, "unavailable"),
        ({}, "unavailable"),
    ],
)
async def test_personal_token_errors_keep_credentials(monkeypatch, reply, expected):
    profile = AuthProfile(mode="per_user_token", connection_key="jira")
    store = Mock()
    store.async_get = AsyncMock(return_value="private-token")
    monkeypatch.setattr(connections, "configured_store", lambda: store)
    mcp = FastMCP("personal", stateless_http=True, json_response=True)

    @mcp.tool(annotations=ToolAnnotations(readOnlyHint=True))
    async def whoami(ctx: Context) -> dict:
        assert ctx.request_context.request.headers["Authorization"] == "Bearer private-token"
        return reply

    async with (
        serve(mcp.streamable_http_app()) as origin,
        client_for(origin, profile, monkeypatch, connection_identity_tool="whoami") as client,
    ):
        status = await listing(client)
        assert status["connected"] is False
        assert status[expected] is True
        assert ("unavailable" in status) != ("reauth_required" in status)
        store.delete.assert_not_called()
        store.put.assert_not_called()


async def test_listing_probe_timeout_is_not_token_rejection(tmp_path, monkeypatch):
    secret = tmp_path / "secret"
    secret.write_text("test-secret")
    profile = AuthProfile(mode="trusted_header", managed_connection=True, secret_file=secret)
    status = {"connected": True, "version": "a" * 32, "account": "alice", "methods": METHODS}
    monkeypatch.setattr("mcp_gateway.upstream.managed_request", AsyncMock(return_value=status))

    mcp = FastMCP("test", stateless_http=True, json_response=True)

    @mcp.tool(annotations=ToolAnnotations(readOnlyHint=True))
    async def whoami() -> dict:
        await asyncio.sleep(0.6)
        return {"username": "alice"}

    async with (
        serve(mcp.streamable_http_app()) as origin,
        client_for(
            origin, profile, monkeypatch, timeout_seconds=0.2, connection_identity_tool="whoami"
        ) as client,
    ):
        entry = await asyncio.wait_for(listing(client), 2)
        assert not entry["connected"] and entry["unavailable"]
        assert "reauth_required" not in entry


@pytest.mark.parametrize("managed", [False, True])
async def test_http_401_depends_on_whose_secret_was_rejected(tmp_path, monkeypatch, managed):
    if managed:
        key = tmp_path / "key"
        key.write_text("private-service")
        profile = AuthProfile(mode="trusted_header", managed_connection=True, secret_file=key)
        info = {"connected": True, "account": "alice", "version": "a" * 32}
        monkeypatch.setattr("mcp_gateway.upstream.managed_request", AsyncMock(return_value=info))
    else:
        profile = AuthProfile(mode="per_user_token", connection_key="jira")
        store = Mock()
        store.async_get = AsyncMock(return_value="private-token")
        monkeypatch.setattr(connections, "configured_store", lambda: store)

    async def reject(request):
        return JSONResponse({"error": "private"}, 401)

    upstream = Starlette(routes=[Route("/mcp", reject, methods=["POST"])])
    async with (
        serve(upstream) as origin,
        client_for(origin, profile, monkeypatch, connection_identity_tool="whoami") as client,
    ):
        entry = await listing(client)
        assert not entry["connected"]
        assert bool(entry.get("unavailable")) is managed
        assert bool(entry.get("reauth_required")) is not managed


async def test_unconfigured_managed_server_does_not_invoke_tools(tmp_path, monkeypatch):
    key = tmp_path / "key"
    key.write_text("private-service")
    profile = AuthProfile(mode="trusted_header", managed_connection=True, secret_file=key)
    info = {"connected": True, "account": "alice", "version": "a" * 32}
    monkeypatch.setattr("mcp_gateway.upstream.managed_request", AsyncMock(return_value=info))
    connector = Mock(side_effect=AssertionError("unexpected identity probe"))
    monkeypatch.setattr("mcp_gateway.upstream.connect", connector)
    async with client_for("https://jira.invalid", profile, monkeypatch) as client:
        entry = await listing(client)
        assert entry["connected"] and entry["account"] == "alice"
        connector.assert_not_called()
