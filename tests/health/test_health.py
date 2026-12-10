import httpx
import pytest

from mcp_gateway.config import GatewayConfig, ServerConfig
from mcp_gateway.service import Gateway
from tests.helpers.gateway import app


async def test_health_is_public_and_internal_catalog_requires_auth():
    transport = httpx.ASGITransport(app=app(Gateway(GatewayConfig())))
    async with httpx.AsyncClient(transport=transport, base_url="http://localhost") as client:
        response = await client.get("/healthz")
        assert response.status_code == 200
        assert response.json()["status"] == "ok"
        assert (await client.get("/internal/servers")).status_code == 401


@pytest.mark.parametrize(
    ("enabled", "mode"),
    [(False, "read-only-stateless"), (True, "user-approved-writes")],
)
async def test_health_reports_approval_mode_for_enabled_servers(enabled, mode):
    jira = ServerConfig(
        id="jira",
        endpoint="https://jira.example/mcp",
        approval_tools=("create_issue",),
        enabled=enabled,
    )
    transport = httpx.ASGITransport(app=app(Gateway(GatewayConfig(servers=(jira,)))))
    async with httpx.AsyncClient(transport=transport, base_url="http://localhost") as client:
        assert (await client.get("/healthz")).json()["mode"] == mode


async def test_readiness_tracks_database(pg_database, monkeypatch):
    from gateway_common.database import close_async_pool

    transport = httpx.ASGITransport(app=app(Gateway(GatewayConfig())))
    async with httpx.AsyncClient(transport=transport, base_url="http://localhost") as client:
        assert (await client.get("/readyz")).status_code == 200
        await close_async_pool()
        monkeypatch.setenv("GATEWAY_DATABASE_URL", "host=127.0.0.1 port=1 dbname=missing")
        assert (await client.get("/readyz")).status_code == 503
        assert (await client.get("/healthz")).status_code == 200
        await close_async_pool()
        monkeypatch.setenv("GATEWAY_DATABASE_URL", pg_database)
        for _ in range(4):
            if (await client.get("/readyz")).status_code == 200:
                break
        else:
            raise AssertionError("database readiness did not recover")
