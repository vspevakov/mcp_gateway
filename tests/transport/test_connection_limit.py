import asyncio
from unittest.mock import patch

import pytest
from pydantic import ValidationError

from mcp_gateway.api import GatewaySettings, create_app
from mcp_gateway.config import GatewayConfig
from mcp_gateway.selection import CapabilitySelection
from mcp_gateway.service import Gateway
from tests.helpers.auth import PUBLIC


def test_environment_limit_reaches_gateway(monkeypatch):
    monkeypatch.setenv("GATEWAY_MAX_CONCURRENT_CONNECTIONS", "3")
    settings = GatewaySettings(gateway_core_public_key=PUBLIC)
    with (
        patch("mcp_gateway.api.load_config", return_value=GatewayConfig()),
        patch("mcp_gateway.api.Gateway", wraps=Gateway) as constructor,
    ):
        create_app(settings)
    assert constructor.call_args.kwargs["max_concurrent_connections"] == 3


@pytest.mark.parametrize("value", ["0", "-1", "abc", "1.5"])
def test_invalid_environment_limit_fails(monkeypatch, value):
    monkeypatch.setenv("GATEWAY_MAX_CONCURRENT_CONNECTIONS", value)
    with pytest.raises(ValidationError):
        GatewaySettings()


async def test_scoped_gateways_share_connection_capacity():
    gateway = Gateway(GatewayConfig(), max_concurrent_connections=1)
    scoped = gateway.restricted(CapabilitySelection())
    assert scoped.max_concurrent_connections == 1
    entered = asyncio.Event()

    async def acquire_scoped():
        async with scoped.connections:
            entered.set()

    async with gateway.connections:
        task = asyncio.create_task(acquire_scoped())
        await asyncio.sleep(0)
        assert not entered.is_set()
    await asyncio.wait_for(task, timeout=1)
    assert entered.is_set()


def test_dotenv_limit_reaches_gateway(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("GATEWAY_MAX_CONCURRENT_CONNECTIONS", raising=False)
    (tmp_path / ".env").write_text("GATEWAY_MAX_CONCURRENT_CONNECTIONS=7\n")
    settings = GatewaySettings(gateway_core_public_key=PUBLIC)
    with (
        patch("mcp_gateway.api.load_config", return_value=GatewayConfig()),
        patch("mcp_gateway.api.Gateway", wraps=Gateway) as constructor,
    ):
        create_app(settings)
    assert constructor.call_args.kwargs["max_concurrent_connections"] == 7
    monkeypatch.setenv("GATEWAY_MAX_CONCURRENT_CONNECTIONS", "5")
    assert GatewaySettings().gateway_max_concurrent_connections == 5


def test_dotenv_invalid_limit_and_missing_file(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("GATEWAY_MAX_CONCURRENT_CONNECTIONS", raising=False)
    assert GatewaySettings().gateway_max_concurrent_connections == 16
    (tmp_path / ".env").write_text("GATEWAY_MAX_CONCURRENT_CONNECTIONS=0\n")
    with pytest.raises(ValidationError):
        GatewaySettings()
