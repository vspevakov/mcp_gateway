import asyncio
import json
import socket
from contextlib import asynccontextmanager
from typing import Any

import httpx
import uvicorn
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client
from mcp.server.fastmcp import Context, FastMCP
from mcp.types import ToolAnnotations

from mcp_gateway.api import GatewaySettings, create_app
from mcp_gateway.config import GatewayConfig
from tests.helpers.auth import PUBLIC
from tests.helpers.auth import headers as core_headers


@asynccontextmanager
async def serve(app):
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    sock.listen(128)
    port = sock.getsockname()[1]
    server = uvicorn.Server(uvicorn.Config(app, log_level="critical", lifespan="on"))
    task = asyncio.create_task(server.serve(sockets=[sock]))
    try:
        for _ in range(200):
            if server.started:
                break
            if task.done():
                await task
                raise RuntimeError("Test server failed to start")
            await asyncio.sleep(0.01)
        assert server.started
        yield f"http://127.0.0.1:{port}"
    finally:
        server.should_exit = True
        await asyncio.wait_for(task, 5)
        sock.close()


def upstream(label, calls):
    mcp = FastMCP(label, stateless_http=True, json_response=True)

    @mcp.tool(annotations=ToolAnnotations(readOnlyHint=True))
    async def whoami(ctx: Context) -> dict[str, Any]:
        """Read the authenticated user identity."""
        request = ctx.request_context.request
        assert request.headers["X-MCP-Secret"] == "upstream-test-secret"
        owner = request.headers["X-User-Id"]
        await asyncio.sleep(0.005)
        calls.append((label, owner, "read"))
        return {"service": label, "owner": owner}

    @mcp.tool(annotations=ToolAnnotations(readOnlyHint=False))
    async def change(value: str) -> dict[str, Any]:
        """Modify a record. Requires user approval."""
        calls.append((label, value, "write"))
        return {"changed": True}

    return mcp.streamable_http_app()


def config(endpoints, secret, **extra):
    return GatewayConfig.model_validate(
        {
            "version": 1,
            "auth_profiles": {"team": {"mode": "trusted_header", "secret_file": str(secret)}},
            "servers": [
                {
                    "id": name,
                    "endpoint": url + "/mcp",
                    "allow_http": True,
                    "auth_profile": "team",
                    "trust_read_only_annotations": True,
                    **extra,
                }
                for name, url in endpoints
            ],
        }
    )


@asynccontextmanager
async def client(url, owner="alice", token="core-test-token", extra_headers=None):
    async with (
        httpx.AsyncClient(
            headers=core_headers(
                owner, json.loads((extra_headers or {}).get("X-Assistant-Capabilities", "{}"))
            ),
            trust_env=False,
        ) as http,
        streamable_http_client(url + "/mcp/", http_client=http) as (read, write, _),
        ClientSession(read, write) as session,
    ):
        await session.initialize()
        yield session


def app(gateway):
    return create_app(GatewaySettings(gateway_core_public_key=PUBLIC), gateway=gateway)
