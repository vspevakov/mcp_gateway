import asyncio
from uuid import uuid4

import pytest
from mcp.server.fastmcp import Context, FastMCP
from mcp.types import ToolAnnotations
from starlette.responses import JSONResponse

from mcp_gateway.access_repository import grant_access
from mcp_gateway.approvals import execute, listing
from mcp_gateway.config import AuthProfile, GatewayConfig, ServerConfig
from mcp_gateway.service import Gateway
from mcp_gateway.upstream import GatewayError
from tests.helpers.gateway import serve


async def test_managed_status_counts_and_account_change(pg_database, tmp_path, monkeypatch):
    mcp = FastMCP("docs", stateless_http=True, json_response=True)
    version = "a"
    checks = []
    writes = []

    @mcp.custom_route("/mcp/connection", methods=["GET"])
    async def connection(request):
        checks.append(version)
        return JSONResponse({"connected": True, "account": version, "version": version * 32})

    @mcp.tool(annotations=ToolAnnotations(readOnlyHint=True))
    async def read() -> str:
        return "ok"

    @mcp.tool(annotations=ToolAnnotations(readOnlyHint=True))
    async def preview(ctx: Context, value: str) -> dict[str, dict[str, str]]:
        nonlocal version
        assert ctx.request_context.request.headers["X-MCP-Connection-Version"] == version * 32
        if value == "switch":
            version = "c"
        return {"arguments": {"value": value}}

    @mcp.tool(annotations=ToolAnnotations(readOnlyHint=False))
    async def publish(value: str) -> str:
        writes.append(value)
        return "ok"

    secret = tmp_path / "secret"
    secret.write_text("test-service-secret")
    profile = AuthProfile(mode="trusted_header", managed_connection=True, secret_file=secret)
    grant_access("alice", "docs", "admin")
    chat = str(uuid4())
    async with serve(mcp.streamable_http_app()) as url:
        server = ServerConfig(
            id="docs",
            endpoint=url + "/mcp",
            allow_http=True,
            trust_read_only_annotations=True,
            approval_tools=("publish",),
            approval_prepare={"publish": "preview"},
        )
        cfg = GatewayConfig(servers=(server,), auth_profiles={"public": profile})
        discovery = Gateway(cfg)
        try:
            found = await discovery.search("alice", "*", 5)
        finally:
            await discovery.sessions.close()
        g = Gateway(cfg)

        async def invoke(name, **args):
            tool = next(t for t in found["tools"] if t["name"].startswith("docs__" + name + "_"))
            return await g.invoke(
                "alice",
                name=tool["name"],
                schema_hash=tool["schema_hash"],
                config_digest=found["config_digest"],
                arguments=args,
                conversation=chat,
            )

        def count():
            n = len(checks)
            checks.clear()
            return n

        try:
            count()
            await invoke("read")
            cold = count()
            await invoke("read")
            warm = count()
            op = (await invoke("publish", value="one"))["approval_id"]
            prepare = count()
            await execute(g, "alice", chat, op, True)
            confirm = count()
            assert writes == ["one"]
            print(f"status GET: warm={warm}, cold={cold}, prepare={prepare}, confirm={confirm}")
            assert (warm, cold, prepare, confirm) == (2, 2, 2, 2)

            with pytest.raises(GatewayError, match="connection_changed_search_again"):
                await invoke("publish", value="switch")
            assert count() == 2
            assert not any(i["status"] == "pending" for i in listing("alice", chat)["items"])

            # Switch accounts AFTER session and catalog validation, before dispatch.
            op = (await invoke("publish", value="two"))["approval_id"]
            from mcp_gateway import service

            validate = service.validate_instance
            waiting, resume = asyncio.Event(), asyncio.Event()

            async def pause(*args):
                await validate(*args)
                waiting.set()
                await resume.wait()

            monkeypatch.setattr(service, "validate_instance", pause)
            async with asyncio.timeout(10), asyncio.TaskGroup() as tasks:
                tasks.create_task(execute(g, "alice", chat, op, True))
                await waiting.wait()
                version = "b"
                resume.set()
            card = listing("alice", chat, op, single=True)["items"][0]
            assert card["status"] == "failed"
            assert "connection_changed_search_again" in str(card["result"])
            assert writes == ["one"]
        finally:
            await g.sessions.close()
