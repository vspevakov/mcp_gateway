import asyncio
from contextlib import asynccontextmanager

import pytest

from mcp_gateway.service import Gateway
from mcp_gateway.session_pool import SessionPool
from mcp_gateway.upstream import approval_identity, headers_for
from tests.helpers.gateway import config, serve, upstream


async def test_http_sessions_isolate_owner_rotation_and_write(tmp_path):
    secret = tmp_path / "secret"
    secret.write_text("upstream-test-secret")
    async with serve(upstream("docs", [])) as url:
        g = Gateway(config([("docs", url)], secret, approval_secret_file=str(secret)))
        server = g.config.servers[0]
        profile = g.config.auth_profiles["team"]

        def session(owner="alice", **options):
            return g._session(server, profile, owner, **options)

        try:
            async with session() as first:
                await first.list_tools()
            async with session() as reused:
                assert reused is first
                async with session() as parallel:
                    assert parallel is not first
            async with session("bob") as other:
                assert other is not first
            digest = approval_identity(headers_for(profile, "alice"))
            async with session(approved_digest=digest) as writer:
                assert writer is not first
            async with session() as reader:
                assert reader is first and reader is not writer
            secret.write_text("rotated-test-secret")
            async with session() as rotated:
                assert rotated is not first
            secret.write_text("upstream-test-secret")
            async with session() as restored:
                assert restored is not first
        finally:
            await g.sessions.close()
        assert not g.sessions.entries


async def test_expiry_cancellation_and_eviction():
    pool = SessionPool(1, 0.05)
    closed = asyncio.Queue()

    @asynccontextmanager
    async def open_session():
        task = asyncio.current_task()
        try:
            yield task
        finally:
            assert asyncio.current_task() is task
            closed.put_nowait(task)

    key = ("alice", "docs", "config", "credential")
    async with pool.lease(key, open_session) as first:
        pass
    assert await asyncio.wait_for(closed.get(), 1) is first
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.01), pool.lease(key, open_session) as second:
            await asyncio.Event().wait()
    assert await asyncio.wait_for(closed.get(), 1) is second
    async with pool.lease(key, open_session) as third:
        pass
    async with pool.lease(("bob", *key[1:]), open_session):
        assert await asyncio.wait_for(closed.get(), 1) is third
    await pool.close()
    assert not pool.entries


async def test_stateful_session_closes_on_shutdown(tmp_path):
    from mcp.server.fastmcp import FastMCP

    secret = tmp_path / "secret"
    secret.write_text("fixture")
    app = FastMCP("docs", stateless_http=False, json_response=True).streamable_http_app()
    methods = []

    async def traced(scope, receive, send):
        if scope["type"] == "http":
            methods.append(scope["method"])
        await app(scope, receive, send)

    async with serve(traced) as url:
        g = Gateway(config([("docs", url)], secret))
        server, profile = g.config.servers[0], g.config.auth_profiles["team"]
        try:
            async with g._session(server, profile, "alice") as first:
                await first.list_tools()
            async with g._session(server, profile, "alice") as reused:
                assert first is reused
                await reused.list_tools()
        finally:
            await g.sessions.close()
        assert methods.count("DELETE") == 1


async def test_cancelled_http_call_discards_session(tmp_path):
    from mcp.server.fastmcp import FastMCP

    secret = tmp_path / "secret"
    secret.write_text("fixture")
    started = asyncio.Event()
    mcp = FastMCP("docs", stateless_http=True, json_response=True)

    @mcp.tool()
    async def slow() -> str:
        started.set()
        await asyncio.sleep(0.1)
        return "ok"

    async with serve(mcp.streamable_http_app()) as url:
        g = Gateway(config([("docs", url)], secret), max_concurrent_connections=1)
        server, profile = g.config.servers[0], g.config.auth_profiles["team"]
        try:
            async with g._session(server, profile, "alice") as first:
                await first.list_tools()

            async def call():
                async with g._session(server, profile, "alice") as reused:
                    assert reused is first
                    await reused.call_tool("slow", {})

            task = asyncio.create_task(call())
            await asyncio.wait_for(started.wait(), 3)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            async with asyncio.timeout(3), g._session(server, profile, "alice") as fresh:
                assert fresh is not first
                await fresh.list_tools()
        finally:
            await g.sessions.close()
