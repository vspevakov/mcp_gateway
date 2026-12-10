"""Долгий инструмент не ограничивается discovery timeout, но отмена освобождает ресурсы."""

import asyncio
from contextlib import asynccontextmanager, suppress
from types import SimpleNamespace

import pytest
from mcp.server.fastmcp import Context, FastMCP
from mcp.types import CallToolResult, Tool, ToolAnnotations
from pydantic import ValidationError

from mcp_gateway import access_repository as access
from mcp_gateway.config import AuthProfile, GatewayConfig, ServerConfig
from mcp_gateway.service import Gateway
from mcp_gateway.upstream import connect
from tests.helpers.bash_boundary import boundary as boundary  # noqa: PLC0414 -- фикстура pytest
from tests.helpers.bash_boundary import found, rpc
from tests.helpers.gateway import serve


async def prepared(pg_database, *, invoke_timeout=None):
    entered = asyncio.Event()
    finish = asyncio.Event()
    state = SimpleNamespace(entered=entered, finish=finish, closed=0, calls=0)
    tool = Tool(name="long_read", inputSchema={}, annotations=ToolAnnotations(readOnlyHint=True))

    @asynccontextmanager
    async def connector(server, profile, owner):
        class Session:
            async def list_tools(self, cursor=None):
                return SimpleNamespace(tools=[tool], nextCursor=None)

            async def call_tool(self, name, arguments):
                state.calls += 1
                entered.set()
                await finish.wait()
                return CallToolResult(content=[])

        try:
            yield Session()
        finally:
            state.closed += 1

    server = ServerConfig(
        id="long",
        endpoint="https://long.test/mcp",
        trust_read_only_annotations=True,
        timeout_seconds=0.1,
        invoke_timeout_seconds=invoke_timeout,
    )
    gateway = Gateway(
        GatewayConfig(servers=(server,)), connector=connector, max_concurrent_connections=1
    )
    access.grant_access("alice", "long", "admin")
    found = await gateway.search("alice", "*", 10)
    view = found["tools"][0]
    state.gateway = gateway
    state.arguments = ("alice", view["name"], {}, view["schema_hash"], found["config_digest"])
    return state


async def test_invoke_has_no_discovery_execution_deadline(pg_database):
    state = await prepared(pg_database)
    call = asyncio.create_task(state.gateway.invoke(*state.arguments))
    try:
        await asyncio.wait_for(state.entered.wait(), 2)
        await asyncio.sleep(0.25)  # Больше прежнего общего лимита server.timeout_seconds.
        assert not call.done()
        state.finish.set()
        result = await asyncio.wait_for(call, 2)
        assert result["server"] == "long"
    finally:
        state.finish.set()
        if not call.done():
            call.cancel()
        await asyncio.gather(call, return_exceptions=True)


async def test_operator_can_explicitly_bound_tool_execution(pg_database):
    state = await prepared(pg_database, invoke_timeout=0.1)
    with pytest.raises(TimeoutError):
        await state.gateway.invoke(*state.arguments)
    assert state.calls == 1
    await asyncio.wait_for(state.gateway.connections.acquire(), 0.5)
    state.gateway.connections.release()


async def test_cancel_long_call_closes_session_and_releases_connection(pg_database):
    state = await prepared(pg_database)
    before = state.closed
    call = asyncio.create_task(state.gateway.invoke(*state.arguments))
    await asyncio.wait_for(state.entered.wait(), 2)
    call.cancel()
    with pytest.raises(asyncio.CancelledError):
        await call
    assert state.closed == before + 1
    await asyncio.wait_for(state.gateway.connections.acquire(), 0.5)
    state.gateway.connections.release()
    # После отмены этим же единственным слотом можно снова пользоваться.
    state.finish.set()
    assert (await state.gateway.invoke(*state.arguments))["server"] == "long"


async def test_real_sdk_and_http_transport_wait_beyond_setup_timeout():
    mcp = FastMCP("slow", stateless_http=True, json_response=True)

    @mcp.tool(annotations=ToolAnnotations(readOnlyHint=True))
    async def long_read() -> str:
        await asyncio.sleep(0.4)
        return "finished"

    async with serve(mcp.streamable_http_app()) as url:
        server = ServerConfig(
            id="long", endpoint=url + "/mcp", allow_http=True, timeout_seconds=0.15
        )
        async with connect(server, AuthProfile(), "alice") as session:
            assert session._session_read_timeout_seconds is None
            session.set_tool_output_schema("long_read", None)
            result = await asyncio.wait_for(session.call_tool("long_read", {}), 2)
            assert not result.isError
            assert result.content[0].text == "finished"


@pytest.mark.parametrize("value", [0, -1, float("inf"), float("nan")])
def test_invalid_explicit_execution_deadline_rejected(value):
    with pytest.raises(ValidationError):
        ServerConfig(id="long", endpoint="https://long.test/mcp", invoke_timeout_seconds=value)


def test_hour_long_deadline_is_supported_and_default_is_unlimited():
    assert ServerConfig(id="long", endpoint="https://long.test/mcp").invoke_timeout_seconds is None
    assert (
        ServerConfig(
            id="long", endpoint="https://long.test/mcp", invoke_timeout_seconds=7200
        ).invoke_timeout_seconds
        == 7200
    )


async def test_http_disconnect_cancels_upstream_and_releases_slot(boundary):
    args = await found(boundary)
    entered = asyncio.Event()
    stopped = asyncio.Event()
    release = asyncio.Event()

    @asynccontextmanager
    async def slow_connector(server, profile, owner):
        class Session:
            async def call_tool(self, name, arguments):
                entered.set()
                try:
                    await release.wait()
                    return CallToolResult(content=[])
                finally:
                    stopped.set()

        yield Session()

    boundary.gateway.connector = slow_connector
    boundary.gateway.connections = asyncio.Semaphore(1)
    task = asyncio.create_task(rpc(boundary, "invoke_tool", args))
    try:
        await asyncio.wait_for(entered.wait(), 3)
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task
        try:
            await asyncio.wait_for(stopped.wait(), 2)
            cancelled = True
        except TimeoutError:
            cancelled = False
    finally:
        release.set()
        await asyncio.wait_for(stopped.wait(), 3)
    assert cancelled, "HTTP client disconnected but upstream call continued until external release"
    await asyncio.wait_for(boundary.gateway.connections.acquire(), 1)
    boundary.gateway.connections.release()


def test_64_servers_fit_config_and_signed_selection():
    from mcp_gateway.selection import CapabilitySelection

    servers = [
        ServerConfig(id=f"server{i}", endpoint=f"https://mcp{i}.test/mcp") for i in range(64)
    ]
    assert len(GatewayConfig(servers=servers).servers) == 64
    assert len(CapabilitySelection(disabled_servers=[s.id for s in servers]).disabled_servers) == 64
    with pytest.raises(ValidationError):
        CapabilitySelection(disabled_servers=[s.id for s in servers] + ["extra"])


async def test_real_sdk_sse_progress_over_two_megabytes_reaches_result():
    mcp = FastMCP("progress", stateless_http=True, json_response=False)
    received = []

    @mcp.tool(annotations=ToolAnnotations(readOnlyHint=True))
    async def progress_read(ctx: Context) -> str:
        for i in range(220):
            await ctx.report_progress(i, 220, "x" * 10_000)
        return "finished"

    async def progress(value, total, message):
        received.append(value)

    async with serve(mcp.streamable_http_app()) as url:
        server = ServerConfig(id="progress", endpoint=url + "/mcp", allow_http=True)
        async with connect(server, AuthProfile(), "alice") as session:
            session.set_tool_output_schema("progress_read", None)
            result = await asyncio.wait_for(
                session.call_tool("progress_read", {}, progress_callback=progress), 10
            )
            assert not result.isError
            assert result.content[0].text == "finished"
            assert received == list(range(220))


async def test_cached_invoke_times_out_in_queue_without_dispatch(pg_database):
    state = await prepared(pg_database)
    async with state.gateway.connections:
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(2) as watchdog:
                await state.gateway.invoke(*state.arguments)
        assert not watchdog.expired()
        assert state.calls == 0
    state.finish.set()
    await state.gateway.invoke(*state.arguments)
    assert state.calls == 1
