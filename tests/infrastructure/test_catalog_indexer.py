import asyncio
import threading
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from mcp.types import Tool

from mcp_gateway.config import GatewayConfig, ServerConfig
from mcp_gateway.service import Gateway
from mcp_gateway.tools import indexer
from mcp_gateway.tools.loader import MAX_CATALOG_BYTES, ToolCatalogLoader
from mcp_gateway.tools.search import SearchCatalog
from mcp_gateway.upstream import GatewayError


async def test_total_catalog_budget_stops_pagination_before_validation_or_indexing(monkeypatch):
    # Каждая из 16 страниц допустима для HTTP, но вместе превышают бюджет каталога.
    description = " ".join(f"word{i:06d}" for i in range(170000))
    tools = [Tool(name=f"read_{i}", description=description, inputSchema={}) for i in range(16)]
    assert len(tools[0].model_dump_json().encode()) < 2_000_000
    session = SimpleNamespace(
        list_tools=AsyncMock(
            side_effect=[
                SimpleNamespace(tools=[tool], nextCursor=str(i + 1) if i < 15 else None)
                for i, tool in enumerate(tools)
            ]
        )
    )
    validate = AsyncMock()
    build = AsyncMock()
    monkeypatch.setattr("mcp_gateway.tools.loader.validate_schemas", validate)
    monkeypatch.setattr("mcp_gateway.service.build_catalog", build)
    server = ServerConfig(id="test", endpoint="https://test.invalid/mcp")
    g = Gateway(GatewayConfig(servers=(server,)))
    key = await g._catalog_key(server, "alice")
    with pytest.raises(GatewayError, match="^tool_catalog_too_large$"):
        await g._load_catalog(server, "alice", session, key)
    assert session.list_tools.await_count == 2
    validate.assert_not_awaited()
    build.assert_not_awaited()
    assert not g.search_cache.entries


@pytest.mark.parametrize("extra_bytes", [0, 1])
async def test_catalog_budget_boundary(extra_bytes):
    tool = Tool(name="read", inputSchema={}, description="")
    empty_size = len(tool.model_dump_json(exclude_none=True).encode())
    tool.description = "x" * (MAX_CATALOG_BYTES - empty_size + extra_bytes)
    session = SimpleNamespace(
        list_tools=AsyncMock(return_value=SimpleNamespace(tools=[tool], nextCursor=None))
    )
    if extra_bytes:
        with pytest.raises(GatewayError, match="tool_catalog_too_large"):
            await ToolCatalogLoader().load(session)
    else:
        assert await ToolCatalogLoader().load(session) == [tool]


async def test_gateway_indexing_does_not_block_event_loop(monkeypatch):
    loop = asyncio.get_running_loop()
    entered = asyncio.Event()
    release = threading.Event()
    original = SearchCatalog.build
    tools = [Tool(name="read", inputSchema={}, description="Read records")]

    def slow_build(*args):
        loop.call_soon_threadsafe(entered.set)
        assert release.wait(2), "indexing blocked the event loop"
        return original(*args)

    monkeypatch.setattr(SearchCatalog, "build", slow_build)
    server = ServerConfig(id="test", endpoint="https://test.invalid/mcp")
    g = Gateway(GatewayConfig(servers=(server,)))
    g.tool_loader.load = AsyncMock(return_value=tools)
    key = await g._catalog_key(server, "alice")
    task = asyncio.create_task(g._load_catalog(server, "alice", None, key))
    try:
        await asyncio.wait_for(entered.wait(), 1)
        # Event loop должен успеть открыть gate, пока индекс ещё строится.
        assert not task.done()
        release.set()
        snapshot = await task
        assert snapshot.tools[0].name == "read"
    finally:
        release.set()
        await asyncio.gather(task, return_exceptions=True)


async def test_cancelled_indexing_keeps_worker_slot_until_thread_finishes(monkeypatch):
    monkeypatch.setattr(indexer, "MAX_INDEX_WORKERS", 1)
    loop = asyncio.get_running_loop()
    entered = asyncio.Event()
    release = threading.Event()
    calls = []
    original = SearchCatalog.build

    def build(*args):
        calls.append(args[0])
        if len(calls) == 1:
            loop.call_soon_threadsafe(entered.set)
            assert release.wait(2)
        return original(*args)

    monkeypatch.setattr(SearchCatalog, "build", build)
    first = asyncio.create_task(indexer.build_catalog("first", []))
    second = None
    try:
        await asyncio.wait_for(entered.wait(), 1)
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        second = asyncio.create_task(indexer.build_catalog("second", []))
        await asyncio.sleep(0.02)
        assert not second.done()
        assert calls == ["first"]
        release.set()
        assert (await second).server_id == "second"
        assert calls == ["first", "second"]
    finally:
        release.set()
        await asyncio.gather(first, *([second] if second else []), return_exceptions=True)
