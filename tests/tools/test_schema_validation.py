import asyncio
import hashlib
import json
import time
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock

import pytest
from mcp.types import CallToolResult, ListToolsResult, Tool, ToolAnnotations

from mcp_gateway import schema_validation
from mcp_gateway.config import GatewayConfig, ServerConfig
from mcp_gateway.schema_validation import validate_instance
from mcp_gateway.service import Gateway, public_name
from mcp_gateway.upstream import GatewayError, ValidatedClientSession

SLOW_SCHEMA = {"type": "object", "properties": {"value": {"pattern": "^(a+)+$"}}}
SLOW_INSTANCE = {"value": "a" * 32 + "!"}


@pytest.fixture
def workers(monkeypatch):
    processes = []
    original = asyncio.create_subprocess_exec

    async def spawn(*args, **kwargs):
        process = await original(*args, **kwargs)
        processes.append(process)
        return process

    monkeypatch.setattr(asyncio, "create_subprocess_exec", spawn)
    return processes


async def assert_responsive_and_bounded(operation, workers):
    task = asyncio.create_task(operation)
    started = time.monotonic()
    await asyncio.sleep(0.05)
    assert time.monotonic() - started < 0.5, "validation blocked the event loop"
    with pytest.raises(GatewayError, match="schema_validation_timeout"):
        await asyncio.wait_for(task, 6)
    assert workers
    assert all(process.returncode is not None for process in workers)


async def test_pathological_input_does_not_block_gateway_or_dispatch(monkeypatch, workers):
    monkeypatch.setattr(
        "mcp_gateway.access_repository.async_has_access", AsyncMock(return_value=True)
    )
    monkeypatch.setattr(
        "mcp_gateway.access_repository.async_list_allowed_mcp", AsyncMock(return_value=["test"])
    )
    tool = Tool(
        name="read", inputSchema=SLOW_SCHEMA, annotations=ToolAnnotations(readOnlyHint=True)
    )
    session = AsyncMock()
    session.list_tools.return_value = ListToolsResult(tools=[tool])

    @asynccontextmanager
    async def connector(*args):
        yield session

    server = ServerConfig(
        id="test", endpoint="https://test.invalid/mcp", trust_read_only_annotations=True
    )
    gateway = Gateway(GatewayConfig(servers=(server,)), connector=connector)
    await assert_responsive_and_bounded(
        gateway.invoke(
            "alice",
            public_name("test", "read"),
            SLOW_INSTANCE,
            hashlib.sha256(json.dumps(SLOW_SCHEMA, sort_keys=True).encode()).hexdigest(),
            gateway.catalog_digest(await gateway.visible_servers("alice")),
        ),
        workers,
    )
    session.call_tool.assert_not_awaited()


async def test_sdk_output_validation_is_also_isolated(workers):
    # Используем настоящий call_tool SDK: он должен вызвать безопасный override.
    session = ValidatedClientSession(None, None)
    session._tool_output_schemas["read"] = SLOW_SCHEMA
    session.send_request = AsyncMock(
        return_value=CallToolResult(content=[], structuredContent=SLOW_INSTANCE)
    )
    await assert_responsive_and_bounded(session.call_tool("read", {}), workers)


async def test_cancellation_reaps_validation_process(workers):
    task = asyncio.create_task(validate_instance(SLOW_SCHEMA, SLOW_INSTANCE))
    async with asyncio.timeout(2):
        while not workers:
            await asyncio.sleep(0.01)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert workers[0].returncode is not None


async def test_local_references_and_regular_patterns_still_work():
    schema = {
        "type": "object",
        "$defs": {"id": {"type": "string", "pattern": "^[a-z]+$"}},
        "properties": {"name": {"$ref": "#/$defs/id"}},
        "required": ["name"],
    }
    await validate_instance(schema, {"name": "alice"})
    with pytest.raises(GatewayError, match="^invalid_tool_arguments$"):
        await validate_instance(schema, {"name": "123"})


async def test_oversized_job_is_rejected_before_spawning(monkeypatch, workers):
    monkeypatch.setattr(schema_validation, "MAX_VALIDATION_BYTES", 100)
    with pytest.raises(GatewayError, match="schema_validation_too_large"):
        await validate_instance({"type": "string"}, "x" * 101)
    assert workers == []


def test_validator_lru_by_canonical_schema():
    from mcp_gateway.schema_worker import ValidatorCache

    cache = ValidatorCache(max_entries=2, max_bytes=100)
    first = cache.get({"type": "string", "minLength": 1})
    second = cache.get({"type": "number"})
    assert cache.get({"minLength": 1, "type": "string"}) is first
    cache.get({"type": "boolean"})
    assert cache.get({"type": "number"}) is not second
    cache.get({"description": "x" * 101})
    assert len(cache.entries) == 2 and cache.size <= 100
    with pytest.raises(ValueError, match="External references"):
        cache.get({"$ref": "https://example.test/schema"})


async def test_warm_worker_validates_every_input_and_output(workers):
    async with schema_validation.validation_workers():
        await validate_instance({"type": "string"}, "first")
        with pytest.raises(GatewayError, match="invalid_tool_result"):
            await validate_instance({"type": "string"}, 1, error_code="invalid_tool_result")
        await validate_instance({"type": "integer"}, 1)
        assert len(workers) == 1
        results = await asyncio.gather(*(validate_instance({"const": i}, i) for i in range(16)))
        assert len(results) == 16
        assert len(workers) <= schema_validation.MAX_VALIDATION_PROCESSES
    assert all(p.returncode is not None for p in workers)


async def test_timeout_replaces_warm_worker(workers, monkeypatch):
    async with schema_validation.validation_workers():
        await validate_instance(SLOW_SCHEMA, {"value": "a"})
        with monkeypatch.context() as short:
            short.setattr(schema_validation, "VALIDATION_TIMEOUT_SECONDS", 0.1)
            with pytest.raises(GatewayError, match="schema_validation_timeout"):
                await validate_instance(SLOW_SCHEMA, SLOW_INSTANCE)
        assert workers[0].returncode is not None
        await validate_instance(SLOW_SCHEMA, {"value": "a"})
        assert len(workers) == 2
