import asyncio
from unittest.mock import AsyncMock

import pytest

from mcp_gateway.schema_validation import validate_schemas
from mcp_gateway.tools.schema_checks import SchemaChecks
from mcp_gateway.upstream import GatewayError


async def test_repeated_schemas_and_catalogs_are_validated_once():
    checks = SchemaChecks()
    validate = AsyncMock(wraps=validate_schemas)
    first = {"type": "object", "properties": {"x": {"type": "string"}}}
    reordered = {"properties": {"x": {"type": "string"}}, "type": "object"}
    await checks.check([first, None] * 256, validate)
    await checks.check([reordered, first], validate)
    assert validate.await_count == 1
    assert len(validate.call_args.args[0]) == 1
    assert len(checks.valid) == 1


async def test_changed_or_unsafe_schema_is_not_accepted_from_cached_success():
    checks = SchemaChecks()
    validate = AsyncMock(wraps=validate_schemas)
    await checks.check([{"type": "string"}], validate)
    for _ in range(2):
        with pytest.raises(GatewayError, match="invalid_tool_schema"):
            await checks.check([{"$ref": "https://invalid.test/schema"}], validate)
    assert validate.await_count == 3
    assert len(checks.valid) == 1


async def test_concurrent_checks_share_only_successful_validation():
    checks = SchemaChecks()
    entered, release = asyncio.Event(), asyncio.Event()

    async def validate(schemas):
        entered.set()
        await release.wait()

    validator = AsyncMock(side_effect=validate)
    tasks = [asyncio.create_task(checks.check([{"type": "object"}], validator)) for _ in range(10)]
    await entered.wait()
    assert not checks.valid
    release.set()
    await asyncio.gather(*tasks)
    assert validator.await_count == 1
    assert not checks.locks


async def test_cancelled_check_does_not_grant_cached_success_to_waiter():
    checks = SchemaChecks()
    entered = asyncio.Event()
    calls = 0

    async def validate(schemas):
        nonlocal calls
        calls += 1
        if calls == 1:
            entered.set()
            await asyncio.Event().wait()

    first = asyncio.create_task(checks.check([{}], validate))
    await entered.wait()
    second = asyncio.create_task(checks.check([{}], validate))
    await asyncio.sleep(0)
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    await asyncio.wait_for(second, 1)
    assert calls == 2
    assert len(checks.valid) == 1
    assert not checks.locks


async def test_schema_fingerprints_have_bounded_lru_storage():
    checks = SchemaChecks(max_entries=1)
    validate = AsyncMock()
    for kind in ["string", "object", "string"]:
        await checks.check([{"type": kind}], validate)
    assert validate.await_count == 3
    assert len(checks.valid) == 1
