"""Ограниченная по времени проверка недоверенных схем вне event loop Gateway."""

import asyncio
import json
import sys
from contextlib import asynccontextmanager
from weakref import WeakValueDictionary

from gateway_common.errors import GatewayError

VALIDATION_TIMEOUT_SECONDS = 2
MAX_VALIDATION_BYTES = 8 * 1024 * 1024
MAX_VALIDATION_PROCESSES = 4
# Семафор живёт, пока есть активные проверки; закрытые event loop не удерживаются.
_limits = WeakValueDictionary()


_pools = {}


async def _stop(process):
    if process.returncode is None:
        try:
            process.kill()
        except ProcessLookupError:
            pass
    await process.wait()


@asynccontextmanager
async def validation_workers():
    """Share workers across apps on the same loop until the last app shuts down."""
    loop = asyncio.get_running_loop()
    users, idle = _pools.setdefault(loop, (set(), []))
    owner = object()
    users.add(owner)
    try:
        yield
    finally:
        users.remove(owner)
        if not users:
            del _pools[loop]
            await asyncio.gather(*(_stop(p) for p in idle))


async def _exchange(payload, loop):
    pool = _pools.get(loop)
    idle = pool[1] if pool else []
    while idle and idle[-1].returncode is not None:
        idle.pop()
    process = (
        idle.pop()
        if idle
        else await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "mcp_gateway.schema_worker",
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
        )
    )
    try:
        # Exclusive lease. JSON escapes embedded newlines inside strings.
        process.stdin.write(payload + b"\n")
        await process.stdin.drain()
        output = await process.stdout.readline()
        if output not in (b"ok\n", b"invalid\n"):
            raise GatewayError("schema_validation_unavailable")
        if pool and _pools.get(loop) is pool:
            idle.append(process)
            process = None
        return output == b"ok\n"
    finally:
        # Cancellation or a broken protocol must never leave a reply for the next caller.
        if process is not None:
            await _stop(process)


async def _validate(job, invalid_code):
    try:
        payload = json.dumps(job, ensure_ascii=False).encode()
    except (ValueError, TypeError, RecursionError):
        raise GatewayError(invalid_code) from None
    if len(payload) > MAX_VALIDATION_BYTES:
        raise GatewayError("schema_validation_too_large")
    loop = asyncio.get_running_loop()
    limit = _limits.setdefault(loop, asyncio.Semaphore(MAX_VALIDATION_PROCESSES))
    try:
        async with asyncio.timeout(VALIDATION_TIMEOUT_SECONDS), limit:
            if not await _exchange(payload, loop):
                raise GatewayError(invalid_code)
    except TimeoutError:
        raise GatewayError("schema_validation_timeout") from None
    except OSError:
        raise GatewayError("schema_validation_unavailable") from None


async def validate_schemas(schemas):
    await _validate({"schemas": schemas}, "invalid_tool_schema")


async def validate_tool_schema(schema):
    await validate_schemas([schema])


async def validate_instance(schema, instance, *, error_code="invalid_tool_arguments"):
    await _validate({"schemas": [schema], "instance": instance}, error_code)
