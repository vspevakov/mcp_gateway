"""Проверка состояния Gateway."""

import asyncio

from starlette.responses import JSONResponse
from starlette.routing import Route

from gateway_common.database import async_connection
from gateway_common.errors import GatewayError


def routes(gateway):
    async def health(request):
        return JSONResponse(
            {
                "status": "ok",
                "config_digest": gateway.config.digest,
                "servers": sum(s.enabled for s in gateway.config.servers),
                "mode": "user-approved-writes"
                if any(s.enabled and s.approval_tools for s in gateway.config.servers)
                else "read-only-stateless",
            }
        )

    probe = None

    async def check_database():
        try:
            async with async_connection() as conn:
                await conn.execute("SELECT 1")
            return True
        except GatewayError:
            return False

    async def ready(request):
        # PostgreSQL cancellation may itself block. Bound HTTP waiting independently
        # and keep at most one live probe, even if the database stops responding.
        nonlocal probe
        if probe is None or probe.done():
            probe = asyncio.create_task(check_database())
        task = probe
        done, _ = await asyncio.wait({task}, timeout=2)
        if not done or not task.result():
            return JSONResponse({"status": "unavailable"}, status_code=503)
        return JSONResponse({"status": "ready"})

    return [Route("/healthz", health), Route("/readyz", ready)]
