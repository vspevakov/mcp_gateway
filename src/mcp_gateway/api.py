"""MCP-фасад без состояния сессии: проверенный запрос Core и установленный сервером пользователь."""

import asyncio
from contextlib import asynccontextmanager

from starlette.applications import Starlette
from starlette.middleware import Middleware
from starlette.routing import Mount

from mcp_gateway.config import load_config
from mcp_gateway.core_auth import CoreAuth
from mcp_gateway.routers import http_routes
from mcp_gateway.routers.mcp.router import create_mcp
from mcp_gateway.service import Gateway
from mcp_gateway.settings import GatewaySettings


def create_app(cfg=None, *, gateway=None):
    cfg = cfg or GatewaySettings()
    public_key = (
        cfg.gateway_core_public_key_file.read_text()
        if cfg.gateway_core_public_key_file
        else cfg.gateway_core_public_key
    )
    CoreAuth.validate_key(public_key)
    gateway = gateway or Gateway(
        load_config(cfg.gateway_config_file),
        max_concurrent_connections=cfg.gateway_max_concurrent_connections,
        session_idle_seconds=cfg.gateway_session_idle_seconds,
        search_cache_ttl_seconds=cfg.gateway_search_cache_ttl_seconds,
        search_cache_max_entries=cfg.gateway_search_cache_max_entries,
        invoke_catalog_ttl_seconds=cfg.gateway_invoke_catalog_ttl_seconds,
        search_name_weight=cfg.gateway_search_name_weight,
        search_description_weight=cfg.gateway_search_description_weight,
    )

    mcp = create_mcp(cfg, gateway)
    mcp_app = mcp.streamable_http_app()

    @asynccontextmanager
    async def lifespan(app):
        from gateway_common.database import check_schema, close_async_pool, close_pool
        from mcp_gateway.approvals import monitor_approval_queue, monitor_orphans
        from mcp_gateway.schema_validation import validation_workers

        try:
            await asyncio.to_thread(check_schema)
            async with validation_workers(), mcp.session_manager.run():
                stop = asyncio.Event()
                monitor = asyncio.create_task(monitor_orphans(stop))
                queue = asyncio.create_task(monitor_approval_queue(gateway, stop))
                try:
                    yield
                finally:
                    stop.set()
                    gateway.approval_ready.set()
                    await asyncio.gather(monitor, queue)
                    workers = list(gateway.approval_tasks.values())
                    if workers:
                        _, pending = await asyncio.wait(workers, timeout=5)
                        for task in pending:
                            task.cancel()
                        await asyncio.gather(*workers, return_exceptions=True)
        finally:
            await gateway.sessions.close()
            await close_async_pool()
            await asyncio.to_thread(close_pool)

    return Starlette(
        routes=[*http_routes(gateway), Mount("/mcp", app=mcp_app)],
        lifespan=lifespan,
        middleware=[
            Middleware(
                CoreAuth,
                public_key=public_key,
                key_id=cfg.gateway_core_key_id,
                issuer=cfg.gateway_core_issuer,
                audience=cfg.gateway_core_audience,
                admin_audience=cfg.gateway_core_admin_audience,
            )
        ],
    )
