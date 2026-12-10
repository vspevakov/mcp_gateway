"""Административные HTTP-ручки прав MCP; не публикуются как инструменты агента."""

import asyncio

from starlette.responses import JSONResponse
from starlette.routing import Route

from gateway_common.errors import GatewayError
from mcp_gateway import access_repository


def routes(gateway):
    async def servers(request):
        if not getattr(request.state, "core_access_admin", False):
            return JSONResponse({"error": "forbidden"}, status_code=403)
        # Полный каталог без адресов и секретов, независимо от личных прав администратора.
        return JSONResponse(
            {
                "servers": [
                    {"id": s.id, "description": s.description, "enabled": s.enabled}
                    for s in gateway.config.servers
                ]
            },
            headers={"Cache-Control": "no-store"},
        )

    async def access(request):
        # Полномочие выставляет только CoreAuth после проверки подписи и аудитории JWT.
        if not getattr(request.state, "core_access_admin", False):
            return JSONResponse({"error": "forbidden"}, status_code=403)
        server_id = request.path_params["server_id"]
        # Администратор может отзывать права и у отключённого сервера.
        if not any(server.id == server_id for server in gateway.config.servers):
            return JSONResponse({"error": "server_not_found"}, status_code=404)
        headers = {"Cache-Control": "no-store"}
        try:
            if request.method in {"GET", "HEAD"}:
                users = await asyncio.to_thread(access_repository.list_allowed_users, server_id)
                return JSONResponse({"mcp_id": server_id, "user_ids": users}, headers=headers)
            user_id = request.path_params["user_id"]
            if (
                not user_id.strip()
                or len(user_id) > 200
                or not user_id.isascii()
                or any(ord(c) < 32 or ord(c) == 127 for c in user_id)
            ):
                return JSONResponse({"error": "invalid_user_id"}, status_code=400)
            if request.method == "PUT":
                changed = await asyncio.to_thread(
                    access_repository.grant_access, user_id, server_id, request.state.core_owner
                )
            else:
                changed = await asyncio.to_thread(
                    access_repository.revoke_access, user_id, server_id
                )
            return JSONResponse(
                {
                    "mcp_id": server_id,
                    "user_id": user_id,
                    "allowed": request.method == "PUT",
                    "changed": changed,
                },
                headers=headers,
            )
        except GatewayError:
            return JSONResponse(
                {"error": "access_store_unavailable"}, status_code=503, headers=headers
            )

    return [
        Route("/internal/admin/servers", servers, methods=["GET"]),
        Route("/internal/admin/servers/{server_id}/access", access, methods=["GET"]),
        Route(
            "/internal/admin/servers/{server_id}/access/{user_id}",
            access,
            methods=["PUT", "DELETE"],
        ),
    ]
