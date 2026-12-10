"""Список доступных серверов и описание инструментов."""

from starlette.responses import JSONResponse
from starlette.routing import Route

from mcp_gateway.upstream import GatewayError


def routes(gateway):
    async def available_servers(request):
        try:
            servers = await gateway.restricted(request.state.core_selection).visible_servers(
                request.state.core_owner
            )
            return JSONResponse(
                {
                    "items": [
                        {"id": s.id, "description": s.description, "enabled": True} for s in servers
                    ]
                },
                headers={"Cache-Control": "no-store"},
            )
        except GatewayError:
            return JSONResponse({"error": "catalog_unavailable"}, status_code=503)

    async def server_details(request):
        try:
            offset = int(request.query_params.get("offset", "0"))
            limit = int(request.query_params.get("limit", "20"))
            if not 0 <= offset <= 256 or not 1 <= limit <= 20:
                raise ValueError
        except ValueError:
            return JSONResponse({"error": "invalid_pagination"}, status_code=400)
        try:
            data = await gateway.restricted(request.state.core_selection).describe_server(
                request.state.core_owner, request.path_params["server_id"], offset, limit
            )
            return JSONResponse(data, headers={"Cache-Control": "no-store"})
        except GatewayError as error:
            code = 404 if str(error) == "server_not_found" else 503
            return JSONResponse(
                {"error": "server_not_found" if code == 404 else "catalog_unavailable"},
                status_code=code,
            )

    return [
        Route("/internal/servers", available_servers, methods=["GET"]),
        Route("/internal/servers/{server_id}", server_details, methods=["GET"]),
    ]
