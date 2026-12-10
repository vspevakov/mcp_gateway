"""Просмотр карточек и решения пользователя."""

import asyncio
from uuid import UUID

from starlette.responses import JSONResponse
from starlette.routing import Route

from gateway_common.errors import GatewayError
from mcp_gateway.approvals import execute, reconcile, visible_listing


def routes(gateway):
    async def approvals(request):
        try:
            return await handle(request)
        except GatewayError:
            # Ledger/access store outage: answer like the other routers, not with a bare 500.
            return JSONResponse(
                {"error": "approval_unavailable"},
                status_code=503,
                headers={"Cache-Control": "no-store"},
            )

    async def handle(request):
        state = request.state
        if not state.core_conversation or not state.core_approval_ui:
            return JSONResponse({"error": "forbidden"}, status_code=403)
        scoped = gateway.restricted(state.core_selection)
        owner, conversation = state.core_owner, state.core_conversation
        operation = request.query_params.get("id")
        if operation is not None:
            try:
                operation = str(UUID(operation))
            except ValueError:
                return JSONResponse({"error": "invalid_operation_id"}, status_code=400)
        if request.method == "POST":
            try:
                data = await request.json()
                if not isinstance(data, dict) or not isinstance(data.get("id"), str):
                    raise TypeError
                operation = str(UUID(data["id"]))
                if set(data) == {"id", "resolve"} and data["resolve"] in ("succeeded", "failed"):
                    resolved = await asyncio.to_thread(
                        reconcile, owner, conversation, operation, data["resolve"]
                    )
                    if not resolved:
                        return JSONResponse({"error": "operation_not_resolvable"}, status_code=409)
                elif set(data) == {"id", "approve"} and type(data["approve"]) is bool:
                    await execute(
                        gateway,
                        owner,
                        conversation,
                        operation,
                        data["approve"],
                        selection=state.core_selection,
                    )
                else:
                    raise ValueError
            except (ValueError, TypeError, KeyError):
                return JSONResponse({"error": "invalid_decision"}, status_code=400)
        return JSONResponse(
            await visible_listing(scoped, owner, conversation, operation),
            headers={"Cache-Control": "no-store"},
        )

    return [Route("/internal/approvals", approvals, methods=["GET", "POST"])]
