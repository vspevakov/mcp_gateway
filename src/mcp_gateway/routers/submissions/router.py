"""Заявки на добавление серверов в каталог."""

from pydantic import ValidationError
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route

from mcp_gateway import catalog_admin
from mcp_gateway.catalog_admin import Proposal, SubmissionError


def routes():
    async def submit(request: Request):
        if not request.state.core_access_admin:
            return JSONResponse({"error": "forbidden"}, status_code=403)
        # CoreAuth получает идентификатор пользователя из подписанных и проверенных данных, а не из JSON запроса.
        try:
            raw = bytearray()
            async for chunk in request.stream():
                raw.extend(chunk)
                if len(raw) > 8192:
                    return JSONResponse({"message": "Заявка слишком большая"}, status_code=413)
            proposal = Proposal.model_validate_json(bytes(raw))
            proposal.manifest()
        except (ValueError, ValidationError):
            return JSONResponse(
                {
                    "message": "Нужны ID, описание, HTTP(S)-адрес MCP и HTTPS-адрес страницы подключения без секретов"
                },
                status_code=400,
            )
        try:
            result = await catalog_admin.create_mr(proposal, request.state.core_owner)
        except SubmissionError as error:
            return JSONResponse({"message": error.detail}, status_code=error.status_code)
        return JSONResponse(result, status_code=201)

    return [
        Route("/internal/mcp-submissions", submit, methods=["POST"]),
        Route("/internal/admin/mcp-submissions", submit, methods=["POST"]),
    ]
