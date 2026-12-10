"""Регистрация инструментов независимых skills в общем MCP API."""

from typing import Annotated, Any

from mcp.server.fastmcp import Context, FastMCP
from mcp.types import ToolAnnotations
from pydantic import Field

from gateway_common.errors import GatewayError
from skill_gateway.service import SkillGateway


def register_tools(mcp: FastMCP, gateway: SkillGateway):
    """Подключить обработчики skills к приложению с уже проверенным контекстом Core."""

    @mcp.tool(annotations=ToolAnnotations(readOnlyHint=True))
    async def search_independent_skills(
        query: Annotated[str, Field(min_length=1, max_length=200)],
        ctx: Context,
        limit: Annotated[int, Field(ge=1, le=10)] = 5,
        version: Annotated[
            str | None, Field(pattern=r"^[0-9]{1,4}\.[0-9]{1,4}\.[0-9]{1,4}$")
        ] = None,
    ) -> dict[str, Any]:
        """Find the latest numeric version of each allowed independent skill. Use '*' to list descriptions; set version to discover an exact older version and its hash."""
        try:
            return await gateway.search(
                ctx.request_context.request.state.core_owner,
                query,
                limit,
                disabled_skills=ctx.request_context.request.state.core_selection.disabled_skills,
                version=version,
            )
        except GatewayError as error:
            return {"error": str(error)}

    @mcp.tool(annotations=ToolAnnotations(readOnlyHint=True))
    async def load_independent_skill(
        name: Annotated[str, Field(pattern=r"^[a-z][a-z0-9_-]{0,63}$")],
        version: Annotated[str, Field(pattern=r"^[0-9]{1,4}\.[0-9]{1,4}\.[0-9]{1,4}$")],
        sha256: Annotated[str, Field(pattern=r"^[a-f0-9]{64}$")],
        ctx: Context,
    ) -> dict[str, Any]:
        """Load verified independent instructions. Does not grant any MCP/tool permissions."""
        try:
            return await gateway.load(
                ctx.request_context.request.state.core_owner,
                name,
                version,
                sha256,
                disabled_skills=ctx.request_context.request.state.core_selection.disabled_skills,
            )
        except GatewayError as error:
            return {"error": str(error)}
