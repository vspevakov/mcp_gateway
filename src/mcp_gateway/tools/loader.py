"""Загрузка каталога инструментов одного MCP. Проверку прав выполняет Gateway."""

from mcp_gateway.schema_validation import validate_schemas
from mcp_gateway.tools.schema_checks import SchemaChecks
from mcp_gateway.upstream import GatewayError

MAX_TOOL_PAGES = 16  # Максимум страниц каталога одного MCP.
MAX_CATALOG_BYTES = 2 * 1024 * 1024  # Сумма JSON-описаний tools на всех страницах.
MAX_TOOLS_PER_SERVER = 256  # Максимум инструментов суммарно по всем страницам.


class ToolCatalogLoader:
    def __init__(self):
        self.schema_checks = SchemaChecks()

    async def load(self, session):
        """Собрать страницы каталога одного MCP и проверить корректность инструментов."""
        tools, seen_names, seen_cursors = [], set(), set()
        # Первая страница запрашивается без указателя; следующие указатели выдаёт MCP.
        cursor = None
        catalog_bytes = 0
        for _ in range(MAX_TOOL_PAGES):
            result = await session.list_tools(cursor=cursor)
            if len(tools) + len(result.tools) > MAX_TOOLS_PER_SERVER:
                raise GatewayError("invalid_tool_catalog")
            # Проверяем только новые имена, не перебирая ранее полученные инструменты.
            for tool in result.tools:
                # Проверяем весь каталог до валидации и индексации, а не после их затрат.
                catalog_bytes += len(tool.model_dump_json(exclude_none=True).encode())
                if catalog_bytes > MAX_CATALOG_BYTES:
                    raise GatewayError("tool_catalog_too_large")
                if tool.name in seen_names:
                    raise GatewayError("invalid_tool_catalog")
                seen_names.add(tool.name)
            tools.extend(result.tools)
            cursor = result.nextCursor
            if not cursor:
                break
            # Повтор указателя означает цикл в страницах каталога.
            if cursor in seen_cursors:
                raise GatewayError("invalid_tool_catalog")
            seen_cursors.add(cursor)
        else:
            # Цикл исчерпал лимит, но сервер по-прежнему обещает следующую страницу.
            raise GatewayError("tool_catalog_page_limit")

        # Проверяем схемы после сбора каталога; частичный результат не возвращаем.
        if tools:
            await self.schema_checks.check(
                [schema for tool in tools for schema in (tool.inputSchema, tool.outputSchema)],
                validate_schemas,
            )
        return tools
