from types import SimpleNamespace
from unittest.mock import AsyncMock, call

import pytest
from mcp.types import Tool

from mcp_gateway.schema_validation import validate_tool_schema
from mcp_gateway.tools.loader import (
    MAX_TOOL_PAGES,
    MAX_TOOLS_PER_SERVER,
    ToolCatalogLoader,
)
from mcp_gateway.upstream import GatewayError


def page(names, cursor=None):
    return SimpleNamespace(tools=[Tool(name=n, inputSchema={}) for n in names], nextCursor=cursor)


async def test_collects_pages_and_passes_cursors_in_order():
    pages = [page(["first"], "a"), page([], "b"), page(["last"])]
    session = SimpleNamespace(list_tools=AsyncMock(side_effect=pages))
    tools = await ToolCatalogLoader().load(session)
    assert [t.name for t in tools] == ["first", "last"]
    assert session.list_tools.await_args_list == [
        call(cursor=None),
        call(cursor="a"),
        call(cursor="b"),
    ]


async def test_empty_catalog():
    session = SimpleNamespace(list_tools=AsyncMock(return_value=page([])))
    assert await ToolCatalogLoader().load(session) == []
    session.list_tools.assert_awaited_once_with(cursor=None)


@pytest.mark.parametrize(
    "pages",
    [
        [page(["same", "same"])],
        [page(["same"], "next"), page(["same"])],
        [page([], "same"), page([], "same")],
        [page([], "a"), page([], "b"), page([], "a")],
    ],
)
async def test_duplicate_names_and_cursor_cycles_are_rejected(pages):
    session = SimpleNamespace(list_tools=AsyncMock(side_effect=pages))
    with pytest.raises(GatewayError, match="^invalid_tool_catalog$"):
        await ToolCatalogLoader().load(session)
    assert session.list_tools.await_count == len(pages)


async def test_exact_page_and_tool_limits_are_allowed():
    size = MAX_TOOLS_PER_SERVER // MAX_TOOL_PAGES
    pages = [
        page(
            [f"tool_{n}" for n in range(i * size, (i + 1) * size)],
            str(i + 1) if i + 1 < MAX_TOOL_PAGES else None,
        )
        for i in range(MAX_TOOL_PAGES)
    ]
    session = SimpleNamespace(list_tools=AsyncMock(side_effect=pages))
    assert len(await ToolCatalogLoader().load(session)) == MAX_TOOLS_PER_SERVER
    assert session.list_tools.await_count == MAX_TOOL_PAGES


async def test_page_limit_never_fetches_an_extra_page():
    session = SimpleNamespace(
        list_tools=AsyncMock(side_effect=[page([], str(i)) for i in range(MAX_TOOL_PAGES + 1)])
    )
    with pytest.raises(GatewayError, match="^tool_catalog_page_limit$"):
        await ToolCatalogLoader().load(session)
    assert session.list_tools.await_count == MAX_TOOL_PAGES


async def test_total_tool_limit_across_pages():
    session = SimpleNamespace(
        list_tools=AsyncMock(
            side_effect=[
                page([f"tool_{i}" for i in range(MAX_TOOLS_PER_SERVER)], "next"),
                page(["extra"]),
            ]
        )
    )
    with pytest.raises(GatewayError, match="^invalid_tool_catalog$"):
        await ToolCatalogLoader().load(session)


@pytest.mark.parametrize("field", ["inputSchema", "outputSchema"])
async def test_discover_validates_both_schemas(field):
    tool = Tool(
        name="invalid",
        inputSchema={},
        **({"outputSchema": {"type": "banana"}} if field == "outputSchema" else {}),
    )
    if field == "inputSchema":
        tool.inputSchema = {"type": "banana"}
    session = SimpleNamespace(
        list_tools=AsyncMock(return_value=SimpleNamespace(tools=[tool], nextCursor=None))
    )
    with pytest.raises(GatewayError, match="^invalid_tool_schema$"):
        await ToolCatalogLoader().load(session)


@pytest.mark.parametrize(
    "schema",
    [
        {"type": "banana"},
        {"$ref": "https://external.test/schema"},
        {"properties": {"nested": {"anyOf": [{"$dynamicRef": "https://external.test/schema"}]}}},
    ],
)
async def test_invalid_or_external_schemas_rejected(schema):
    with pytest.raises(GatewayError, match="^invalid_tool_schema$"):
        await validate_tool_schema(schema)


@pytest.mark.parametrize(
    "schema",
    [
        None,
        {},
        True,
        False,
        {
            "$defs": {"value": {"type": "string"}},
            "properties": {"item": {"$ref": "#/$defs/value"}},
        },
    ],
)
async def test_optional_and_local_schemas_allowed(schema):
    await validate_tool_schema(schema)
