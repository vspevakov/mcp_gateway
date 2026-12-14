from dataclasses import FrozenInstanceError
from unittest.mock import AsyncMock

import pytest
from mcp.types import Tool, ToolAnnotations

from mcp_gateway.config import GatewayConfig, ServerConfig
from mcp_gateway.selection import CapabilitySelection
from mcp_gateway.service import Gateway
from mcp_gateway.tools.search import (
    SearchCatalog,
    SearchTool,
    SearchWeights,
    rank_catalogs,
    tokenize,
)
from mcp_gateway.tools.search_cache import SearchCatalogCache


def tool(name, description="", **kwargs):
    return Tool(name=name, description=description, inputSchema={"type": "object"}, **kwargs)


def rank(tools, query, **kwargs):
    return rank_catalogs([SearchCatalog.build("test", tools)], query, 10, **kwargs)


def test_tokenization_handles_names_and_unicode_without_substrings():
    assert tokenize("jira_search_issues getHTTPStatus Поиск-страниц") == (
        "jira",
        "search",
        "issues",
        "get",
        "http",
        "status",
        "поиск",
        "страниц",
    )
    assert rank([tool("commentary", "Recommendation")], "comment") == []
    assert rank([tool("read")], "...") == []
    assert rank([tool("read")], "") == []


def test_name_weight_beats_repetition_in_unrelated_description():
    tools = [tool("aaa_help", "search issues " * 30), tool("search_issues", "Find tasks")]
    assert rank(tools, "search issues")[0].tool.name == "search_issues"
    assert rank(tools, "search issues", weights=SearchWeights(0, 4))[0].tool.name == "aaa_help"


def test_tokenization_of_large_uppercase_words():
    assert tokenize("A" * 100_000) == ("a" * 100_000,)


def test_description_length_normalization():
    tools = [tool("a", "needle " + "irrelevant " * 100), tool("z", "needle")]
    assert rank(tools, "needle")[0].tool.name == "z"


def test_rare_term_has_more_weight_than_repeated_common_term():
    tools = [tool("a", "common " * 20), tool("z", "rare")]
    tools.extend(tool(f"other_{i}", "common") for i in range(8))
    assert rank(tools, "common rare")[0].tool.name == "z"


def test_raw_and_public_exact_names_win_and_camel_case_is_searchable():
    catalog = SearchCatalog.build(
        "test", [tool("getIssue"), tool("get_issue_details", "get issue " * 20)]
    )
    exact = catalog.tools[0]
    for query in ("getIssue", exact.public_name):
        hits = rank_catalogs([catalog], query, 5)
        assert hits[0].tool == exact
        assert hits[0].exact_name
    assert rank_catalogs([catalog], "get issue", 5)


def test_wildcard_and_ties_have_stable_order():
    catalogs = [
        SearchCatalog.build("b", [tool("z", "needle")]),
        SearchCatalog.build("a", [tool("z", "needle"), tool("a", "needle")]),
    ]
    for query in ("*", "needle"):
        first = rank_catalogs(catalogs, query, 10)
        second = rank_catalogs(list(reversed(catalogs)), query, 10)
        assert [h.tool.public_name for h in first] == [h.tool.public_name for h in second]
        assert len(first) == 3
    assert rank_catalogs(catalogs, "a", 10)[0].tool.server_id == "a"


def test_bm25_statistics_are_global_not_per_server():
    tools = [tool("one", "search search page"), tool("two", "page"), tool("three", "unrelated")]
    together = [SearchCatalog.build("a", tools)]
    split = [SearchCatalog.build("a", tools[:1]), SearchCatalog.build("b", tools[1:])]
    scores = lambda catalogs: {
        h.tool.name: h.score for h in rank_catalogs(catalogs, "search page", 10)
    }
    assert scores(together) == pytest.approx(scores(split))


def test_explanations_sum_to_score_and_repeated_query_words_do_not_inflate_score():
    tools = [tool("search_records", "search by identifier")]
    first = rank(tools, "search", explain=True)[0]
    repeated = rank(tools, "search search")[0]
    assert first.score == repeated.score
    assert first.score == first.name_score + first.description_score + first.server_score
    assert first.explain()["matched_name"] == ["search"]
    assert first.explain()["matched_description"] == ["search"]


@pytest.mark.parametrize(
    "weights", [(-1, 1), (1, -1), (0, 0), (float("nan"), 1), (1, float("inf"))]
)
def test_invalid_weights_rejected(weights):
    with pytest.raises(ValueError):
        SearchWeights(*weights)


def test_prepared_catalog_cannot_be_changed_through_source_or_result():
    original = Tool(
        name="read",
        description="Read records",
        inputSchema={"properties": {"nested": {"type": "string"}}},
        outputSchema={"properties": {"value": {"type": "string"}}},
        annotations=ToolAnnotations(readOnlyHint=True),
    )
    catalog = SearchCatalog.build("test", [original])
    document = catalog.tools[0]
    server = ServerConfig(
        id="test", endpoint="https://test.invalid", trust_read_only_annotations=True
    )
    expected = Gateway.tool_view(server, original)
    assert document.view(server) == expected
    original.inputSchema["properties"]["nested"]["type"] = "number"
    original.annotations.readOnlyHint = False
    original.description = "Changed"
    result = document.view(server)
    result["inputSchema"]["properties"].clear()
    result["outputSchema"]["properties"].clear()
    fresh = document.view(server)
    assert fresh["inputSchema"]["properties"]["nested"]["type"] == "string"
    assert fresh["outputSchema"]["properties"]["value"]["type"] == "string"
    assert fresh["invocable"]
    assert document.description == "Read records"
    with pytest.raises(TypeError):
        document.name_terms["changed"] = 1
    with pytest.raises(FrozenInstanceError):
        document.description = "changed"
    with pytest.raises(TypeError):
        catalog.document_frequency["changed"] = 1


async def test_cache_reuses_one_immutable_snapshot_and_counts_index_bytes(monkeypatch):
    catalog = SearchCatalog.build("test", [tool("read", "read records")])
    cache = SearchCatalogCache()
    calls = 0

    async def load():
        nonlocal calls
        calls += 1
        return catalog

    assert await cache.get("key", load) is catalog
    assert await cache.get("key", load) is catalog
    assert calls == 1
    assert cache.size == catalog.size_bytes
    monkeypatch.setattr("mcp_gateway.tools.search_cache.MAX_CACHE_BYTES", catalog.size_bytes - 1)
    other = SearchCatalogCache()
    await other.get("key", load)
    assert not other.entries


async def test_gateway_materializes_only_top_k_and_preserves_weights(monkeypatch):
    server = ServerConfig(
        id="test",
        endpoint="https://test.invalid",
        trust_read_only_annotations=True,
        write_tools=("search_0",),
    )
    gateway = Gateway(
        GatewayConfig(servers=(server,)), search_name_weight=7, search_description_weight=2
    )
    catalog = SearchCatalog.build(
        "test",
        [
            tool(f"search_{i}", "Find records", annotations=ToolAnnotations(readOnlyHint=True))
            for i in range(100)
        ],
    )
    monkeypatch.setattr(
        "mcp_gateway.access_repository.async_list_allowed_mcp", AsyncMock(return_value=["test"])
    )

    async def load(*args, **kwargs):
        return catalog

    monkeypatch.setattr(gateway, "_search_catalog", load)
    rendered = []
    original = SearchTool.view

    def view(self, server, **kwargs):
        rendered.append(self.name)
        return original(self, server, **kwargs)

    monkeypatch.setattr(SearchTool, "view", view)
    found = await gateway.search("alice", "search", 5)
    assert len(rendered) == len(found["tools"]) == 5
    blocked = next(t for t in found["tools"] if t["name"].startswith("test__search_0_"))
    assert blocked["invocable"] is False
    assert blocked["blocked_reason"] == "write_execution_disabled"
    assert gateway.restricted(CapabilitySelection()).search_weights == SearchWeights(7, 2)


def test_environment_search_weights_reach_gateway(monkeypatch):
    from unittest.mock import patch

    from mcp_gateway.api import GatewaySettings, create_app
    from tests.helpers.auth import PUBLIC

    monkeypatch.setenv("GATEWAY_SEARCH_NAME_WEIGHT", "6")
    monkeypatch.setenv("GATEWAY_SEARCH_DESCRIPTION_WEIGHT", "2")
    with (
        patch("mcp_gateway.api.load_config", return_value=GatewayConfig()),
        patch("mcp_gateway.api.Gateway", wraps=Gateway) as constructor,
    ):
        create_app(GatewaySettings(gateway_core_public_key=PUBLIC))
    assert constructor.call_args.kwargs["search_name_weight"] == 6
    assert constructor.call_args.kwargs["search_description_weight"] == 2
