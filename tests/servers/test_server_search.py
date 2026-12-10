import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from mcp.types import CallToolResult, Tool, ToolAnnotations

from mcp_gateway.config import GatewayConfig, ServerConfig
from mcp_gateway.selection import CapabilitySelection
from mcp_gateway.service import Gateway
from mcp_gateway.tools.naming import public_name
from mcp_gateway.tools.server_search import rank_servers
from mcp_gateway.upstream import GatewayError


@pytest.fixture
def routed(monkeypatch):
    descriptions = [
        "invoice balance billing",
        "invoice history archive transactions retention",
        "invoice reports dashboards statistics",
        "employee payroll",
        "inventory shipment",
        "chat messages",
        "misc services",
        "documents wiki",
    ]
    servers = tuple(
        ServerConfig(
            id=f"s{i:02d}",
            description=d,
            endpoint=f"https://s{i:02d}.test/mcp",
            trust_read_only_annotations=True,
        )
        for i, d in enumerate(descriptions)
    )
    state = SimpleNamespace(
        calls=[],
        delays={},
        failed=set(),
        allowed={s.id for s in servers},
        delay=0,
        active=0,
        peak=0,
        tools={},
    )
    for owner in ["alice", "bob"]:
        state.tools[owner] = {
            s.id: [
                Tool(
                    name="read",
                    inputSchema={"type": "object"},
                    description="Unrelated records",
                    annotations=ToolAnnotations(readOnlyHint=True),
                )
            ]
            for s in servers
        }
    state.tools["alice"]["s00"][0].description = "Read invoice balance"
    state.tools["bob"]["s00"][0].description = "Read invoice balance"
    monkeypatch.setattr(
        "mcp_gateway.access_repository.async_list_allowed_mcp",
        AsyncMock(side_effect=lambda owner: sorted(state.allowed)),
    )
    monkeypatch.setattr(
        "mcp_gateway.access_repository.async_has_access",
        AsyncMock(side_effect=lambda owner, sid: sid in state.allowed),
    )

    @asynccontextmanager
    async def connector(server, profile, owner):
        state.calls.append((owner, server.id))
        state.active += 1
        state.peak = max(state.peak, state.active)
        try:
            if server.id in state.failed:
                raise GatewayError("upstream_unavailable")

            async def listing(cursor=None):
                await asyncio.sleep(state.delays.get(server.id, state.delay))
                return SimpleNamespace(tools=state.tools[owner][server.id], nextCursor=None)

            async def invoke(*args):
                return CallToolResult(content=[])

            yield SimpleNamespace(list_tools=listing, call_tool=invoke)
        finally:
            state.active -= 1

    state.gateway = Gateway(GatewayConfig(servers=servers), connector=connector)
    return state


async def test_top_five_skip_unrelated_servers_and_report_scope(routed):
    result = await routed.gateway.search("alice", "invoice balance", 5)
    assert {sid for _, sid in routed.calls} == {"s00", "s01", "s02", "s03", "s04"}
    assert routed.peak <= 4
    assert result["tools"][0]["server"] == "s00"
    assert result["search_scope"]["exhaustive"] is False
    assert result["search_scope"]["stop_reason"] == "tool_match"
    assert sum(s["status"] == "not_searched" for s in result["servers"]) == 3
    assert not result["unavailable_servers"]


@pytest.mark.parametrize("first_batch", ["empty", "weak", "unavailable"])
async def test_expands_when_first_five_do_not_supply_strong_match(routed, first_batch):
    for sid in ["s00", "s01", "s02", "s03", "s04"]:
        if first_batch == "empty":
            routed.tools["alice"][sid] = []
        elif first_batch == "weak":
            routed.tools["alice"][sid][0].description = "Read invoice"
        else:
            routed.failed.add(sid)
    routed.tools["alice"]["s06"][0].description = "Read invoice balance"
    result = await routed.gateway.search("alice", "invoice balance", 5)
    assert result["tools"][0]["server"] == "s06"
    assert len(routed.calls) == 8
    assert result["search_scope"]["exhaustive"]
    assert routed.peak <= 4
    assert len(result["unavailable_servers"]) == (5 if first_batch == "unavailable" else 0)


@pytest.mark.parametrize("descriptions", ["", "invoice balance"])
async def test_missing_or_tied_descriptions_do_not_arbitrarily_hide_servers(routed, descriptions):
    g = routed.gateway
    g.config = g.config.model_copy(
        update={
            "servers": tuple(
                s.model_copy(update={"description": descriptions}) for s in g.config.servers
            )
        }
    )
    result = await g.search("alice", "invoice balance", 5)
    assert len(routed.calls) == 8
    assert result["search_scope"]["exhaustive"]


@pytest.mark.parametrize(
    "query,exhaustive", [("*", False), ("invoice balance", True), ("get_invoice_balance", False)]
)
async def test_explicit_full_scan_and_raw_tool_identifier_preserve_global_search(
    routed, query, exhaustive
):
    routed.tools["alice"]["s06"][0].name = "get_invoice_balance"
    result = await routed.gateway.search("alice", query, 5, exhaustive=exhaustive)
    assert len(routed.calls) == 8
    assert result["search_scope"]["exhaustive"]
    if query == "get_invoice_balance":
        assert result["tools"][0]["server"] == "s06"


async def test_qualified_tool_name_routes_directly_to_its_authorized_server(routed):
    name = public_name("s06", "read")
    result = await routed.gateway.search("alice", name, 5)
    assert routed.calls == [("alice", "s06")]
    assert result["tools"][0]["name"] == name


async def test_acl_and_task_selection_apply_before_server_ranking(routed):
    routed.allowed.remove("s00")
    g = routed.gateway.restricted(CapabilitySelection(disabled_servers=["s01"]))
    result = await g.search("alice", "invoice balance", 5)
    assert not ({"s00", "s01"} & {sid for _, sid in routed.calls})
    assert not ({"s00", "s01"} & {s["id"] for s in result["servers"]})
    routed.allowed.clear()
    routed.calls.clear()
    result = await g.search("alice", "invoice balance", 5, exhaustive=True)
    assert result["tools"] == result["servers"] == []
    assert not routed.calls


async def test_expansion_uses_each_users_own_catalog(routed):
    g = routed.gateway
    alice = await g.search("alice", "invoice balance", 5)
    routed.tools["bob"]["s00"] = []
    routed.tools["bob"]["s06"][0].description = "Read invoice balance"
    bob = await g.search("bob", "invoice balance", 5)
    assert alice["tools"][0]["server"] == "s00"
    assert bob["tools"][0]["server"] == "s06"
    assert sum(owner == "bob" for owner, _ in routed.calls) == 8


async def test_routed_search_retains_invoke_ttl_and_schema_checks(routed):
    g = routed.gateway
    now = [0]
    g.search_cache.clock = lambda: now[0]
    tool = (await g.search("alice", "invoice balance", 5))["tools"][0]
    assert g.invoke_catalog_ttl_seconds == 300
    routed.tools["alice"]["s00"][0] = routed.tools["alice"]["s00"][0].model_copy(
        update={"inputSchema": {"required": ["new"]}}
    )
    now[0] = 299
    await g.invoke(
        "alice",
        tool["name"],
        {},
        tool["schema_hash"],
        g.catalog_digest(await g.visible_servers("alice")),
    )
    now[0] = 300
    with pytest.raises(GatewayError, match="tool_schema_changed_search_again"):
        await g.invoke(
            "alice",
            tool["name"],
            {},
            tool["schema_hash"],
            g.catalog_digest(await g.visible_servers("alice")),
        )


async def test_expansion_shares_one_deadline_instead_of_resetting_per_batch(routed):
    g = routed.gateway
    g.config = g.config.model_copy(update={"search_timeout_seconds": 0.1})
    routed.delay = 0.07
    for tools in routed.tools["alice"].values():
        tools[0].description = "Unrelated records"
    result = await asyncio.wait_for(g.search("alice", "invoice balance", 5), 1)
    assert len(routed.calls) < 8
    assert result["search_scope"]["stop_reason"] == "deadline"
    assert not result["search_scope"]["exhaustive"]
    assert any(e["error"] == "discovery_deadline_expired" for e in result["unavailable_servers"])


async def test_punctuation_query_does_not_fetch_catalogs(routed):
    result = await routed.gateway.search("alice", "???", 5)
    assert result["tools"] == []
    assert routed.calls == []


def test_server_ranking_uses_only_supplied_visible_descriptions():
    servers = [
        ServerConfig(
            id="wiki", endpoint="https://wiki.test", description="Knowledge pages documentation"
        ),
        ServerConfig(
            id="tasks", endpoint="https://tasks.test", description="Issues projects workflow"
        ),
    ]
    assert rank_servers(servers, "workflow issues")[0].server.id == "tasks"
    assert rank_servers(servers, "wiki pages")[0].server.id == "wiki"
    assert [h.server.id for h in rank_servers(servers, "issues")] == [
        h.server.id for h in rank_servers(list(reversed(servers)), "issues")
    ]


async def test_equal_leading_scores_use_full_search_even_if_tie_fits_top_five(routed):
    g = routed.gateway
    g.config = g.config.model_copy(
        update={
            "servers": tuple(
                s.model_copy(update={"description": "invoice balance" if i < 2 else "unrelated"})
                for i, s in enumerate(g.config.servers)
            )
        }
    )
    result = await g.search("alice", "invoice balance", 5)
    assert len(routed.calls) == 8
    assert result["search_scope"]["stop_reason"] == "ambiguous_servers"
    assert result["search_scope"]["exhaustive"]


@pytest.mark.parametrize("cached", [False, True])
async def test_slow_first_group_leaves_time_for_later_match(routed, cached):
    g = routed.gateway
    g.config = g.config.model_copy(update={"search_timeout_seconds": 1})
    for sid in ["s00", "s01", "s02", "s03", "s04"]:
        routed.tools["alice"][sid] = []
    routed.tools["alice"]["s06"][0].description = "Read invoice balance"
    if cached:
        await g._search_catalog(g.config.servers[6], "alice")
        routed.calls.clear()
    routed.delays["s00"] = 5
    result = await asyncio.wait_for(g.search("alice", "invoice balance", 5), 2)
    assert result["tools"][0]["server"] == "s06"
    assert result["search_scope"]["exhaustive"]
    assert {"server": "s00", "error": "discovery_server_timeout"} in result["unavailable_servers"]
    assert ("alice", "s06") in routed.calls if not cached else ("alice", "s06") not in routed.calls
    assert routed.active == 0
    assert g.search_cache.locks == {}
    assert not any(key[1] == "s00" for key in g.search_cache.entries)


async def test_server_load_budget_excludes_connection_queue(routed):
    g = routed.gateway
    g.connections = asyncio.Semaphore(1)
    routed.tools["alice"]["s00"] = []
    await g.connections.acquire()
    task = asyncio.create_task(g._search_catalog(g.config.servers[0], "alice", load_timeout=0.03))
    try:
        await asyncio.sleep(0.06)
        assert not task.done()
    finally:
        g.connections.release()
    catalog = await asyncio.wait_for(task, 1)
    assert catalog.server_id == "s00"
    assert routed.active == 0


async def test_cancelling_routed_search_releases_loads_and_cache_locks(routed):
    routed.delay = 5
    g = routed.gateway
    task = asyncio.create_task(g.search("alice", "invoice balance", 5))
    for _ in range(100):
        if routed.active:
            break
        await asyncio.sleep(0.001)
    assert routed.active
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert routed.active == 0
    assert not g.search_cache.locks
    assert not g.search_cache.entries


@pytest.mark.parametrize("blocked_by", ["annotation", "trust", "denylist"])
async def test_blocked_match_does_not_hide_invocable_alternative(routed, blocked_by):
    g = routed.gateway
    first = routed.tools["alice"]["s00"][0]
    first.name = "set_invoice_balance"
    if blocked_by == "annotation":
        first.annotations = ToolAnnotations(readOnlyHint=False)
    else:
        updated = g.config.servers[0].model_copy(
            update=(
                {"trust_read_only_annotations": False}
                if blocked_by == "trust"
                else {"write_tools": (first.name,)}
            )
        )
        g.config = g.config.model_copy(update={"servers": (updated, *g.config.servers[1:])})
    routed.tools["alice"]["s06"][0].name = "get_invoice_balance"
    routed.tools["alice"]["s06"][0].description = "Read invoice balance"
    result = await g.search("alice", "invoice balance", 5)
    assert result["search_scope"]["exhaustive"]
    assert any(t["server"] == "s06" and t["invocable"] for t in result["tools"])
    denied = next(t for t in result["tools"] if t["server"] == "s00")
    assert not denied["invocable"]
    with pytest.raises(GatewayError, match="write_execution_disabled"):
        await g.invoke(
            "alice",
            denied["name"],
            {},
            denied["schema_hash"],
            g.catalog_digest(await g.visible_servers("alice")),
        )


@pytest.mark.parametrize(
    "name", ["balance", "me", "read.file", "get_balance", "getBalance", "get-balance"]
)
async def test_exact_raw_names_are_not_hidden_by_server_metadata_or_stop_words(routed, name):
    routed.tools["alice"]["s00"][0].description = "Read invoice " + name
    routed.tools["alice"]["s06"][0].name = name
    routed.tools["alice"]["s06"][0].description = "Current account total"
    result = await routed.gateway.search("alice", name, 1)
    assert result["tools"][0]["name"] == public_name("s06", name)
    assert result["search_scope"]["exhaustive"]
    assert len(routed.calls) == 8


async def test_identifier_fallback_still_honors_acl_task_and_owner(routed):
    g = routed.gateway
    routed.tools["alice"]["s06"][0].name = "me"
    found = await g.search("alice", "me", 1)
    assert found["tools"][0]["server"] == "s06"
    assert not (await g.search("bob", "me", 1))["tools"]
    routed.calls.clear()
    restricted = g.restricted(CapabilitySelection(disabled_servers=["s06"]))
    assert not (await restricted.search("alice", "me", 1))["tools"]
    routed.allowed.remove("s06")
    assert not (await g.search("alice", "me", 1))["tools"]
    assert not any(sid == "s06" for _, sid in routed.calls)


async def test_existing_unbounded_cache_load_cannot_block_routed_expansion(routed):
    g = routed.gateway
    g.config = g.config.model_copy(update={"search_timeout_seconds": 1})
    for sid in ["s00", "s01", "s02", "s03", "s04"]:
        routed.tools["alice"][sid] = []
    routed.tools["alice"]["s06"][0].description = "Read invoice balance"
    await g._search_catalog(g.config.servers[6], "alice")
    routed.delays["s00"] = 5
    # Такой владелец lock может быть exhaustive-поиском или invoke с более длинным budget.
    owner = asyncio.create_task(g._search_catalog(g.config.servers[0], "alice"))
    try:
        for _ in range(100):
            if ("alice", "s00") in routed.calls:
                break
            await asyncio.sleep(0.001)
        assert ("alice", "s00") in routed.calls
        result = await asyncio.wait_for(g.search("alice", "invoice balance", 5), 2)
        assert result["tools"][0]["server"] == "s06"
        assert not owner.done()
        assert routed.calls.count(("alice", "s00")) == 1
        assert {"server": "s00", "error": "discovery_cache_wait_timeout"} in result[
            "unavailable_servers"
        ]
    finally:
        owner.cancel()
        with pytest.raises(asyncio.CancelledError):
            await owner
    assert routed.active == 0
    assert not g.search_cache.locks
