import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest
from mcp.types import CallToolResult, Tool, ToolAnnotations

from mcp_gateway import access_repository as access
from mcp_gateway.config import AuthProfile, GatewayConfig, ServerConfig
from mcp_gateway.selection import CapabilitySelection
from mcp_gateway.service import Gateway
from mcp_gateway.tools.search import SearchCatalog
from mcp_gateway.tools.search_cache import SearchCatalogCache
from mcp_gateway.upstream import GatewayError


@pytest.fixture
def catalog(pg_database):
    for owner in ("alice", "bob"):
        access.grant_access(owner, "alpha", "admin")
    tool = Tool(
        name="read",
        description="Read records",
        inputSchema={"type": "object"},
        annotations=ToolAnnotations(readOnlyHint=True),
    )
    state = SimpleNamespace(tools=[tool], contacts=[], calls=[], listings=[], fail=False)

    @asynccontextmanager
    async def connector(server, profile, owner):
        state.contacts.append(owner)
        if state.fail:
            raise GatewayError("upstream_unavailable")

        class Session:
            async def list_tools(self, cursor=None):
                state.listings.append(owner)
                await asyncio.sleep(0)
                return SimpleNamespace(tools=state.tools, nextCursor=None)

            async def call_tool(self, name, arguments):
                state.calls.append((owner, name))
                return CallToolResult(content=[])

        yield Session()

    cfg = GatewayConfig(
        servers=(
            ServerConfig(
                id="alpha", endpoint="https://alpha.test/mcp", trust_read_only_annotations=True
            ),
        )
    )
    state.gateway = Gateway(cfg, connector=connector)
    return state


async def test_search_reuses_catalog_across_queries_and_restricted_gateways(catalog):
    g = catalog.gateway
    await g.search("alice", "read", 10)
    scoped = g.restricted(CapabilitySelection())
    result = await scoped.search("alice", "records", 1)
    assert len(result["tools"]) == 1
    assert catalog.contacts == ["alice"]
    assert scoped.search_cache is g.search_cache
    await g.search("bob", "*", 10)
    assert catalog.contacts == ["alice", "bob"]
    hidden = g.restricted(CapabilitySelection(disabled_servers=["alpha"]))
    assert (await hidden.search("alice", "*", 10))["tools"] == []
    access.revoke_access("alice", "alpha")
    assert (await g.search("alice", "*", 10))["tools"] == []
    assert catalog.contacts == ["alice", "bob"]


async def test_concurrent_searches_share_one_load(catalog):
    results = await asyncio.gather(
        *(
            catalog.gateway.restricted(CapabilitySelection()).search("alice", "*", 10)
            for _ in range(10)
        )
    )
    assert all(len(r["tools"]) == 1 for r in results)
    assert catalog.contacts == ["alice"]
    assert catalog.gateway.search_cache.locks == {}


async def test_ttl_capacity_and_disabled_cache(catalog):
    now = [0]
    g = catalog.gateway
    g.search_cache = SearchCatalogCache(ttl=30, max_entries=1, clock=lambda: now[0])
    await g.search("alice", "*", 10)
    await g.search("alice", "*", 10)
    now[0] = 30
    await g.search("alice", "*", 10)
    await g.search("bob", "*", 10)
    await g.search("alice", "*", 10)
    assert catalog.contacts == ["alice", "alice", "bob", "alice"]
    assert len(g.search_cache.entries) == 1
    g.search_cache = SearchCatalogCache(ttl=0)
    await g.search("alice", "*", 10)
    await g.search("alice", "*", 10)
    assert len(catalog.contacts) == 6
    assert not g.search_cache.entries


async def test_failed_load_is_not_cached(catalog):
    catalog.fail = True
    assert (await catalog.gateway.search("alice", "*", 10))["unavailable_servers"]
    catalog.fail = False
    assert (await catalog.gateway.search("alice", "*", 10))["tools"]
    assert catalog.contacts == ["alice", "alice"]


async def test_invoke_expiry_rejects_changed_schema_and_checks_access(catalog):
    g = catalog.gateway
    now = [0]
    g.search_cache.clock = lambda: now[0]
    tool = (await g.search("alice", "*", 10))["tools"][0]
    catalog.tools[0] = catalog.tools[0].model_copy(
        update={"inputSchema": {"type": "object", "required": ["new_argument"]}}
    )
    # Кеш поиска хранит снимок, а не изменяемый объект из сессии MCP.
    cached = (await g.search("alice", "*", 10))["tools"][0]
    assert cached["schema_hash"] == tool["schema_hash"]
    now[0] = 300
    with pytest.raises(GatewayError, match="tool_schema_changed_search_again"):
        await g.invoke(
            "alice",
            tool["name"],
            {},
            tool["schema_hash"],
            g.catalog_digest(await g.visible_servers("alice")),
        )
    assert catalog.contacts == ["alice", "alice"]
    assert catalog.calls == []
    access.revoke_access("alice", "alpha")
    with pytest.raises(GatewayError, match="tool_not_found"):
        await g.invoke(
            "alice",
            tool["name"],
            {},
            tool["schema_hash"],
            g.catalog_digest(await g.visible_servers("alice")),
        )
    assert catalog.contacts == ["alice", "alice"]


async def test_token_file_rotation_and_removal_invalidate_search(catalog, tmp_path):
    token = tmp_path / "token"
    token.write_text("first-token")
    cfg = GatewayConfig(
        servers=catalog.gateway.config.servers,
        auth_profiles={
            "public": AuthProfile(mode="per_user_token", user_token_files={"alice": token})
        },
    )
    g = Gateway(cfg, connector=catalog.gateway.connector)
    await g.search("alice", "*", 10)
    token.write_text("second-token")
    await g.search("alice", "*", 10)
    assert catalog.contacts == ["alice", "alice"]
    token.unlink()
    result = await g.search("alice", "*", 10)
    assert result["tools"] == []
    assert result["unavailable_servers"][0]["error"] == "credential_unavailable"
    assert catalog.contacts == ["alice", "alice"]


async def test_pg_token_rotation_and_disconnect_invalidate_search(catalog, tmp_path, monkeypatch):
    from cryptography.fernet import Fernet

    from mcp_gateway.connections import binding, configured_store

    key = tmp_path / "key"
    key.write_bytes(Fernet.generate_key())
    monkeypatch.setenv("GATEWAY_CONNECTION_KEY_FILE", str(key))
    profile = AuthProfile(mode="per_user_token", connection_key="alpha")
    cfg = GatewayConfig(servers=catalog.gateway.config.servers, auth_profiles={"public": profile})
    g = Gateway(cfg, connector=catalog.gateway.connector)
    target = binding(profile, cfg.servers[0].endpoint)
    store = configured_store()
    store.put("alice", target, "first-token")
    await g.search("alice", "*", 10)
    store.put("alice", target, "second-token")
    await g.search("alice", "*", 10)
    store.delete("alice", target)
    result = await g.search("alice", "*", 10)
    assert result["tools"] == []
    assert result["unavailable_servers"][0]["error"] == "user_authorization_required"
    assert catalog.contacts == ["alice", "alice"]


async def test_cancelled_load_releases_waiters_and_does_not_cache_partial_result():
    cache = SearchCatalogCache()
    entered = asyncio.Event()
    calls = 0

    async def load():
        nonlocal calls
        calls += 1
        if calls == 1:
            entered.set()
            await asyncio.Event().wait()
        return SearchCatalog.build("alpha", [])

    first = asyncio.create_task(cache.get("key", load))
    await entered.wait()
    second = asyncio.create_task(cache.get("key", load))
    await asyncio.sleep(0)
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    assert (await asyncio.wait_for(second, 1)).tools == ()
    assert calls == 2
    assert cache.locks == {}


async def test_rotation_during_load_is_not_cached(catalog, tmp_path):
    token = tmp_path / "token"
    token.write_text("first-token")
    cfg = GatewayConfig(
        servers=catalog.gateway.config.servers,
        auth_profiles={
            "public": AuthProfile(mode="per_user_token", user_token_files={"alice": token})
        },
    )

    @asynccontextmanager
    async def connector(*args):
        async with catalog.gateway.connector(*args) as session:
            token.write_text("second-token")
            yield session

    gateway = Gateway(cfg, connector=connector)
    result = await gateway.search("alice", "*", 10)
    assert result["unavailable_servers"][0]["error"] == "connection_changed_search_again"
    assert gateway.search_cache.entries == {}
    assert (await gateway.search("alice", "*", 10))["tools"]


async def test_config_digest_changes_cache_key(catalog):
    g = catalog.gateway
    await g.search("alice", "*", 10)
    scoped = g.restricted(CapabilitySelection())
    scoped.config = g.config.model_copy(
        update={
            "servers": (
                g.config.servers[0].model_copy(update={"description": "Changed configuration"}),
            )
        }
    )
    await scoped.search("alice", "*", 10)
    assert catalog.contacts == ["alice", "alice"]


async def test_catalog_byte_budget_skips_oversized_entries(monkeypatch):
    monkeypatch.setattr("mcp_gateway.tools.search_cache.MAX_CACHE_BYTES", 1)
    cache = SearchCatalogCache()
    calls = 0

    async def load():
        nonlocal calls
        calls += 1
        return SearchCatalog.build("alpha", [Tool(name="read", inputSchema={})])

    await cache.get("key", load)
    await cache.get("key", load)
    assert calls == 2
    assert cache.entries == {}


def test_cache_settings_from_dotenv_reach_gateway(tmp_path, monkeypatch):
    from unittest.mock import patch

    from mcp_gateway.api import GatewaySettings, create_app
    from tests.helpers.auth import PUBLIC

    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("GATEWAY_SEARCH_CACHE_TTL_SECONDS", raising=False)
    monkeypatch.delenv("GATEWAY_SEARCH_CACHE_MAX_ENTRIES", raising=False)
    monkeypatch.delenv("GATEWAY_INVOKE_CATALOG_TTL_SECONDS", raising=False)
    (tmp_path / ".env").write_text(
        "GATEWAY_SEARCH_CACHE_TTL_SECONDS=12\nGATEWAY_SEARCH_CACHE_MAX_ENTRIES=7\n"
        "GATEWAY_INVOKE_CATALOG_TTL_SECONDS=120\n"
    )
    with (
        patch("mcp_gateway.api.load_config", return_value=GatewayConfig()),
        patch("mcp_gateway.api.Gateway", wraps=Gateway) as constructor,
    ):
        create_app(GatewaySettings(gateway_core_public_key=PUBLIC))
    assert constructor.call_args.kwargs["search_cache_ttl_seconds"] == 12
    assert constructor.call_args.kwargs["search_cache_max_entries"] == 7

    assert constructor.call_args.kwargs["invoke_catalog_ttl_seconds"] == 120


async def invoke_read(g, tool, owner="alice", **kwargs):
    return await g.invoke(
        owner,
        tool["name"],
        kwargs,
        tool["schema_hash"],
        g.catalog_digest(await g.visible_servers("alice")),
    )


async def test_invoke_uses_search_snapshot_without_sliding_expiry(catalog):
    g = catalog.gateway
    now = [0]
    g.search_cache.clock = lambda: now[0]
    tool = (await g.search("alice", "*", 10))["tools"][0]
    # Изменение upstream допустимо не замечать до TTL, отсчитываемого от загрузки.
    catalog.tools[0] = catalog.tools[0].model_copy(update={"inputSchema": {"required": ["new"]}})
    scoped = g.restricted(CapabilitySelection())
    for age in (30, 150, 299):
        now[0] = age
        await invoke_read(scoped, tool)
    assert catalog.listings == ["alice"]
    assert len(catalog.calls) == 3
    now[0] = 300
    with pytest.raises(GatewayError, match="tool_schema_changed_search_again"):
        await invoke_read(scoped, tool)
    assert catalog.listings == ["alice", "alice"]
    assert len(catalog.calls) == 3


async def test_search_refresh_replaces_invoke_snapshot(catalog):
    g = catalog.gateway
    now = [0]
    g.search_cache.clock = lambda: now[0]
    old = (await g.search("alice", "*", 10))["tools"][0]
    catalog.tools[0] = catalog.tools[0].model_copy(update={"inputSchema": {"required": ["new"]}})
    now[0] = 30
    new = (await g.search("alice", "*", 10))["tools"][0]
    with pytest.raises(GatewayError, match="tool_schema_changed_search_again"):
        await invoke_read(g, old)
    await invoke_read(g, new, new=True)
    assert catalog.listings == ["alice", "alice"]
    assert g.search_cache.size == sum(entry[2] for entry in g.search_cache.entries.values())


async def test_cold_invoke_loads_in_same_session_and_warms_search(catalog):
    g = catalog.gateway
    tool = g.tool_view(g.config.servers[0], catalog.tools[0])
    await invoke_read(g, tool)
    await invoke_read(g, tool)
    await g.search("alice", "read", 1)
    assert catalog.contacts == ["alice", "alice"]
    assert catalog.listings == ["alice"]


async def test_zero_invoke_ttl_always_refreshes_and_survives_restricted(catalog):
    g = Gateway(
        catalog.gateway.config, connector=catalog.gateway.connector, invoke_catalog_ttl_seconds=0
    ).restricted(CapabilitySelection())
    tool = (await g.search("alice", "*", 10))["tools"][0]
    await invoke_read(g, tool)
    await invoke_read(g, tool)
    assert catalog.listings == ["alice", "alice", "alice"]


async def test_invoke_slower_than_ttl_uses_own_fresh_load_instead_of_looping(catalog):
    g = Gateway(
        catalog.gateway.config, connector=catalog.gateway.connector, invoke_catalog_ttl_seconds=5
    )
    now = [0]

    def clock():
        # Each read is 10 s later: the catalog is older than the TTL by the time it is checked.
        now[0] += 10
        return now[0]

    g.search_cache.clock = clock
    tool = g.tool_view(g.config.servers[0], catalog.tools[0])
    await asyncio.wait_for(invoke_read(g, tool), 5)
    assert catalog.listings == ["alice"]
    assert len(catalog.calls) == 1


async def test_concurrent_republishing_cannot_keep_invoke_retrying(catalog, monkeypatch):
    from mcp_gateway import service
    from mcp_gateway.tools.search_cache import CatalogSnapshot

    g = Gateway(
        catalog.gateway.config, connector=catalog.gateway.connector, invoke_catalog_ttl_seconds=5
    )
    now = [0]
    g.search_cache.clock = lambda: now[0]
    tool = (await g.search("alice", "*", 10))["tools"][0]
    (_, cached, _) = next(iter(g.search_cache.entries.values()))
    original = g.search_cache.get_snapshot
    attempts = []

    async def republished(key, load, **kwargs):
        # A concurrent search publishes a snapshot that is fresh when invoke reads it...
        now[0] += 1
        g.search_cache.publish(key, CatalogSnapshot(cached, now[0]))
        attempts.append(kwargs["max_age"])
        # The unbounded loop never suspends here, so wait_for alone could not stop it.
        assert len(attempts) <= 10, "invoke kept retrying stale snapshots"
        return await original(key, load, **kwargs)

    async def slow_validation(*args, **kwargs):
        # ...but argument validation outlasts the TTL before dispatch.
        now[0] += 10

    monkeypatch.setattr(g.search_cache, "get_snapshot", republished)
    monkeypatch.setattr(service, "validate_instance", slow_validation)
    await asyncio.wait_for(invoke_read(g, tool), 5)
    assert attempts == [5] * service.MAX_STALE_INVOKE_RETRIES + [0]
    assert catalog.listings == ["alice", "alice"]
    assert len(catalog.calls) == 1


async def test_expired_catalog_failure_does_not_dispatch_or_retry(catalog, monkeypatch):
    from unittest.mock import AsyncMock

    g = catalog.gateway
    now = [0]
    g.search_cache.clock = lambda: now[0]
    tool = (await g.search("alice", "*", 10))["tools"][0]
    now[0] = 300
    monkeypatch.setattr(
        g.tool_loader, "load", AsyncMock(side_effect=GatewayError("upstream_unavailable"))
    )
    with pytest.raises(GatewayError, match="upstream_unavailable"):
        await invoke_read(g, tool)
    assert catalog.calls == []
    assert g.tool_loader.load.await_count == 1


async def test_cached_invoke_still_enforces_acl_owner_and_disabled_servers(catalog):
    g = catalog.gateway
    tool = (await g.search("alice", "*", 10))["tools"][0]
    await invoke_read(g, tool, owner="bob")
    assert catalog.listings == ["alice", "bob"]
    access.revoke_access("alice", "alpha")
    with pytest.raises(GatewayError, match="tool_not_found"):
        await invoke_read(g, tool)
    hidden = g.restricted(CapabilitySelection(disabled_servers=["alpha"]))
    with pytest.raises(GatewayError, match="tool_not_found"):
        await invoke_read(hidden, tool, owner="bob")
    assert catalog.calls == [("bob", "read")]
    assert catalog.contacts == ["alice", "bob"]


async def test_token_rotation_and_deletion_cannot_reuse_invoke_cache(catalog, tmp_path):
    token = tmp_path / "token"
    token.write_text("first")
    cfg = GatewayConfig(
        servers=catalog.gateway.config.servers,
        auth_profiles={
            "public": AuthProfile(mode="per_user_token", user_token_files={"alice": token})
        },
    )
    g = Gateway(cfg, connector=catalog.gateway.connector)
    tool = (await g.search("alice", "*", 10))["tools"][0]
    token.write_text("second")
    await invoke_read(g, tool)
    assert catalog.listings == ["alice", "alice"]
    token.unlink()
    with pytest.raises(GatewayError, match="credential_unavailable"):
        await invoke_read(g, tool)
    assert catalog.calls == [("alice", "read")]
    assert catalog.contacts == ["alice", "alice"]


@pytest.mark.parametrize("warm", [False, True])
async def test_rotation_during_invoke_prevents_dispatch(catalog, tmp_path, warm):
    token = tmp_path / "token"
    token.write_text("first")
    cfg = GatewayConfig(
        servers=catalog.gateway.config.servers,
        auth_profiles={
            "public": AuthProfile(mode="per_user_token", user_token_files={"alice": token})
        },
    )
    g = Gateway(cfg, connector=catalog.gateway.connector)
    tool = g.tool_view(cfg.servers[0], catalog.tools[0])
    if warm:
        await g.search("alice", "*", 10)

    @asynccontextmanager
    async def connector(*args):
        async with catalog.gateway.connector(*args) as session:
            token.write_text("second")
            yield session

    g.connector = connector
    with pytest.raises(GatewayError, match="connection_changed_search_again"):
        await invoke_read(g, tool)
    assert catalog.calls == []


@pytest.mark.parametrize("ttl", [-1, float("inf"), float("nan")])
def test_invalid_invoke_ttl_is_rejected(ttl):
    with pytest.raises(ValueError):
        Gateway(GatewayConfig(), invoke_catalog_ttl_seconds=ttl)


@pytest.mark.parametrize(
    "schema,result,invalid",
    [
        (None, None, False),
        ({"type": "object", "required": ["value"]}, {"value": 1}, False),
        ({"type": "object", "required": ["value"]}, {}, True),
        ({"type": "object"}, None, True),
    ],
)
async def test_cached_output_schema_validates_without_sdk_list(catalog, schema, result, invalid):
    from unittest.mock import AsyncMock

    from mcp_gateway.upstream import ValidatedClientSession

    g = catalog.gateway
    catalog.tools[0] = catalog.tools[0].model_copy(update={"outputSchema": schema})
    tool = (await g.search("alice", "*", 10))["tools"][0]
    session = ValidatedClientSession(None, None)
    session.list_tools = AsyncMock(side_effect=AssertionError("unexpected tools/list"))
    session.send_request = AsyncMock(
        return_value=CallToolResult(content=[], structuredContent=result)
    )

    @asynccontextmanager
    async def connector(*args):
        yield session

    g.connector = connector
    if invalid:
        with pytest.raises(GatewayError, match="invalid_tool_result"):
            await invoke_read(g, tool)
    else:
        await invoke_read(g, tool)
    session.list_tools.assert_not_awaited()
    assert session.send_request.await_count == 1


async def test_concurrent_search_and_invoke_do_not_deadlock_at_connection_limit(
    catalog, monkeypatch
):
    from unittest.mock import AsyncMock

    entered, release, search_started = asyncio.Event(), asyncio.Event(), asyncio.Event()
    first = True

    @asynccontextmanager
    async def connector(*args):
        nonlocal first
        if first:
            first = False
            entered.set()
            await release.wait()
        async with catalog.gateway.connector(*args) as session:
            yield session

    g = Gateway(catalog.gateway.config, connector=connector, max_concurrent_connections=1)
    monkeypatch.setattr(g, "visible", AsyncMock(return_value=True))
    monkeypatch.setattr(g, "visible_servers", AsyncMock(return_value=g.config.servers))
    original_key = g._catalog_key

    async def key(*args):
        value = await original_key(*args)
        if entered.is_set():
            search_started.set()
        return value

    monkeypatch.setattr(g, "_catalog_key", key)
    tool = g.tool_view(g.config.servers[0], catalog.tools[0])
    async with asyncio.timeout(3):
        invocation = asyncio.create_task(invoke_read(g, tool))
        try:
            await entered.wait()
            search = asyncio.create_task(g.search("alice", "*", 10))
            try:
                await search_started.wait()
                release.set()
                await asyncio.gather(invocation, search)
            finally:
                search.cancel()
                await asyncio.gather(search, return_exceptions=True)
        finally:
            invocation.cancel()
            await asyncio.gather(invocation, return_exceptions=True)
    assert catalog.listings == ["alice"]
    assert catalog.calls == [("alice", "read")]


@pytest.mark.parametrize(
    "change,error",
    [
        ("unchanged", None),
        ("schema", "tool_schema_changed_search_again"),
        ("readonly", "write_execution_disabled"),
        ("removed", "tool_not_found"),
    ],
)
async def test_invoke_rechecks_ttl_after_waiting_for_connection(catalog, change, error):
    g = catalog.gateway
    now = [0]
    g.search_cache.clock = lambda: now[0]
    tool = (await g.search("alice", "*", 10))["tools"][0]
    waiting = asyncio.Event()

    class Slots(asyncio.Semaphore):
        async def acquire(self):
            if self.locked():
                waiting.set()
            return await super().acquire()

    g.connections = Slots(1)
    await g.connections.acquire()
    now[0] = 299
    task = asyncio.create_task(invoke_read(g, tool))
    try:
        await asyncio.wait_for(waiting.wait(), 2)
        if change == "schema":
            catalog.tools[0] = catalog.tools[0].model_copy(
                update={"inputSchema": {"required": ["new"]}}
            )
        elif change == "readonly":
            catalog.tools[0] = catalog.tools[0].model_copy(
                update={"annotations": ToolAnnotations(readOnlyHint=False)}
            )
        elif change == "removed":
            catalog.tools.clear()
        now[0] = 310
        g.connections.release()
        if error:
            with pytest.raises(GatewayError, match=error):
                await asyncio.wait_for(task, 2)
            assert catalog.calls == []
        else:
            await asyncio.wait_for(task, 2)
            assert catalog.calls == [("alice", "read")]
        assert catalog.listings == ["alice", "alice"]
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def test_expired_invoke_releases_connection_before_joining_search_refresh(
    catalog, monkeypatch
):
    from unittest.mock import AsyncMock

    g = catalog.gateway
    now = [0]
    g.search_cache.clock = lambda: now[0]
    tool = (await g.search("alice", "*", 10))["tools"][0]
    g.connections = asyncio.Semaphore(1)
    opened, release, search_started = asyncio.Event(), asyncio.Event(), asyncio.Event()
    original_connector = g.connector
    first = True

    @asynccontextmanager
    async def connector(*args):
        nonlocal first
        async with original_connector(*args) as session:
            if first:
                first = False
                opened.set()
                await release.wait()
            yield session

    g.connector = connector
    original_key = g._catalog_key

    async def key(*args):
        value = await original_key(*args)
        if now[0] == 310:
            search_started.set()
        return value

    monkeypatch.setattr(g, "_catalog_key", key)
    monkeypatch.setattr(g, "visible_servers", AsyncMock(return_value=g.config.servers))
    now[0] = 299
    invocation = asyncio.create_task(invoke_read(g, tool))
    searching = None
    try:
        await asyncio.wait_for(opened.wait(), 2)
        now[0] = 310
        searching = asyncio.create_task(g.search("alice", "*", 10))
        await asyncio.wait_for(search_started.wait(), 2)
        release.set()
        await asyncio.wait_for(asyncio.gather(invocation, searching), 2)
        assert catalog.listings == ["alice", "alice"]
        assert catalog.calls == [("alice", "read")]
    finally:
        release.set()
        invocation.cancel()
        if searching:
            searching.cancel()
        await asyncio.gather(
            invocation, *([searching] if searching else []), return_exceptions=True
        )


async def test_search_refresh_does_not_block_invoke_with_valid_snapshot(catalog, monkeypatch):
    g = catalog.gateway
    now = [0]
    g.search_cache.clock = lambda: now[0]
    tool = (await g.search("alice", "*", 10))["tools"][0]
    refreshing, release = asyncio.Event(), asyncio.Event()
    original = g.tool_loader.load

    async def load(session):
        refreshing.set()
        await release.wait()
        return await original(session)

    monkeypatch.setattr(g.tool_loader, "load", load)
    now[0] = 31
    searching = asyncio.create_task(g.search("alice", "*", 10))
    try:
        await asyncio.wait_for(refreshing.wait(), 2)
        await asyncio.wait_for(invoke_read(g, tool), 2)
        assert not searching.done()
        assert catalog.calls == [("alice", "read")]
        assert catalog.listings == ["alice"]
    finally:
        release.set()
        await searching


async def test_expired_snapshot_waits_for_inflight_refresh_instead_of_serving_stale():
    now = [0]
    cache = SearchCatalogCache(ttl=30, retention_ttl=300, clock=lambda: now[0])
    old = SearchCatalog.build("old", [])
    fresh = SearchCatalog.build("fresh", [])
    refreshing, release = asyncio.Event(), asyncio.Event()
    calls = 0

    async def load():
        nonlocal calls
        calls += 1
        if calls == 1:
            return old
        refreshing.set()
        await release.wait()
        return fresh

    await cache.get("key", load)
    now[0] = 31
    search = asyncio.create_task(cache.get("key", load))
    await refreshing.wait()
    now[0] = 300
    invoke = asyncio.create_task(cache.get("key", load, max_age=300))
    try:
        await asyncio.sleep(0)
        assert not invoke.done()
        release.set()
        assert await invoke is fresh
        assert await search is fresh
        assert calls == 2
    finally:
        release.set()
        await asyncio.gather(invoke, search, return_exceptions=True)


async def test_rotation_during_background_indexing_is_not_cached(catalog, tmp_path, monkeypatch):
    from mcp_gateway.tools.indexer import build_catalog

    token = tmp_path / "token"
    token.write_text("first")
    cfg = GatewayConfig(
        servers=catalog.gateway.config.servers,
        auth_profiles={
            "public": AuthProfile(mode="per_user_token", user_token_files={"alice": token})
        },
    )
    g = Gateway(cfg, connector=catalog.gateway.connector)

    async def build(*args):
        token.write_text("second")
        return await build_catalog(*args)

    monkeypatch.setattr("mcp_gateway.service.build_catalog", build)
    result = await g.search("alice", "*", 1)
    assert result["tools"] == []
    assert result["unavailable_servers"][0]["error"] == "connection_changed_search_again"
    assert not g.search_cache.entries


async def test_equal_catalogs_share_data_after_separate_user_fetches(catalog, monkeypatch):
    from unittest.mock import AsyncMock

    from mcp_gateway.tools.indexer import build_catalog

    build = AsyncMock(wraps=build_catalog)
    monkeypatch.setattr("mcp_gateway.service.build_catalog", build)
    g = catalog.gateway
    results = await asyncio.gather(g.search("alice", "*", 10), g.search("bob", "*", 10))
    assert all(r["tools"] for r in results)
    assert sorted(catalog.contacts) == ["alice", "bob"]
    assert sorted(catalog.listings) == ["alice", "bob"]
    assert build.await_count == 1
    entries = list(g.search_cache.entries.values())
    assert entries[0][1] is entries[1][1]
    assert g.search_cache.size == entries[0][1].size_bytes
    assert g.restricted(CapabilitySelection()).catalog_pool is g.catalog_pool


async def test_shared_content_does_not_renew_another_users_invoke_ttl(catalog):
    g = catalog.gateway
    now = [0]
    g.search_cache.clock = lambda: now[0]
    tool = (await g.search("alice", "*", 10))["tools"][0]
    now[0] = 290
    await g.search("bob", "*", 10)
    now[0] = 301
    await invoke_read(g, tool, owner="bob")
    assert catalog.listings == ["alice", "bob"]
    await invoke_read(g, tool, owner="alice")
    assert catalog.listings == ["alice", "bob", "alice"]


async def test_one_users_private_tool_cannot_be_discovered_or_invoked_by_another(catalog):
    g = catalog.gateway
    catalog.tools = [
        catalog.tools[0].model_copy(update={"name": "private_read", "description": "Alice secret"})
    ]
    private = (await g.search("alice", "*", 10))["tools"][0]
    catalog.tools = []
    assert (await g.search("bob", "*", 10))["tools"] == []
    with pytest.raises(GatewayError, match="tool_not_found"):
        await invoke_read(g, private, owner="bob")
    assert catalog.calls == []
    # Отзыв доступа нельзя обойти даже при уже готовом общем индексе.
    access.revoke_access("alice", "alpha")
    with pytest.raises(GatewayError, match="tool_not_found"):
        await invoke_read(g, private)


@pytest.mark.parametrize(
    "change",
    [
        {"description": "Different private description"},
        {"inputSchema": {"type": "object", "required": ["new"]}},
        {"outputSchema": {"type": "object", "required": ["result"]}},
        {"annotations": ToolAnnotations(readOnlyHint=False)},
    ],
)
async def test_personalized_metadata_never_reuses_other_users_index(catalog, change):
    g = catalog.gateway
    alice = (await g.search("alice", "*", 10))["tools"][0]
    catalog.tools[0] = catalog.tools[0].model_copy(update=change)
    bob = (await g.search("bob", "*", 10))["tools"][0]
    entries = list(g.search_cache.entries.values())
    assert entries[0][1] is not entries[1][1]
    assert alice != bob
    if "annotations" in change:
        with pytest.raises(GatewayError, match="write_execution_disabled"):
            await invoke_read(g, bob, owner="bob")
        assert catalog.calls == []


async def test_other_users_index_cannot_mask_upstream_failure(catalog):
    g = catalog.gateway
    await g.search("alice", "*", 10)
    catalog.fail = True
    result = await g.search("bob", "*", 10)
    assert result["tools"] == []
    assert result["unavailable_servers"][0]["error"] == "upstream_unavailable"
    assert len(g.search_cache.entries) == 1


async def test_shared_catalog_budget_releases_bytes_only_after_last_binding(monkeypatch):
    first = SearchCatalog.build("first", [Tool(name="read", inputSchema={})])
    second = SearchCatalog.build("other", [Tool(name="read", inputSchema={})])
    monkeypatch.setattr(
        "mcp_gateway.tools.search_cache.MAX_CACHE_BYTES", max(first.size_bytes, second.size_bytes)
    )
    cache = SearchCatalogCache(max_entries=3)

    async def load_first():
        return first

    async def load_second():
        return second

    for owner in ["alice", "bob", "carol"]:
        await cache.get(owner, load_first)
    assert len(cache.entries) == 3
    assert cache.size == first.size_bytes
    cache._remove("alice")
    assert cache.size == first.size_bytes
    await cache.get("dave", load_second)
    assert list(cache.entries) == ["dave"]
    assert cache.size == second.size_bytes
    assert cache.references == {id(second): 1}


async def test_replacing_last_shared_binding_preserves_byte_accounting():
    cache = SearchCatalogCache(max_entries=1)
    value = SearchCatalog.build("test", [Tool(name="read", inputSchema={})])

    async def load():
        return value

    for owner in ["alice", "bob", "alice"]:
        await cache.get(owner, load)
        assert list(cache.entries) == [owner]
        assert cache.size == value.size_bytes
        assert cache.references == {id(value): 1}


async def test_expiry_is_exact_between_periodic_sweeps():
    from unittest.mock import AsyncMock

    now = [0]
    cache = SearchCatalogCache(ttl=0.1, retention_ttl=0.1, clock=lambda: now[0])
    value = SearchCatalog.build("test", [])
    load = AsyncMock(return_value=value)
    await cache.get("key", load)
    now[0] = 0.1
    await cache.get("key", load)
    assert load.await_count == 2
    assert len(cache.entries) == 1
    assert cache.size == value.size_bytes


async def test_search_releases_mcp_connection_during_indexing(catalog, monkeypatch):
    from mcp_gateway.tools.indexer import build_catalog

    g = catalog.gateway
    g.connections = asyncio.Semaphore(1)
    entered, release = asyncio.Event(), asyncio.Event()

    async def build(*args):
        entered.set()
        await release.wait()
        return await build_catalog(*args)

    monkeypatch.setattr("mcp_gateway.service.build_catalog", build)
    searching = asyncio.create_task(g.search("alice", "*", 1))
    try:
        await asyncio.wait_for(entered.wait(), 2)
        await asyncio.wait_for(g.connections.acquire(), 1)
        g.connections.release()
    finally:
        release.set()
        await searching


async def test_cache_wait_timeout_preserves_loader_and_its_result():
    from mcp_gateway.tools.search_cache import CatalogWaitTimeout

    cache = SearchCatalogCache()
    ready, release = asyncio.Event(), asyncio.Event()
    expected = SearchCatalog.build("alpha", [])
    calls = 0

    async def load():
        nonlocal calls
        calls += 1
        ready.set()
        await release.wait()
        return expected

    owner = asyncio.create_task(cache.get("key", load))
    await ready.wait()
    try:
        with pytest.raises(CatalogWaitTimeout):
            await cache.get("key", load, wait_timeout=0.01)
        assert not owner.done()
        assert "key" not in cache.entries
        assert cache.locks["key"][0].locked()
        assert cache.locks["key"][1] == 1
        release.set()
        assert await owner is expected
        assert await cache.get("key", load, wait_timeout=0) is expected
        assert calls == 1
        assert not cache.locks
    finally:
        release.set()
        await owner
