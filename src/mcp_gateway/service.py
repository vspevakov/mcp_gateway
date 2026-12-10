"""Поиск инструментов MCP, проверка доступа и выполнение разрешённых операций."""

import asyncio
import hashlib
import json
import math
import re
from contextlib import AsyncExitStack, asynccontextmanager, nullcontext
from copy import copy
from dataclasses import replace

from gateway_common.responses import bounded_result
from mcp_gateway import access_repository
from mcp_gateway.schema_validation import validate_instance
from mcp_gateway.session_pool import SessionPool
from mcp_gateway.tools.catalog_pool import CatalogPool
from mcp_gateway.tools.indexer import build_catalog
from mcp_gateway.tools.loader import ToolCatalogLoader
from mcp_gateway.tools.naming import public_name
from mcp_gateway.tools.search import SearchWeights, rank_catalogs
from mcp_gateway.tools.search_cache import CatalogSnapshot, CatalogWaitTimeout, SearchCatalogCache
from mcp_gateway.tools.server_search import (
    SERVER_BATCH_SIZE,
    search_plan,
    sufficient_matches,
    tied_boundary,
)
from mcp_gateway.tools.skill_loader import SkillLoader
from mcp_gateway.tools.skill_resources import read_manifest
from mcp_gateway.upstream import (
    GatewayError,
    ValidatedClientSession,
    approval_identity,
    async_headers_for,
    connect,
)

# Защитные лимиты Gateway, а не требования протокола MCP.
DEFAULT_MAX_CONCURRENT_CONNECTIONS = 16  # Запасное значение, если лимит не задан в .env/окружении.
MAX_CONCURRENT_SEARCHES = 4  # Максимум одновременно опрашиваемых MCP в одном поиске.
# Cached snapshots that went stale before dispatch. After this many, invoke loads its own
# catalog: concurrent searches may otherwise keep republishing snapshots that expire again.
MAX_STALE_INVOKE_RETRIES = 2


def prepared_arguments(reply):
    """Accept only arguments. The catalog alone selects the write tool."""
    payload = reply.structuredContent
    if reply.isError or not isinstance(payload, dict) or set(payload) != {"arguments"}:
        raise GatewayError("approval_preparation_failed")
    arguments = payload["arguments"]
    if not isinstance(arguments, dict):
        raise GatewayError("approval_preparation_failed")
    if len(json.dumps(arguments, ensure_ascii=False, allow_nan=False).encode()) > 32768:
        raise GatewayError("arguments_too_large")
    return arguments


class Gateway:
    def __init__(
        self,
        config,
        *,
        connector=connect,
        session_idle_seconds=15,
        disabled_servers=(),
        disabled_skills=(),
        max_concurrent_connections=DEFAULT_MAX_CONCURRENT_CONNECTIONS,
        search_cache_ttl_seconds=30,
        search_cache_max_entries=4096,
        invoke_catalog_ttl_seconds=300,
        search_name_weight=4.0,
        search_description_weight=1.0,
    ):
        self.config, self.connector = config, connector
        self.search_weights = SearchWeights(search_name_weight, search_description_weight)
        self.tool_loader = ToolCatalogLoader()
        self.catalog_pool = CatalogPool()
        self.skill_loader = SkillLoader()
        self.invoke_catalog_ttl_seconds = invoke_catalog_ttl_seconds
        self.search_cache = SearchCatalogCache(
            search_cache_ttl_seconds,
            search_cache_max_entries,
            retention_ttl=invoke_catalog_ttl_seconds,
        )
        if type(max_concurrent_connections) is not int or max_concurrent_connections < 1:
            raise ValueError("max_concurrent_connections must be a positive integer")
        self.max_concurrent_connections = max_concurrent_connections
        self.sessions = SessionPool(max_concurrent_connections, session_idle_seconds)
        self.approval_capacity = min(8, max_concurrent_connections)
        self.approval_tasks = {}
        self.approval_schedule_lock = asyncio.Lock()
        self.approval_ready = asyncio.Event()
        self.approval_retry_at = 0.0
        self.approval_retry_delay = 0.0
        self.connections = asyncio.Semaphore(max_concurrent_connections)
        enabled = [server for server in config.servers if server.enabled]
        default = (
            (max_concurrent_connections + 1) // 2
            if len(enabled) > 1
            else max_concurrent_connections
        )
        ceiling = (
            max(1, max_concurrent_connections - 1)
            if len(enabled) > 1
            else max_concurrent_connections
        )
        self.server_connections = {
            server.id: asyncio.Semaphore(min(server.max_concurrent_connections or default, ceiling))
            for server in enabled
        }
        self.disabled_servers = frozenset(disabled_servers)
        self.disabled_skills = frozenset(disabled_skills)

    def restricted(self, selection):
        """Создать вариант Gateway с дополнительными ограничениями текущего запуска."""
        # Кэши и оба уровня лимитов общие для всех запросов процесса.
        result = copy(self)
        result.disabled_servers = self.disabled_servers | set(selection.disabled_servers)
        result.disabled_skills = self.disabled_skills | set(selection.disabled_skills)
        return result

    @asynccontextmanager
    async def connection_slot(self, server):
        # Ожидание занятого MCP не расходует общий слот.
        async with self.server_connections.get(server.id, nullcontext()), self.connections:
            yield

    @asynccontextmanager
    async def _session(
        self, server, profile, owner, *, expected_key=None, read_headers=None, **options
    ):
        # Write-capable sessions and injected connectors retain single-call lifetimes.
        if options or self.connector is not connect or not self.sessions.idle_seconds:
            if self.connector is connect and read_headers is not None:
                options["read_headers"] = read_headers
            async with self.connector(server, profile, owner, **options) as session:
                yield session
            return
        headers = read_headers
        if headers is None:
            headers = await async_headers_for(profile, owner, server.endpoint, server.ca_file)
        key = self._session_key(server, owner, headers)
        if expected_key is not None and key != expected_key:
            self.sessions.invalidate(owner, server.id, keep=key)
            raise GatewayError("connection_changed_search_again")
        try:
            async with self.sessions.lease(
                key, lambda: connect(server, profile, owner, read_headers=headers)
            ) as session:
                yield session
        except (GatewayError, TimeoutError):
            raise
        except Exception:  # noqa: BLE001 -- never expose SDK transport diagnostics
            raise GatewayError("upstream_unavailable") from None

    def enabled_for_run(self, server):
        """Проверить, включён ли сервер в каталоге и в текущем запуске."""
        return server.enabled and server.id not in self.disabled_servers

    async def visible(self, server, owner):
        """Проверить доступ пользователя к одному MCP по актуальным назначениям в PostgreSQL."""
        return self.enabled_for_run(server) and await access_repository.async_has_access(
            owner, server.id
        )

    async def visible_servers(self, owner):
        """Отобрать доступные пользователю серверы без отдельного запроса БД на каждый MCP."""
        # Получаем разрешённые MCP одним запросом в БД до обращения к внешним серверам.
        allowed = set(await access_repository.async_list_allowed_mcp(owner))
        return tuple(s for s in self.config.servers if self.enabled_for_run(s) and s.id in allowed)

    def catalog_digest(self, servers):
        """Версия видимого агенту каталога не включает скрытые серверы и их настройки."""
        profiles = {s.auth_profile for s in servers}
        return self.config.model_copy(
            update={
                "servers": tuple(sorted(servers, key=lambda s: s.id)),
                "auth_profiles": {
                    k: v for k, v in self.config.auth_profiles.items() if k in profiles
                },
            }
        ).digest

    @staticmethod
    def can_invoke(server, tool):
        """Определить, допускается ли вызов только для чтения; права пользователя проверяются отдельно."""
        if tool.name in server.write_tools or tool.name in server.approval_tools:
            return False
        return bool(
            server.trust_read_only_annotations
            and tool.annotations
            and tool.annotations.readOnlyHint is True
        )

    @classmethod
    def tool_view(cls, server, tool):
        """Подготовить описание инструмента и схему аргументов для агента."""
        return {
            "name": public_name(server.id, tool.name),
            "server": server.id,
            "description": (tool.description or "")[:4000],
            "inputSchema": tool.inputSchema,
            **(
                {"outputSchema": tool.outputSchema}
                if getattr(tool, "outputSchema", None) is not None
                else {}
            ),
            "schema_hash": hashlib.sha256(
                json.dumps(tool.inputSchema, sort_keys=True).encode()
            ).hexdigest(),
            "invocable": cls.can_invoke(server, tool) or tool.name in server.approval_tools,
            "requires_approval": tool.name in server.approval_tools,
            **(
                {"blocked_reason": "write_execution_disabled"}
                if not cls.can_invoke(server, tool) and tool.name not in server.approval_tools
                else {}
            ),
        }

    bounded_result = staticmethod(bounded_result)

    async def describe_server(self, owner, server_id, offset=0, limit=20):
        """Вернуть страницу описаний инструментов разрешённого MCP для интерфейса."""
        server = next((s for s in self.config.servers if s.id == server_id), None)
        if server is None or not await self.visible(server, owner):
            raise GatewayError("server_not_found")
        result = {
            "id": server.id,
            "description": server.description,
            "status": "available",
            "tools": [],
            "tool_count": None,
            "next_offset": None,
        }
        try:
            async with (
                asyncio.timeout(self.config.search_timeout_seconds),
                self.connection_slot(server),
                self._session(
                    server, self.config.auth_profiles[server.auth_profile], owner
                ) as session,
            ):
                tools = sorted(
                    (
                        t
                        for t in await self.tool_loader.load(session)
                        if t.name not in server.approval_prepare.values()
                    ),
                    key=lambda t: t.name,
                )
        except (GatewayError, TimeoutError):
            if not await self.visible(server, owner):
                raise GatewayError("server_not_found") from None
            return {**result, "status": "unavailable"}
        if not await self.visible(server, owner):
            raise GatewayError("server_not_found")
        result["tool_count"] = len(tools)
        result["tools"] = [
            {
                "name": public_name(server.id, tool.name),
                "server": server.id,
                "description": (tool.description or "")[:4000],
                "invocable": self.can_invoke(server, tool) or tool.name in server.approval_tools,
                "requires_approval": tool.name in server.approval_tools,
                **(
                    {"blocked_reason": "write_execution_disabled"}
                    if not self.can_invoke(server, tool) and tool.name not in server.approval_tools
                    else {}
                ),
            }
            for tool in tools[offset : offset + limit]
        ]
        # Убираем лишние инструменты, чтобы длинные описания не превысили лимит ответа.
        while len(json.dumps(result, ensure_ascii=False).encode()) > 64000 and result["tools"]:
            result["tools"].pop()
        after = offset + len(result["tools"])
        result["next_offset"] = after if after < len(tools) else None
        return self.bounded_result(result)

    async def search_skills(self, owner, query, limit):
        """Найти описания skills только на разрешённых пользователю MCP-серверах."""
        # Фильтруем по правам до запросов к MCP: запрещённые серверы не опрашиваем.
        visible_servers = await self.visible_servers(owner)
        words = set(re.findall(r"\w+", query.casefold()))
        local_limit = asyncio.Semaphore(MAX_CONCURRENT_SEARCHES)

        async def scan(server):
            try:
                async with (
                    asyncio.timeout(self.config.search_timeout_seconds),
                    local_limit,
                    self.connection_slot(server),
                    self._session(
                        server, self.config.auth_profiles[server.auth_profile], owner
                    ) as session,
                ):
                    skills = await self.skill_loader.list_available(
                        session, server.skill_manifest_sha256
                    )
                found = []
                for skill in skills:
                    if public_name(server.id, skill.id) in self.disabled_skills:
                        continue
                    text = f"{server.id} {skill.id} {skill.description}".casefold()
                    # Оценка — число слов запроса, найденных как подстроки; это не поиск по смыслу.
                    score = sum(word in text for word in words)
                    if words and not score:
                        continue
                    found.append(
                        (
                            score,
                            {
                                "name": public_name(server.id, skill.id),
                                "server": server.id,
                                "version": skill.version,
                                "description": skill.description,
                                "sha256": skill.sha256,
                                "tools": [
                                    public_name(server.id, name)
                                    for name in skill.tools
                                    if name not in server.approval_prepare.values()
                                ],
                            },
                        )
                    )
                return found, None
            except (GatewayError, TimeoutError) as error:
                code = (
                    str(error) if isinstance(error, GatewayError) else "discovery_deadline_expired"
                )
                return [], {"server": server.id, "error": code}

        scans = await asyncio.gather(
            *(scan(server) for server in visible_servers if server.skill_manifest_sha256)
        )
        still_visible = {s.id for s in await self.visible_servers(owner)}
        scans = [
            scan
            for s, scan in zip((s for s in visible_servers if s.skill_manifest_sha256), scans)
            if s.id in still_visible
        ]
        visible_servers = tuple(s for s in visible_servers if s.id in still_visible)
        found = [item for matches, _ in scans for item in matches]
        selected = [
            item
            for _, item in sorted(found, key=lambda p: (-p[0], p[1]["name"], p[1]["version"]))[
                :limit
            ]
        ]
        return self.bounded_result(
            {
                "skills": selected,
                "unavailable_servers": [error for _, error in scans if error],
                "config_digest": self.catalog_digest(visible_servers),
            }
        )

    async def load_skill(self, owner, name, version, sha256, config_digest):
        """Загрузить инструкции skill, проверив доступ, версию и целостность содержимого."""
        server = next(
            (
                s
                for s in self.config.servers
                if name.startswith(s.id + "__") and s.skill_manifest_sha256
            ),
            None,
        )
        if server is None or not await self.visible(server, owner) or name in self.disabled_skills:
            raise GatewayError("skill_not_found")
        visible_servers = await self.visible_servers(owner)
        if config_digest != self.catalog_digest(visible_servers):
            raise GatewayError("gateway_config_changed_search_again")
        async with (
            asyncio.timeout(server.timeout_seconds),
            self.connection_slot(server),
            self._session(server, self.config.auth_profiles[server.auth_profile], owner) as session,
        ):
            manifest = await read_manifest(session, server.skill_manifest_sha256)
            skill_id = next(
                (s.id for s in manifest.skills if public_name(server.id, s.id) == name), None
            )
            if skill_id is None:
                raise GatewayError("skill_not_found")
            loaded = await self.skill_loader.load(session, manifest, skill_id, version, sha256)
            skill, instructions = loaded.skill, loaded.instructions
        if not await self.visible(server, owner):
            raise GatewayError("skill_not_found")
        return self.bounded_result(
            {
                "name": name,
                "server": server.id,
                "id": skill.id,
                "content_uri": skill.content_uri,
                "version": version,
                "sha256": sha256,
                "instructions": instructions,
                "description": skill.description,
                "tool_names": [
                    name for name in skill.tools if name not in server.approval_prepare.values()
                ],
                "config_digest": self.catalog_digest(visible_servers),
            }
        )

    async def load_server_skill(self, owner, server_id):
        """Загрузить единственную инструкцию выбранного MCP из одобренных ресурсов."""
        visible_servers = await self.visible_servers(owner)
        server = next((s for s in visible_servers if s.id == server_id), None)
        if server is None or not server.skill_manifest_sha256:
            raise GatewayError("skill_not_found")
        async with (
            asyncio.timeout(server.timeout_seconds),
            self.connection_slot(server),
            self._session(server, self.config.auth_profiles[server.auth_profile], owner) as session,
        ):
            manifest = await read_manifest(session, server.skill_manifest_sha256)
            if not manifest.skills:
                raise GatewayError("skill_not_found")
            if len(manifest.skills) != 1:
                raise GatewayError("expected_single_server_skill")
            (skill,) = manifest.skills
            if public_name(server.id, skill.id) in self.disabled_skills:
                raise GatewayError("skill_not_found")
            loaded = await self.skill_loader.load(
                session, manifest, skill.id, skill.version, skill.sha256
            )
        return await self._skill_result(owner, server, loaded, visible_servers)

    async def _skill_result(self, owner, server, loaded, visible_servers):
        skill, instructions = loaded.skill, loaded.instructions
        if not await self.visible(server, owner):
            raise GatewayError("skill_not_found")
        return self.bounded_result(
            {
                "name": public_name(server.id, skill.id),
                "server": server.id,
                "id": skill.id,
                "content_uri": skill.content_uri,
                "version": skill.version,
                "sha256": skill.sha256,
                "instructions": instructions,
                "description": skill.description,
                "tool_names": [
                    name for name in skill.tools if name not in server.approval_prepare.values()
                ],
                "config_digest": self.catalog_digest(visible_servers),
            }
        )

    async def _approval_identity(self, server, owner):
        # Stable across workers/restarts, unlike the process-local catalog HMAC.
        profile = self.config.auth_profiles[server.auth_profile]
        headers = (
            await async_headers_for(profile, owner, server.endpoint, server.ca_file)
            if profile.mode != "none"
            else {}
        )
        return approval_identity(headers)

    async def _managed_snapshot(self, server, owner):
        """Pin one managed identity to this attempt only. Rechecks always fetch live headers."""
        profile = self.config.auth_profiles[server.auth_profile]
        if not profile.managed_connection:
            return await self._catalog_key(server, owner), None
        headers = await async_headers_for(profile, owner, server.endpoint, server.ca_file)
        return self._track_key(server, owner, headers), headers

    async def _catalog_key(self, server, owner):
        profile = self.config.auth_profiles[server.auth_profile]
        headers = (
            await async_headers_for(profile, owner, server.endpoint, server.ca_file)
            if getattr(profile, "mode", "none") != "none"
            else {}
        )
        return self._track_key(server, owner, headers)

    def _track_key(self, server, owner, headers):
        key = self._session_key(server, owner, headers)
        self.sessions.invalidate(owner, server.id, keep=key)
        return key

    def _session_key(self, server, owner, headers):
        return (owner, server.id, self.config.digest, self.search_cache.credential_digest(headers))

    async def _load_catalog(self, server, owner, session, key):
        tools = await self.tool_loader.load(session)
        return await self._prepare_catalog(server, owner, tools, key)

    async def _prepare_catalog(self, server, owner, tools, key):
        catalog = await self.catalog_pool.get(server.id, tools, build_catalog)
        # Не сохраняем снимок, если учётные данные изменились при загрузке или индексации.
        if await self._catalog_key(server, owner) != key:
            raise GatewayError("connection_changed_search_again")
        return catalog

    async def _search_catalog(self, server, owner, *, load_timeout=None):
        """Переиспользовать каталог пользователя, но не права и не результат поиска."""
        key, headers = await self._managed_snapshot(server, owner)

        async def load():
            # Очередь соединений ограничена общим deadline запроса, а не бюджетом MCP.
            async with self.connection_slot(server):
                budget = asyncio.timeout(load_timeout)
                try:
                    async with (
                        budget,
                        self._session(
                            server,
                            self.config.auth_profiles[server.auth_profile],
                            owner,
                            expected_key=key,
                            read_headers=headers,
                        ) as session,
                    ):
                        tools = await self.tool_loader.load(session)
                except TimeoutError:
                    if budget.expired():
                        raise GatewayError("discovery_server_timeout") from None
                    raise
            # Индексация не занимает слот MCP-соединения после получения всех страниц.
            return await self._prepare_catalog(server, owner, tools, key)

        try:
            return await self.search_cache.get(key, load, wait_timeout=load_timeout)
        except CatalogWaitTimeout:
            raise GatewayError("discovery_cache_wait_timeout") from None

    async def search(self, owner, query, limit, *, exhaustive=False):
        """Сначала выбрать MCP по описаниям, затем искать tools с расширением охвата."""
        visible_servers = await self.visible_servers(owner)
        servers = {server.id: server for server in visible_servers}
        plan, strategy = search_plan(visible_servers, query, exhaustive)
        local_limit = asyncio.Semaphore(MAX_CONCURRENT_SEARCHES)
        deadline = asyncio.get_running_loop().time() + self.config.search_timeout_seconds
        # Оставляем время последующим группам, если один из первых MCP завис.
        load_timeout = (
            self.config.search_timeout_seconds / math.ceil(len(plan) / SERVER_BATCH_SIZE)
            if strategy == "routed"
            else None
        )

        async def scan(server):
            try:
                if asyncio.get_running_loop().time() >= deadline:
                    raise TimeoutError
                async with asyncio.timeout_at(deadline), local_limit:
                    catalog = await self._search_catalog(server, owner, load_timeout=load_timeout)
                if server.approval_prepare:
                    internal = set(server.approval_prepare.values())
                    catalog = replace(
                        catalog, tools=tuple(t for t in catalog.tools if t.name not in internal)
                    )
                return catalog, None
            except (GatewayError, TimeoutError) as error:
                code = (
                    str(error) if isinstance(error, GatewayError) else "discovery_deadline_expired"
                )
                return None, {"server": server.id, "error": code}

        catalogs, unavailable, queried = [], [], []
        hits = []
        stop_reason = strategy
        batch_size = SERVER_BATCH_SIZE if strategy == "routed" else max(1, len(plan))
        for offset in range(0, len(plan), batch_size):
            if offset and asyncio.get_running_loop().time() >= deadline:
                stop_reason = "deadline"
                break
            batch = plan[offset : offset + batch_size]
            queried.extend(hit.server.id for hit in batch)
            results = await asyncio.gather(*(scan(hit.server) for hit in batch))
            catalogs.extend(catalog for catalog, _ in results if catalog is not None)
            unavailable.extend(failure for _, failure in results if failure is not None)
            hits = rank_catalogs(catalogs, query, limit, weights=self.search_weights)
            if strategy == "routed":
                stop_reason = "exhausted"
                # Равные оценки на границе группы означают неопределённый выбор сервера.
                if sufficient_matches(hits, query, servers) and not tied_boundary(
                    plan, len(queried)
                ):
                    stop_reason = "tool_match"
                    break
        # Access can be revoked while discovery is waiting on upstream servers.
        still_visible = {s.id for s in await self.visible_servers(owner)}
        visible_servers = tuple(s for s in visible_servers if s.id in still_visible)
        catalogs = [c for c in catalogs if c.server_id in still_visible]
        unavailable = [f for f in unavailable if f["server"] in still_visible]
        queried = [s for s in queried if s in still_visible]
        hits = rank_catalogs(catalogs, query, limit, weights=self.search_weights)
        counts = {catalog.server_id: len(catalog.tools) for catalog in catalogs}
        failed = {failure["server"] for failure in unavailable}
        selected = [hit.tool.view(servers[hit.tool.server_id]) for hit in hits]
        result = {
            "tools": selected,
            "servers": [
                {
                    "id": server.id,
                    "status": (
                        "available"
                        if server.id in counts
                        else "unavailable"
                        if server.id in failed
                        else "not_searched"
                    ),
                    "tool_count": counts.get(server.id),
                    "skill_lookup": bool(server.skill_manifest_sha256),
                    "description": server.description,
                }
                for server in visible_servers
            ],
            "unavailable_servers": unavailable,
            "config_digest": self.catalog_digest(visible_servers),
            "search_scope": {
                "queried_servers": queried,
                "exhaustive": len(queried) == len(visible_servers),
                "stop_reason": stop_reason,
            },
        }
        if len(json.dumps(result, ensure_ascii=False).encode()) > 65536:
            raise GatewayError("search_result_too_large")
        return result

    async def invoke(
        self,
        owner,
        name,
        arguments,
        schema_hash,
        config_digest,
        *,
        conversation=None,
        approved=False,
        credential_digest=None,
        outcome=None,
        reserved_server=None,
    ):
        """Проверить доступ и аргументы, подготовить подтверждение либо выполнить вызов."""
        # Адрес сервера, пользователя и секреты определяет Gateway, а не аргументы модели.
        visible = await self.visible_servers(owner)
        server = next((s for s in visible if name.startswith(s.id + "__")), None)
        if server is None:
            raise GatewayError("tool_not_found")
        # Existing cards carry a catalog hash. Only new stored approvals use
        # the target-specific digest. Discovery still validates the whole catalog.
        target_digest = "server-v1:" + self.catalog_digest((server,))
        expected = (
            target_digest
            if approved and config_digest.startswith("server-v1:")
            else self.catalog_digest(visible)
        )
        if config_digest != expected:
            raise GatewayError("gateway_config_changed_search_again")
        if len(json.dumps(arguments, ensure_ascii=False).encode()) > 32768:
            raise GatewayError("arguments_too_large")
        # Check the current reader annotation and writer schema before preparation.
        refresh_prepare = any(
            public_name(server.id, writer) == name for writer in server.approval_prepare
        )
        stale_retries = 0
        while True:
            async with AsyncExitStack() as stack:
                key, headers = await self._managed_snapshot(server, owner)
                identity = approval_identity(headers) if headers is not None else None
                if approved and credential_digest != (
                    identity
                    if identity is not None
                    else await self._approval_identity(server, owner)
                ):
                    raise GatewayError("connection_changed_search_again")
                session = None

                async def open_session(key=key, headers=headers):
                    async with asyncio.timeout(server.timeout_seconds):
                        if reserved_server is not server:
                            await stack.enter_async_context(self.connection_slot(server))
                        return await stack.enter_async_context(
                            self._session(
                                server,
                                self.config.auth_profiles[server.auth_profile],
                                owner,
                                expected_key=key,
                                read_headers=headers,
                                **({"approved_digest": credential_digest} if approved else {}),
                            )
                        )

                loaded = False
                # This attempt fetched its own catalog. It is as fresh as this call allows,
                # even if loading or validation outlasted the TTL. Retrying would loop forever.
                fetched = False

                async def load(key=key, managed=headers is not None):
                    nonlocal session, loaded, fetched
                    fetched = True
                    session = await open_session()
                    if managed:
                        # Keep the catalog private until the final live version check.
                        tools = await self.tool_loader.load(session)
                        loaded = True
                        return await self.catalog_pool.get(server.id, tools, build_catalog)
                    return await self._load_catalog(server, owner, session, key)

                # Как и поиск, ждём блокировку кеша до занятия слота соединения.
                # При cache miss загружаем и вызываем tool в одной MCP-сессии.
                async with asyncio.timeout(server.timeout_seconds):
                    if reserved_server is server:
                        # The worker owns the slot. A reader holding the cache lock may need it.
                        # Approved writes always validate against a freshly loaded catalog.
                        snapshot = CatalogSnapshot(await load(), self.search_cache.clock())
                        loaded = True
                    else:
                        snapshot = await self.search_cache.get_snapshot(
                            key,
                            load,
                            defer_store=headers is not None,
                            max_age=0
                            if approved
                            or refresh_prepare
                            or stale_retries >= MAX_STALE_INVOKE_RETRIES
                            else self.invoke_catalog_ttl_seconds,
                        )
                tool = next((t for t in snapshot.catalog.tools if t.public_name == name), None)
                if tool is None or tool.name in server.approval_prepare.values():
                    raise GatewayError("tool_not_found")
                if schema_hash != tool.schema_hash:
                    raise GatewayError("tool_schema_changed_search_again")
                needs_approval = tool.name in server.approval_tools
                if approved and not needs_approval:
                    raise GatewayError("write_execution_disabled")
                if not tool.is_invocable(server) and not needs_approval:
                    raise GatewayError("write_execution_disabled")
                input_schema = json.loads(tool.input_json)
                reader_name = server.approval_prepare.get(tool.name) if not approved else None
                if not reader_name:
                    await validate_instance(input_schema, arguments)
                if needs_approval and not approved:
                    if not conversation:
                        raise GatewayError("approval_context_required")
                    from mcp_gateway.approvals import prepare

                    digest = (
                        identity
                        if identity is not None
                        else await self._approval_identity(server, owner)
                    )
                    if (
                        identity is not None
                        and not reader_name
                        and await self._catalog_key(server, owner) != key
                    ):
                        raise GatewayError("connection_changed_search_again")
                    if reader_name:
                        reader = next(
                            (t for t in snapshot.catalog.tools if t.name == reader_name), None
                        )
                        if reader is None or not reader.is_invocable(server):
                            raise GatewayError("approval_preparation_unavailable")
                        await validate_instance(json.loads(reader.input_json), arguments)
                        if session is None:
                            session = await open_session()
                        # Managed MCP must enforce X-MCP-Connection-Version for the
                        # read-only preview. Recheck live status AFTER that read.
                        if headers is None and await self._catalog_key(server, owner) != key:
                            raise GatewayError("connection_changed_search_again")
                        if not await self.visible(server, owner):
                            raise GatewayError("tool_not_found")
                        if isinstance(session, ValidatedClientSession):
                            session.set_tool_output_schema(
                                reader.name,
                                json.loads(reader.output_json) if reader.output_json else None,
                            )
                        async with asyncio.timeout(
                            server.invoke_timeout_seconds or server.timeout_seconds
                        ):
                            reply = await session.call_tool(reader.name, arguments)
                        arguments = prepared_arguments(reply)
                        await validate_instance(input_schema, arguments)
                        if digest != await self._approval_identity(server, owner):
                            raise GatewayError("connection_changed_search_again")
                        if not await self.visible(server, owner):
                            raise GatewayError("tool_not_found")

                    if loaded:
                        self.search_cache.publish(key, snapshot)
                    return await asyncio.to_thread(
                        prepare,
                        owner,
                        conversation,
                        {
                            "name": name,
                            "arguments": arguments,
                            "schema_hash": schema_hash,
                            "config_digest": target_digest,
                            "credential_digest": digest,
                        },
                    )
                if session is None:
                    session = await open_session()
                # Проверяем и на cache hit: токен мог смениться при открытии сессии.
                if await self._catalog_key(server, owner) != key:
                    raise GatewayError("connection_changed_search_again")
                if isinstance(session, ValidatedClientSession):
                    session.set_tool_output_schema(
                        tool.name,
                        json.loads(tool.output_json) if tool.output_json is not None else None,
                    )
                # Проверяем после ожидания соединения, initialize, валидации и чтения токена.
                # TTL=0 означает свежую загрузку в этой сессии, а не нулевое время на вызов.
                if (
                    not fetched
                    and self.invoke_catalog_ttl_seconds > 0
                    and not snapshot.is_fresh(
                        self.search_cache.clock(), self.invoke_catalog_ttl_seconds
                    )
                ):
                    if headers is not None:
                        raise GatewayError("catalog_expired_search_again")
                    # Сначала закрываем сессию и освобождаем слот. Иначе загрузка под
                    # блокировкой кеша может ждать этот же слот и создать deadlock.
                    stale_retries += 1
                    continue
                # Права могли отозвать, пока запрос ждал соединения или загрузки каталога.
                if not await self.visible(server, owner):
                    raise GatewayError("tool_not_found")
                if loaded:
                    self.search_cache.publish(key, snapshot)
                # Долгое выполнение не подчиняется таймауту discovery/соединения.
                # Отмена запроса разматывает AsyncExitStack и освобождает слот.
                async with asyncio.timeout(server.invoke_timeout_seconds):
                    if outcome is not None:
                        outcome.dispatched = True
                    result = await session.call_tool(tool.name, arguments)
                data = result.model_dump(mode="json", exclude_none=True)
                response = {
                    "server": server.id,
                    "name": name,
                    "result": data,
                    **({"error": "upstream_tool_error"} if result.isError else {}),
                }
                if outcome is not None:
                    from mcp_gateway.approvals import result_status

                    outcome.status = result_status(response)
                if not await self.visible(server, owner):
                    raise GatewayError("tool_not_found")
                if len(json.dumps(data, ensure_ascii=False).encode()) > 65536:
                    raise GatewayError("tool_result_too_large")
                return response
