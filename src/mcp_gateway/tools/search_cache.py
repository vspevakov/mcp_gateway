"""Общий неизменяемый каталог с разной допустимой давностью для поиска и вызовов."""

import asyncio
import hashlib
import hmac
import json
import math
import secrets
import time
from collections import OrderedDict
from dataclasses import dataclass

from mcp_gateway.tools.search import SearchCatalog

MAX_CACHE_BYTES = 16 * 1024 * 1024


class CatalogWaitTimeout(TimeoutError):
    """Ожидание чужой загрузки исчерпало бюджет расширяемого поиска."""


@dataclass(frozen=True, slots=True)
class CatalogSnapshot:
    catalog: SearchCatalog
    loaded_at: float

    def is_fresh(self, now, max_age):
        return now < self.loaded_at + max_age


class SearchCatalogCache:
    def __init__(self, ttl=30, max_entries=4096, *, retention_ttl=None, clock=time.monotonic):
        if not math.isfinite(ttl) or ttl < 0 or type(max_entries) is not int or max_entries < 1:
            raise ValueError("invalid_search_cache_settings")
        retention_ttl = ttl if retention_ttl is None else retention_ttl
        if not math.isfinite(retention_ttl) or retention_ttl < 0:
            raise ValueError("invalid_catalog_retention_ttl")
        self.retention_ttl = max(ttl, retention_ttl)
        self.ttl = ttl
        self.max_entries = max_entries
        self.clock = clock
        self.entries = OrderedDict()
        self.locks = {}
        self.size = 0
        self.references = {}
        self.next_sweep = None
        self.secret = secrets.token_bytes(32)

    def credential_digest(self, headers):
        # В кеше нет токенов; HMAC не позволяет проверять догадки о секрете по ключу.
        value = json.dumps(headers, sort_keys=True).encode()
        return hmac.new(self.secret, value, hashlib.sha256).digest()

    def _remove(self, key):
        _, catalog, size = self.entries.pop(key)
        identity = id(catalog)
        users = self.references[identity] - 1
        if users:
            self.references[identity] = users
        else:
            del self.references[identity]
            self.size -= size

    def _read(self, key, max_age):
        now = self.clock()
        # Полная уборка не должна обходить тысячи привязок при каждом cache hit.
        if self.next_sweep is None or now >= self.next_sweep:
            for expired in [
                k
                for k, (loaded, _, _) in self.entries.items()
                if loaded + self.retention_ttl <= now
            ]:
                self._remove(expired)
            self.next_sweep = now + 1
        if key not in self.entries:
            return None
        loaded_at = self.entries[key][0]
        # Свежесть запрошенной записи проверяется всегда, независимо от фоновой уборки.
        if loaded_at + self.retention_ttl <= now:
            self._remove(key)
            return None
        if loaded_at + max_age <= now:
            return None
        self.entries.move_to_end(key)
        loaded_at, catalog, _ = self.entries[key]
        return CatalogSnapshot(catalog, loaded_at)

    async def get(self, key, load, *, max_age=None, wait_timeout=None):
        return (
            await self.get_snapshot(key, load, max_age=max_age, wait_timeout=wait_timeout)
        ).catalog

    def publish(self, key, snapshot):
        """Publish only after identity validation. Never replace a newer snapshot."""
        current = self.entries.get(key)
        if not self.retention_ttl or (current and current[0] > snapshot.loaded_at):
            return
        catalog = snapshot.catalog
        # Свежая загрузка заменяет прежний снимок для поиска и invoke сразу.
        if key in self.entries:
            self._remove(key)
        size = catalog.size_bytes
        if size <= MAX_CACHE_BYTES:
            while self.entries and (
                len(self.entries) >= self.max_entries
                or self.size + (0 if id(catalog) in self.references else size) > MAX_CACHE_BYTES
            ):
                self._remove(next(iter(self.entries)))
            self.entries[key] = (snapshot.loaded_at, catalog, size)
            identity = id(catalog)
            if identity not in self.references:
                self.size += size
            self.references[identity] = self.references.get(identity, 0) + 1

    async def get_snapshot(self, key, load, *, max_age=None, wait_timeout=None, defer_store=False):
        max_age = self.ttl if max_age is None else max_age
        if not math.isfinite(max_age) or max_age < 0:
            raise ValueError("invalid_catalog_max_age")
        if wait_timeout is not None and (not math.isfinite(wait_timeout) or wait_timeout < 0):
            raise ValueError("invalid_catalog_wait_timeout")
        if self.retention_ttl == 0:
            catalog = await load()
            return CatalogSnapshot(catalog, self.clock())
        # Годный для invoke снимок доступен, даже если поиск уже обновляет его.
        cached = self._read(key, max_age)
        if cached is not None:
            return cached
        # Ожидающие запросы делят блокировку; отмена владельца позволяет повторить загрузку.
        lock, users = self.locks.get(key, (asyncio.Lock(), 0))
        self.locks[key] = (lock, users + 1)
        acquired = False
        try:
            waiting = asyncio.timeout(wait_timeout)
            try:
                async with waiting:
                    await lock.acquire()
                acquired = True
            except TimeoutError:
                if waiting.expired():
                    raise CatalogWaitTimeout from None
                raise
            cached = self._read(key, max_age)
            if cached is not None:
                return cached
            catalog = await load()
            if not isinstance(catalog, SearchCatalog):
                raise TypeError("Search cache requires an immutable SearchCatalog")
            snapshot = CatalogSnapshot(catalog, self.clock())
            if not defer_store:
                self.publish(key, snapshot)
            return snapshot
        finally:
            if acquired:
                lock.release()
            _, users = self.locks[key]
            if users == 1:
                del self.locks[key]
            else:
                self.locks[key] = (lock, users - 1)
