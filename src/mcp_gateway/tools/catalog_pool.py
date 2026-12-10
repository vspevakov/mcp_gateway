"""Разделение неизменяемых индексов после отдельной загрузки каталога каждым пользователем."""

import asyncio
import hashlib
from weakref import WeakValueDictionary

from mcp_gateway.tools.indexer import run_index_job


def catalog_digest(tools):
    digest = hashlib.sha256()
    for tool in tools:
        # Все поля, включая схемы, аннотации и полное описание. Права не входят в индекс.
        digest.update(tool.model_dump_json(exclude_none=True).encode())
        digest.update(b"\0")
    return digest.digest()


class CatalogPool:
    def __init__(self):
        # Пул не удерживает данные после удаления последних пользовательских ссылок.
        self.catalogs = WeakValueDictionary()
        self.locks = {}

    async def get(self, server_id, tools, build):
        key = (server_id, await run_index_job(catalog_digest, tools))
        cached = self.catalogs.get(key)
        if cached is not None:
            return cached
        lock, users = self.locks.get(key, (asyncio.Lock(), 0))
        self.locks[key] = (lock, users + 1)
        try:
            async with lock:
                cached = self.catalogs.get(key)
                if cached is not None:
                    return cached
                catalog = await build(server_id, tools)
                self.catalogs[key] = catalog
                return catalog
        finally:
            _, users = self.locks[key]
            if users == 1:
                del self.locks[key]
            else:
                self.locks[key] = (lock, users - 1)
