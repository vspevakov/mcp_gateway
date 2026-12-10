"""Построение ограниченного каталога вне event loop, максимум две фоновые задачи."""

import asyncio
from weakref import WeakValueDictionary

from mcp_gateway.tools.search import SearchCatalog

MAX_INDEX_WORKERS = 2
_limits = WeakValueDictionary()
_jobs = set()


async def build_catalog(server_id, tools):
    return await run_index_job(SearchCatalog.build, server_id, tools)


async def run_index_job(function, *args):
    # Объём tools предварительно ограничен ToolCatalogLoader.
    loop = asyncio.get_running_loop()
    limit = _limits.setdefault(loop, asyncio.Semaphore(MAX_INDEX_WORKERS))
    await limit.acquire()
    job = asyncio.create_task(asyncio.to_thread(function, *args))
    _jobs.add(job)

    def finished(task):
        _jobs.discard(task)
        limit.release()
        # При отмене ожидающего запроса исключение фоновой задачи тоже должно быть прочитано.
        if not task.cancelled():
            task.exception()

    job.add_done_callback(finished)
    # Отмена запроса не освобождает слот, пока реально работающий поток не завершится.
    return await asyncio.shield(job)
