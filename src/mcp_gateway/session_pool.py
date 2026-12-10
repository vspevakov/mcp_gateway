"""Exclusive leases on initialized MCP sessions. All mutations run on one event loop."""

import asyncio
from contextlib import asynccontextmanager
from contextvars import Context

from gateway_common.errors import GatewayError


class _Session:
    def __init__(self, key):
        self.key = key
        self.ready = asyncio.get_running_loop().create_future()
        self.stop = asyncio.Event()
        self.retired = False
        self.timer = None

    async def run(self, context, slots):
        # MCP SDK cancel scopes must be entered and exited by the same task.
        async with slots, context as session:
            self.ready.set_result(session)
            await self.stop.wait()


class SessionPool:
    def __init__(self, capacity, idle_seconds):
        self.capacity = capacity
        self.slots = asyncio.Semaphore(capacity)
        self.idle_seconds = idle_seconds
        self.entries = set()
        self.idle = {}
        self.closed = False

    def _retire(self, entry):
        entry.retired = True
        if entry.timer is not None:
            entry.timer.cancel()
            entry.timer = None
            self.idle.pop(entry, None)
            entry.stop.set()

    def invalidate(self, owner, server, *, keep=None):
        for entry in self.entries:
            if entry.key[:2] == (owner, server) and entry.key != keep:
                self._retire(entry)

    def _finished(self, entry, task):
        self._retire(entry)
        self.entries.discard(entry)
        error = None if task.cancelled() else task.exception()
        if not entry.ready.done():
            entry.ready.set_exception(error or GatewayError("upstream_unavailable"))

    @asynccontextmanager
    async def lease(self, key, opener):
        if self.closed:
            raise GatewayError("upstream_unavailable")
        self.invalidate(*key[:2], keep=key)
        loop = asyncio.get_running_loop()
        entry = next(
            (
                e
                for e in reversed(self.idle)
                if e.key == key and not e.task.done() and e.timer.when() > loop.time()
            ),
            None,
        )
        if entry is None:
            if len(self.entries) >= self.capacity and self.idle:
                self._retire(next(iter(self.idle)))
            entry = _Session(key)
            self.entries.add(entry)
            entry.task = asyncio.create_task(entry.run(opener(), self.slots), context=Context())
            entry.task.add_done_callback(
                lambda task: self._finished(entry, task), context=Context()
            )
        else:
            del self.idle[entry]
            entry.timer.cancel()
            entry.timer = None
        try:
            session = await entry.ready
            if entry.retired or entry.task.done():
                raise GatewayError("upstream_unavailable")
            yield session
        except BaseException:
            entry.retired = True
            if entry.ready.cancelled():
                entry.task.cancel()
            raise
        finally:
            if entry.retired or entry.task.done() or self.closed:
                entry.stop.set()
            else:
                self.idle[entry] = None
                entry.timer = loop.call_later(
                    self.idle_seconds, self._retire, entry, context=Context()
                )

    async def close(self):
        self.closed = True
        entries = list(self.entries)
        for entry in entries:
            self._retire(entry)
            entry.stop.set()
            if not entry.ready.done():
                entry.task.cancel()
        await asyncio.gather(*(e.task for e in entries), return_exceptions=True)
