"""Завершение долгого вызова при закрытии HTTP-клиента.

Stateless JSON-транспорт MCP SDK сам не отменяет tools/call при disconnect.
Без этого ожидание бесконечного инструмента удерживало бы слот после ухода клиента.
"""

import asyncio

from gateway_common.errors import GatewayError

DISCONNECT_POLL_SECONDS = 0.1


async def while_connected(request, operation):
    call = asyncio.create_task(operation)
    finished = asyncio.Event()

    async def disconnected():
        while not finished.is_set():
            if await request.is_disconnected():
                return
            await asyncio.sleep(DISCONNECT_POLL_SECONDS)

    watch = asyncio.create_task(disconnected())
    try:
        done, _ = await asyncio.wait((call, watch), return_when=asyncio.FIRST_COMPLETED)
        if call in done:
            return await call
        # Ошибка самого наблюдателя тоже не должна оставить бесхозный вызов.
        await watch
        raise GatewayError("request_cancelled")
    finally:
        finished.set()
        for task in (call, watch):
            if not task.done():
                task.cancel()
        await asyncio.gather(call, watch, return_exceptions=True)
