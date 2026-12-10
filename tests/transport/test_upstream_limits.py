"""Лимит отдельного SSE-события не ограничивает длительность потока."""

import httpx
import pytest

from gateway_common.errors import GatewayError
from mcp_gateway.upstream import LimitedStream


class Chunks(httpx.AsyncByteStream):
    def __init__(self, chunks):
        self.chunks = chunks
        self.closed = False

    async def __aiter__(self):
        for chunk in self.chunks:
            yield chunk

    async def aclose(self):
        self.closed = True


@pytest.mark.parametrize("separator", [b"\n", b"\r", b"\r\n"])
async def test_sse_total_can_exceed_limit_with_split_event_boundaries(separator):
    event = b"data: " + b"x" * 1000 + separator + separator
    payload = event * 2100
    # Нечётный шаг разрезает и CRLF, и границы событий.
    chunks = [payload[i : i + 997] for i in range(0, len(payload), 997)]
    stream = Chunks(chunks)
    limited = LimitedStream(stream, is_sse=True)
    assert b"".join([part async for part in limited]) == payload
    await limited.aclose()
    assert stream.closed


@pytest.mark.parametrize(
    "chunks",
    [
        [b"data: " + b"x" * 2_000_001],
        [b"data: " + b"x" * 1000 + b"\n"] * 2100,
    ],
)
async def test_sse_rejects_oversized_event_even_across_lines(chunks):
    with pytest.raises(GatewayError, match="upstream_response_too_large"):
        async for _ in LimitedStream(Chunks(chunks), is_sse=True):
            pass


async def test_json_keeps_total_response_limit():
    with pytest.raises(GatewayError, match="upstream_response_too_large"):
        async for _ in LimitedStream(Chunks([b" " * 1_000_001] * 2)):
            pass
