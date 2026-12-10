"""Чтение утверждённых оператором ресурсов MCP-skills с ограничением размера.

URI ресурсов передаются методу MCP resources/read, а не используются как сетевые URL.
"""

from mcp.types import TextResourceContents

from mcp_gateway.tools.skill_models import (
    MANIFEST_URI,
    MAX_MANIFEST_BYTES,
    ServiceManifest,
    digest,
)
from mcp_gateway.upstream import GatewayError


async def read_text_resource(session, uri, *, max_bytes, mime):
    result = await session.read_resource(uri)
    if len(result.contents) != 1:
        raise GatewayError("invalid_skill_resource")
    item = result.contents[0]
    if not isinstance(item, TextResourceContents) or str(item.uri) != uri or item.mimeType != mime:
        raise GatewayError("invalid_skill_resource")
    if not item.text.strip() or len(item.text.encode("utf-8")) > max_bytes:
        raise GatewayError("skill_resource_size_exceeded")
    return item.text


async def read_manifest(session, approved_hash):
    text = await read_text_resource(
        session, MANIFEST_URI, max_bytes=MAX_MANIFEST_BYTES, mime="application/json"
    )
    if digest(text) != approved_hash:
        raise GatewayError("skill_manifest_not_approved")
    try:
        return ServiceManifest.model_validate_json(text)
    except ValueError:
        raise GatewayError("invalid_skill_manifest") from None
