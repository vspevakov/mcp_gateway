"""Транспорт MCP SDK с идентификацией пользователя при каждом вызове и ограничением размера HTTP-ответов."""

import asyncio
import hashlib
import json
import re
import ssl
from contextlib import asynccontextmanager

import httpx
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client

from gateway_common.errors import GatewayError
from mcp_gateway.schema_validation import validate_instance


class ValidatedClientSession(ClientSession):
    """MCP SDK 1.30: переносим также автоматическую проверку outputSchema из event loop."""

    def set_tool_output_schema(self, name, schema):
        """Передать проверенную схему снимка SDK, включая отсутствие outputSchema.

        Без записи даже None SDK повторно вызывает tools/list после tools/call.
        """
        self._tool_output_schemas[name] = schema

    async def _validate_tool_result(self, name, result):
        if name not in self._tool_output_schemas:
            await self.list_tools()
        schema = self._tool_output_schemas.get(name)
        if schema is not None:
            if result.structuredContent is None:
                raise GatewayError("invalid_tool_result")
            await validate_instance(
                schema, result.structuredContent, error_code="invalid_tool_result"
            )


def read_secret(path):
    try:
        if path.stat().st_size > 8192:
            raise ValueError
        value = path.read_text().strip()
        if not value or not value.isascii() or any(ord(c) < 32 or ord(c) == 127 for c in value):
            raise ValueError
        return value
    except (OSError, ValueError):
        raise GatewayError("credential_unavailable") from None


def connection_methods(methods):
    """Accept only bounded plain-text descriptions and known credential fields."""
    if not isinstance(methods, list) or not 1 <= len(methods) <= 6:
        raise ValueError
    seen = set()
    for item in methods:
        if not isinstance(item, dict) or set(item) - {"id", "title", "fields", "hint"}:
            raise ValueError
        name = item.get("id")
        if (
            not isinstance(name, str)
            or not re.fullmatch("[a-z][a-z0-9_-]{0,31}", name)
            or name in seen
        ):
            raise ValueError
        seen.add(name)
        for key, limit in (("title", 80), ("hint", 160)):
            if key == "hint" and key not in item:
                continue
            text = item.get(key)
            if (
                not isinstance(text, str)
                or not text.strip()
                or not text.isprintable()
                or len(text.encode("utf-16-le")) > limit * 2
                or "<" in text
                or ">" in text
            ):
                raise ValueError
        fields = item.get("fields")
        if (
            not isinstance(fields, dict)
            or set(fields) - {"login", "token"}
            or fields.get("token") != "required"
            or fields.get("login", "optional") not in ("required", "optional")
        ):
            raise ValueError
    return methods


async def managed_request(profile, owner, endpoint, ca_file, method="GET", payload=None):
    """Private endpoint on the configured MCP origin. Never forward upstream errors."""
    headers = await asyncio.to_thread(headers_for, profile, owner, endpoint)
    try:
        verify = ssl.create_default_context(cafile=str(ca_file)) if ca_file else True
        async with (
            asyncio.timeout(15),
            httpx.AsyncClient(
                verify=verify, trust_env=False, follow_redirects=False, timeout=15
            ) as client,
            client.stream(
                method, endpoint.rstrip("/") + "/connection", headers=headers, json=payload
            ) as response,
        ):
            if response.status_code == 400 and method == "PUT":
                raise GatewayError("invalid_credential")
            response.raise_for_status()
            raw = bytearray()
            async for chunk in response.aiter_bytes():
                raw.extend(chunk)
                if len(raw) > 4096:
                    raise ValueError
            data = json.loads(raw)
        if not isinstance(data, dict) or type(data.get("connected")) is not bool:
            raise ValueError
        preview = method == "PUT" and payload.get("account") is None
        if method != "GET" and data["connected"] != (method == "PUT" and not preview):
            raise ValueError
        result = {"connected": data["connected"]}
        if method == "GET" and "methods" in data:
            result["methods"] = connection_methods(data["methods"])
        if preview or data["connected"]:
            account = data.get("account")
            if (
                not isinstance(account, str)
                or not account.isprintable()
                or not 1 <= len(account) <= 200
            ):
                raise ValueError
            if payload and (
                payload["token"] in account or (not preview and account != payload["account"])
            ):
                raise ValueError
            result["account"] = account
        if data["connected"]:
            version = data.get("version")
            if (
                not isinstance(version, str)
                or len(version) != 32
                or any(c not in "0123456789abcdef" for c in version)
            ):
                raise ValueError
            result["version"] = version
        return result
    except (httpx.HTTPError, OSError, ValueError, RecursionError):
        raise GatewayError("connection_store_unavailable") from None


async def managed_headers(profile, owner, endpoint, info):
    """Привязать запрос к конкретной версии учётной записи из GET /connection."""
    if not info["connected"]:
        raise GatewayError("user_authorization_required")
    headers = await asyncio.to_thread(headers_for, profile, owner, endpoint)
    headers["X-MCP-Connection-Version"] = info["version"]
    return headers


async def async_headers_for(profile, owner, endpoint, ca_file=None):
    if getattr(profile, "managed_connection", False):
        info = await managed_request(profile, owner, endpoint, ca_file)
        return await managed_headers(profile, owner, endpoint, info)
    if profile.mode == "none":
        return {}
    if (
        profile.mode == "per_user_token"
        and profile.connection_key
        and not getattr(profile, "candidate_token", None)
    ):
        from mcp_gateway.connections import binding, configured_store

        store = await asyncio.to_thread(configured_store)
        token = await store.async_get(owner, binding(profile, endpoint))
        return {"Authorization": "Bearer " + token}
    return await asyncio.to_thread(headers_for, profile, owner, endpoint)


def headers_for(profile, owner, endpoint=None):
    if profile.mode == "trusted_header":
        return {profile.user_header: owner, profile.secret_header: read_secret(profile.secret_file)}
    if profile.mode == "per_user_token":
        if getattr(profile, "candidate_token", None):
            return {"Authorization": "Bearer " + profile.candidate_token.get_secret_value()}
        if getattr(profile, "connection_key", None):
            from mcp_gateway.connections import binding, configured_store

            return {
                "Authorization": "Bearer "
                + configured_store().get(owner, binding(profile, endpoint))
            }
        path = profile.user_token_files.get(owner)
        if path is None:
            raise GatewayError("user_authorization_required")
        return {"Authorization": "Bearer " + read_secret(path)}
    return {}


# JSON ограничен целиком, SSE — по одному событию, включая его служебные поля.
MAX_UPSTREAM_MESSAGE_BYTES = 2_000_000


class LimitedStream(httpx.AsyncByteStream):
    def __init__(self, stream, *, is_sse=False):
        self.stream = stream
        self.is_sse = is_sse

    async def __aiter__(self):
        size = 0
        line_size = 0
        after_cr = False
        async for chunk in self.stream:
            if not self.is_sse:
                size += len(chunk)
                if size > MAX_UPSTREAM_MESSAGE_BYTES:
                    raise GatewayError("upstream_response_too_large")
            else:
                # Пустая строка завершает событие. CRLF считается одним переносом,
                # даже если CR и LF пришли в разных HTTP-чанках. Тело не буферизуем.
                start = 0
                for match in re.finditer(rb"[\r\n]", chunk):
                    end = match.start()
                    newline = chunk[end]
                    if after_cr and end == start and newline == 10:
                        after_cr = False
                        start = end + 1
                        continue
                    size += end - start + 1
                    line_size += end - start
                    if size > MAX_UPSTREAM_MESSAGE_BYTES:
                        raise GatewayError("upstream_response_too_large")
                    if line_size == 0:
                        size = 0
                    line_size = 0
                    after_cr = newline == 13
                    start = end + 1
                tail = len(chunk) - start
                size += tail
                line_size += tail
                if tail:
                    after_cr = False
                if size > MAX_UPSTREAM_MESSAGE_BYTES:
                    raise GatewayError("upstream_response_too_large")
            yield chunk

    async def aclose(self):
        await self.stream.aclose()


class LimitedTransport(httpx.AsyncBaseTransport):
    def __init__(self, *, verify):
        self.inner = httpx.AsyncHTTPTransport(verify=verify)

    async def handle_async_request(self, request):
        request.headers["Accept-Encoding"] = "identity"
        response = await self.inner.handle_async_request(request)
        if response.headers.get("Content-Encoding", "identity").lower() not in {"", "identity"}:
            await response.aclose()
            raise GatewayError("unsupported_response_encoding")
        content_type = response.headers.get("Content-Type", "").split(";", 1)[0].strip().lower()
        response.stream = LimitedStream(response.stream, is_sse=content_type == "text/event-stream")
        return response

    async def aclose(self):
        await self.inner.aclose()


def approval_identity(headers):
    """Stable identity binding for the credentials actually used on this HTTP session."""
    return hashlib.sha256(json.dumps(headers, sort_keys=True).encode()).hexdigest()


@asynccontextmanager
async def connect(
    server, profile, owner, *, approved_digest=None, read_headers=None, identity_probe=False
):
    headers = (
        read_headers
        if read_headers is not None
        else await async_headers_for(profile, owner, server.endpoint, server.ca_file)
    )

    if approved_digest is not None and approved_digest != approval_identity(headers):
        raise GatewayError("connection_changed_search_again")

    # Старые файловые разрешения не должны попадать во внешние MCP.
    headers = {
        k: v
        for k, v in headers.items()
        if k.lower() not in {"x-chat-file-grant", "x-chat-file-create-grant", "x-mcp-write-secret"}
    }
    if approved_digest is not None and server.approval_secret_file:
        headers["X-MCP-Write-Secret"] = await asyncio.to_thread(
            read_secret, server.approval_secret_file
        )
    verify = ssl.create_default_context(cafile=str(server.ca_file)) if server.ca_file else True

    try:
        async with (
            httpx.AsyncClient(
                headers=headers,
                timeout=httpx.Timeout(
                    connect=server.timeout_seconds,
                    read=None,
                    write=server.timeout_seconds,
                    pool=server.timeout_seconds,
                ),
                transport=LimitedTransport(verify=verify),
                trust_env=False,
                follow_redirects=False,
            ) as http,
            streamable_http_client(server.endpoint, http_client=http) as (read, write, _),
            ValidatedClientSession(read, write, read_timeout_seconds=None) as session,
        ):
            # У SDK None действительно отключает request read deadline, включая tools/call.
            # Discovery/initialize ограничиваются вызывающей стороной, а не жизнью сессии.
            async with asyncio.timeout(server.timeout_seconds):
                await session.initialize()
            try:
                yield session
            finally:
                # DELETE закрытия MCP-сессии не должен бесконечно удерживать слот при отмене.
                http.timeout = httpx.Timeout(server.timeout_seconds)
    except asyncio.CancelledError:
        raise
    except (GatewayError, TimeoutError):
        raise
    except Exception as error:  # noqa: BLE001 -- скрываем диагностические данные группы задач MCP

        def known(item):
            # HTTP 401 при trusted_header относится к служебному секрету, а не к пользователю.
            if (
                identity_probe
                and profile.mode == "per_user_token"
                and isinstance(item, httpx.HTTPStatusError)
                and item.response.status_code == 401
            ):
                return "invalid_credential"
            if isinstance(item, TimeoutError):
                return "gateway_deadline_expired"
            if isinstance(item, GatewayError):
                return str(item)
            if isinstance(item, BaseExceptionGroup):
                return next((code for child in item.exceptions if (code := known(child))), None)
            return None

        raise GatewayError(known(error) or "upstream_unavailable") from None
