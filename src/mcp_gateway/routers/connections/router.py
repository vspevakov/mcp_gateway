"""Просмотр, проверка и удаление личных подключений."""

import asyncio

from mcp_gateway import connections, upstream
from mcp_gateway.connections import CredentialRequest, binding, verify_connection
from mcp_gateway.upstream import GatewayError


def routes(gateway):
    from starlette.responses import JSONResponse
    from starlette.routing import Route

    from mcp_gateway.upstream import connect

    async def server_for(request):
        scoped = gateway.restricted(request.state.core_selection)
        server = next(
            (
                s
                for s in gateway.config.servers
                if s.id == request.path_params["server_id"] and s.enabled
            ),
            None,
        )
        owner = request.state.core_owner
        if server is None or not await scoped.visible(server, owner):
            raise GatewayError("server_not_found")
        profile = gateway.config.auth_profiles[server.auth_profile]
        if not profile.connection_key and not profile.managed_connection:
            raise GatewayError("connection_not_supported")
        return server, profile, owner

    async def listing(request):
        owner = request.state.core_owner
        try:
            servers = await gateway.restricted(request.state.core_selection).visible_servers(owner)
        except GatewayError:
            return JSONResponse({"error": "catalog_unavailable"}, status_code=503)

        limit = asyncio.Semaphore(4)
        deadline = asyncio.get_running_loop().time() + gateway.config.search_timeout_seconds

        async def probe(server, profile, headers):
            # Проверка не меняет ни ключ, ни выбор сервиса в чате.
            async with (
                gateway.connection_slot(server),
                connect(
                    server, profile, owner, read_headers=headers, identity_probe=True
                ) as session,
            ):
                await verify_connection(gateway, session, server, saved=True)

        async def describe(server, profile, entry):
            if not profile.managed_connection:
                headers = await upstream.async_headers_for(
                    profile, owner, server.endpoint, server.ca_file
                )
                if server.connection_identity_tool:
                    await probe(server, profile, headers)
                entry["connected"] = True
                return

            info = await upstream.managed_request(profile, owner, server.endpoint, server.ca_file)
            if "methods" in info:
                entry["methods"] = info["methods"]
            if not info["connected"]:
                return
            if server.connection_identity_tool:
                headers = await upstream.managed_headers(profile, owner, server.endpoint, info)
                try:
                    await probe(server, profile, headers)
                except GatewayError as error:
                    if str(error) != "invalid_credential":
                        raise
                    # Запоздалый отказ старой версии не относится к новому аккаунту.
                    current = await upstream.managed_request(
                        profile, owner, server.endpoint, server.ca_file
                    )
                    if current.get("version") == info["version"]:
                        raise
                    if not current["connected"]:
                        return
                    info = current
                    headers = await upstream.managed_headers(profile, owner, server.endpoint, info)
                    await probe(server, profile, headers)
            entry.update(connected=True, account=info["account"])

        async def bounded(server):
            profile = gateway.config.auth_profiles[server.auth_profile]
            if not profile.connection_key and not profile.managed_connection:
                return None
            entry = {"id": server.id, "description": server.description, "connected": False}
            if profile.managed_connection:
                entry["managed"] = True
            else:
                entry["connect_url"] = server.connect_url
            try:
                async with (
                    asyncio.timeout_at(deadline),
                    limit,
                    asyncio.timeout(server.timeout_seconds),
                ):
                    await describe(server, profile, entry)
            except TimeoutError:
                entry["unavailable"] = True
            except GatewayError as error:
                if str(error) == "invalid_credential":
                    entry["reauth_required"] = True
                elif str(error) != "user_authorization_required":
                    entry["unavailable"] = True
            return entry

        entries = [
            item
            for item in await asyncio.gather(*(bounded(s) for s in servers))
            if item is not None
        ]
        return JSONResponse({"servers": entries}, headers={"Cache-Control": "no-store"})

    async def change(request):
        try:
            server, profile, owner = await server_for(request)
            if profile.managed_connection:
                if not request.state.core_connection_ui:
                    return JSONResponse({"error": "forbidden"}, status_code=403)
                if request.method == "DELETE":
                    await upstream.managed_request(
                        profile, owner, server.endpoint, server.ca_file, "DELETE"
                    )
                    gateway.sessions.invalidate(owner, server.id)
                    return JSONResponse({"connected": False})
            else:
                store = connections.configured_store()
                target = binding(profile, server.endpoint)
            if request.method == "DELETE":
                await asyncio.to_thread(store.delete, owner, target)
                gateway.sessions.invalidate(owner, server.id)
                return JSONResponse({"connected": False})
            raw = bytearray()
            async for chunk in request.stream():
                if len(raw) + len(chunk) > 10000:
                    return JSONResponse({"error": "credential_request_too_large"}, status_code=413)
                raw.extend(chunk)
            try:
                credential = CredentialRequest.model_validate_json(bytes(raw))
                token = credential.token
                value = token.get_secret_value()
            except ValueError:
                raise GatewayError("invalid_credential") from None
            # Сначала проверяем, не сохраняя данные. Без перенаправлений, только на проверенный адрес.
            if profile.managed_connection:
                if credential.method is None:
                    raise GatewayError("invalid_credential")
                payload = {
                    "token": value,
                    "login": credential.login or "",
                    "account": credential.account,
                }
                spec = await upstream.managed_request(
                    profile, owner, server.endpoint, server.ca_file
                )
                choice = next(
                    (m for m in spec.get("methods", []) if m["id"] == credential.method), None
                )
                if not choice:
                    raise GatewayError("invalid_credential")
                login_rule = choice["fields"].get("login")
                if (login_rule == "required" and not (credential.login or "").strip()) or (
                    not login_rule and credential.login
                ):
                    raise GatewayError("invalid_credential")
                payload["method"] = choice["id"]
                info = await upstream.managed_request(
                    profile,
                    owner,
                    server.endpoint,
                    server.ca_file,
                    "PUT",
                    payload,
                )
                info.pop("version", None)
                if info["connected"]:
                    gateway.sessions.invalidate(owner, server.id)
                return JSONResponse(info, headers={"Cache-Control": "no-store"})
            if (
                credential.method is not None
                or credential.login is not None
                or credential.account is not None
            ):
                raise GatewayError("invalid_credential")
            candidate = profile.model_copy(update={"candidate_token": token})
            async with (
                asyncio.timeout(server.timeout_seconds),
                gateway.connection_slot(server),
                connect(server, candidate, owner) as session,
            ):
                await verify_connection(gateway, session, server)
            await asyncio.to_thread(store.put, owner, target, value)
            return JSONResponse({"connected": True}, headers={"Cache-Control": "no-store"})
        except TimeoutError:
            return JSONResponse({"error": "connection_deadline_expired"}, status_code=504)
        except GatewayError as error:
            code = str(error)
            status = (
                404
                if code == "server_not_found"
                else 400
                if code == "invalid_credential"
                else 503
                if code in {"connections_not_configured", "connection_store_unavailable"}
                else 422
            )
            return JSONResponse({"error": code}, status_code=status)

    return [
        Route("/internal/connections", listing),
        Route("/internal/connections/{server_id}", change, methods=["PUT", "DELETE"]),
    ]
