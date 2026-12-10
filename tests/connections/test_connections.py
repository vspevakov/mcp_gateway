import json

import httpx
import pytest
from cryptography.fernet import Fernet

from mcp_gateway.api import GatewaySettings, create_app
from mcp_gateway.config import AuthProfile, GatewayConfig, ServerConfig
from mcp_gateway.connections import ConnectionStore, binding
from mcp_gateway.service import Gateway
from mcp_gateway.upstream import GatewayError, headers_for
from tests.helpers.auth import PUBLIC
from tests.helpers.auth import headers as core_headers


def test_encryption_owner_endpoint_binding_restart_and_disconnect(
    tmp_path, monkeypatch, pg_database
):
    key = tmp_path / "key"
    key.write_bytes(Fernet.generate_key())
    monkeypatch.setenv("GATEWAY_CONNECTION_KEY_FILE", str(key))
    profile = AuthProfile(mode="per_user_token", connection_key="jira")
    target = binding(profile, "https://jira.test/mcp")
    store = ConnectionStore(key)
    store.put("alice", target, "secret-of-alice")
    with store.db() as db:
        ciphertext = db.execute("SELECT value FROM connections").fetchone()[0]
    assert b"secret-of-alice" not in ciphertext
    assert ConnectionStore(key).get("alice", target) == "secret-of-alice"
    assert (
        headers_for(profile, "alice", "https://jira.test/mcp")["Authorization"]
        == "Bearer secret-of-alice"
    )
    for owner, endpoint in [("bob", "https://jira.test/mcp"), ("alice", "https://other.test/mcp")]:
        with pytest.raises(GatewayError, match="user_authorization_required"):
            headers_for(profile, owner, endpoint)
    # Переназначение зашифрованных данных не должно передавать учётные данные другому пользователю.
    with store.db() as db:
        db.execute("UPDATE connections SET owner=%s", ("bob",))
    with pytest.raises(GatewayError, match="credential_unavailable"):
        store.get("bob", target)
    store.put("alice", target, "new-key")
    store.delete("alice", target)
    with pytest.raises(GatewayError, match="user_authorization_required"):
        store.get("alice", target)


async def test_core_auth_and_invalid_key_never_persists(tmp_path, monkeypatch, pg_database):
    key = tmp_path / "key"
    key.write_bytes(Fernet.generate_key())
    monkeypatch.setenv("GATEWAY_CONNECTION_KEY_FILE", str(key))
    profile = AuthProfile(mode="per_user_token", connection_key="jira")
    server = ServerConfig(
        id="jira",
        endpoint="https://jira.test/mcp",
        auth_profile="jira",
        connect_url="https://jira.test/connect",
    )
    cfg = GatewayConfig(auth_profiles={"jira": profile}, servers=(server,))
    app = create_app(GatewaySettings(gateway_core_public_key=PUBLIC), gateway=Gateway(cfg))
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app), base_url="http://localhost"
    ) as client:
        assert (await client.get("/internal/connections")).status_code == 401
        headers = core_headers("alice")
        data = (await client.get("/internal/connections", headers=headers)).json()
        assert data["servers"][0]["connected"] is False
        response = await client.put(
            "/internal/connections/jira", headers=headers, json={"token": "bad\nkey"}
        )
        assert response.status_code == 400
        assert "bad" not in response.text
        assert (
            await client.put("/internal/connections/unknown", headers=headers, json={"token": "x"})
        ).status_code == 404


async def test_real_mcp_personal_key_connect_invoke_disconnect(tmp_path, monkeypatch, pg_database):
    from mcp.server.fastmcp import Context, FastMCP
    from mcp.types import ToolAnnotations
    from starlette.responses import JSONResponse

    from tests.helpers.gateway import serve

    key = tmp_path / "key"
    key.write_bytes(Fernet.generate_key())
    monkeypatch.setenv("GATEWAY_CONNECTION_KEY_FILE", str(key))
    mcp = FastMCP("personal-key-fixture", stateless_http=True, json_response=True)

    @mcp.tool(annotations=ToolAnnotations(readOnlyHint=True))
    def whoami(ctx: Context) -> dict:
        return {
            "account": ctx.request_context.request.headers["Authorization"].removeprefix(
                "Bearer key-"
            )
        }

    upstream = mcp.streamable_http_app()

    async def protected(scope, receive, send):
        from starlette.requests import Request

        if scope["type"] == "http" and Request(scope).headers.get("Authorization") not in {
            "Bearer key-alice",
            "Bearer key-bob",
        }:
            await JSONResponse({"error": "unauthorized"}, 401)(scope, receive, send)
            return
        await upstream(scope, receive, send)

    async with serve(protected) as origin:
        profile = AuthProfile(mode="per_user_token", connection_key="fixture")
        server = ServerConfig(
            id="fixture",
            endpoint=origin + "/mcp",
            allow_http=True,
            auth_profile="fixture",
            trust_read_only_annotations=True,
        )
        service = Gateway(GatewayConfig(auth_profiles={"fixture": profile}, servers=(server,)))
        app = create_app(GatewaySettings(gateway_core_public_key=PUBLIC), gateway=service)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app), base_url="http://localhost"
        ) as client:

            async def connect_user(owner, token):
                return await client.put(
                    "/internal/connections/fixture",
                    headers=core_headers(owner),
                    json={"token": token},
                )

            assert (await connect_user("alice", "invalid")).status_code == 422
            assert (await service.search("alice", "*", 10))["tools"] == []
            for owner in ("alice", "bob"):
                response = await connect_user(owner, "key-" + owner)
                assert response.status_code == 200, response.text
            for owner in ("alice", "bob"):
                tool = (await service.search(owner, "*", 10))["tools"][0]
                result = await service.invoke(
                    owner,
                    tool["name"],
                    {},
                    tool["schema_hash"],
                    service.catalog_digest(await service.visible_servers(owner)),
                )
                assert owner in json.dumps(result)
                assert ("bob" if owner == "alice" else "alice") not in json.dumps(result)
            response = await client.delete(
                "/internal/connections/fixture",
                headers=core_headers("alice"),
            )
            assert response.status_code == 200
            assert not (await service.search("alice", "*", 10))["tools"]
            assert (await service.search("bob", "*", 10))["tools"]


@pytest.fixture(autouse=True)
def database_grants(pg_database):
    from mcp_gateway.access_repository import grant_access

    for server in ["jira", "fixture"]:
        grant_access("alice", server, "test-admin")
    for server in ["fixture"]:
        grant_access("bob", server, "test-admin")


async def test_managed_connection_requires_ui_and_binds_version(tmp_path, monkeypatch, pg_database):
    from mcp_gateway import upstream
    from mcp_gateway.access_repository import grant_access

    grant_access("alice", "wiki", "test-admin")

    key = tmp_path / "service"
    key.write_text("internal")
    profile = AuthProfile(mode="trusted_header", managed_connection=True, secret_file=key)
    server = ServerConfig(id="wiki", endpoint="https://wiki.test/mcp", auth_profile="wiki")
    cfg = GatewayConfig(auth_profiles={"wiki": profile}, servers=(server,))
    gateway = Gateway(cfg)
    app = create_app(GatewaySettings(gateway_core_public_key=PUBLIC), gateway=gateway)
    version = "a" * 32

    async def managed(profile, owner, endpoint, ca_file, method="GET", payload=None):
        assert owner == "alice"
        info = {"connected": True, "account": "external", "version": version}
        if method == "GET":
            info["methods"] = [{"id": "one", "title": "Wiki", "fields": {"token": "required"}}]
        return info

    monkeypatch.setattr(upstream, "managed_request", managed)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app), base_url="http://localhost"
    ) as client:
        path = "/internal/connections/wiki"
        data = {"token": "private", "login": "", "account": "external"}
        assert (await client.put(path, headers=core_headers(), json=data)).status_code == 403
        ui = core_headers(connection_ui=True)
        assert (await client.put(path, headers=ui, json=data)).status_code == 400
        data["method"] = "one"
        assert (await client.put(path, headers=ui, json=data)).json() == {
            "connected": True,
            "account": "external",
        }
        digest = await gateway._approval_identity(server, "alice")
        version = "b" * 32
        with pytest.raises(GatewayError, match="connection_changed"):
            async with upstream.connect(server, profile, "alice", approved_digest=digest):
                pytest.fail("stale approval")


def test_connection_methods_allow_only_known_fields():
    from mcp_gateway.upstream import connection_methods

    one = {"id": "wiki", "title": "Wiki", "fields": {"token": "required"}}
    assert connection_methods([one]) == [one]
    for bad in (
        [],
        [one, one],
        [{**one, "url": "https://other.test"}],
        [{**one, "fields": {"token": "required", "password": "required"}}],
        [{**one, "hint": "<input>"}],
        [{**one, "fields": {"token": "optional"}}],
    ):
        with pytest.raises(ValueError):
            connection_methods(bad)


@pytest.mark.parametrize("content", [None, b"not-a-fernet-key"])
def test_unusable_connection_key_is_not_configured(tmp_path, monkeypatch, content):
    from mcp_gateway.connections import configured_store

    key = tmp_path / "missing.key"
    if content is not None:
        key.write_bytes(content)
    monkeypatch.setenv("GATEWAY_DATABASE_URL", "postgresql://unused")
    monkeypatch.setenv("GATEWAY_CONNECTION_KEY_FILE", str(key))
    with pytest.raises(GatewayError, match="^connections_not_configured$"):
        configured_store()
