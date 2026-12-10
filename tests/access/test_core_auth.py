import time

import httpx
import jwt
import pytest
from starlette.applications import Starlette
from starlette.middleware import Middleware
from starlette.responses import JSONResponse
from starlette.routing import Route

from mcp_gateway.core_auth import CoreAuth
from tests.helpers.auth import PRIVATE, PUBLIC, headers


@pytest.fixture
async def client():
    async def identity(request):
        return JSONResponse(
            {
                "owner": request.state.core_owner,
                "selection": request.state.core_selection.model_dump(),
            }
        )

    app = Starlette(
        routes=[Route("/internal/test", identity)],
        middleware=[
            Middleware(
                CoreAuth,
                public_key=PUBLIC,
                key_id="core-v1",
                issuer="agent-core",
                audience="mcp-gateway",
            )
        ],
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app), base_url="http://gateway"
    ) as http:
        yield http


async def test_header_uuid_cannot_change_owner_or_selection(client):
    signed = headers("alice", {"disabled_servers": ["finance"]})
    signed.update({"X-User-Id": "bob", "X-Assistant-Capabilities": "{}"})
    response = await client.get("/internal/test", headers=signed)
    assert response.status_code == 200
    assert response.json() == {
        "owner": "alice",
        "selection": {"disabled_servers": ["finance"], "disabled_skills": []},
    }
    assert (
        await client.get(
            "/internal/test",
            headers={"X-User-Id": "alice", "Authorization": "Bearer old-shared-secret"},
        )
    ).status_code == 401


@pytest.mark.parametrize(
    "override",
    [
        {"sub": ""},
        {"aud": "another-service"},
        {"iss": "browser"},
        {"contract": "old"},
        {"exp": 1},
        {"exp": int(time.time()) + 3600},
        {"nbf": int(time.time()) + 300},
        {"selection": {"allowed_servers": ["admin"]}},
        {"iat": "123"},
    ],
)
async def test_invalid_claims_fail_closed(client, override):
    response = await client.get("/internal/test", headers=headers(**override))
    assert response.status_code == 401 and response.json() == {"error": "unauthorized"}


@pytest.mark.parametrize("mode", ["kid", "unsigned", "hmac", "tampered", "missing_claim"])
async def test_invalid_signature_algorithms_and_key_id(client, mode):
    token = headers()["Authorization"][7:]
    claims = jwt.decode(token, options={"verify_signature": False})
    if mode == "kid":
        token = jwt.encode(claims, PRIVATE, algorithm="RS256", headers={"kid": "unknown"})
    if mode == "unsigned":
        token = jwt.encode(claims, "", algorithm="none", headers={"kid": "core-v1"})
    if mode == "hmac":
        token = jwt.encode(claims, "attacker" * 8, algorithm="HS256", headers={"kid": "core-v1"})
    if mode == "missing_claim":
        del claims["sub"]
        token = jwt.encode(claims, PRIVATE, algorithm="RS256", headers={"kid": "core-v1"})
    if mode == "tampered":
        import json

        parts = token.split(".")
        claims["sub"] = "bob"
        parts[1] = jwt.utils.base64url_encode(json.dumps(claims).encode()).decode()
        token = ".".join(parts)
    assert (
        await client.get("/internal/test", headers={"Authorization": "Bearer " + token})
    ).status_code == 401
