import json

import httpx
import pytest

from mcp_gateway.catalog_admin import Proposal, SubmissionError, create_mr


def proposal(**updates):
    return Proposal(
        id="jira",
        endpoint="https://jira.test/mcp",
        description="Jira search",
        **updates,
    )


@pytest.mark.parametrize(
    "field,value",
    [
        ("endpoint", "ftp://jira.test/mcp"),
        ("connect_url", "http://jira.test/connect"),
        ("endpoint", "https://token@jira.test/mcp"),
        ("connect_url", "https://jira.test/connect?secret=x"),
    ],
)
def test_proposal_rejects_credentials_and_insecure_urls(field, value):
    body = proposal().model_dump()
    body[field] = value
    with pytest.raises(ValueError):
        Proposal(**body).manifest()


def test_proposal_records_transport_policy():
    with pytest.raises(ValueError):
        Proposal(**{**proposal().model_dump(), "endpoint": "http://example.test/mcp"}).manifest()
    manifest = proposal().manifest()
    assert manifest["auth_profile"]["managed_connection"] is True
    assert manifest["server"]["enabled"] is False
    assert "connect_url" not in manifest["server"]
    assert manifest["server"]["trust_read_only_annotations"] is False
    assert "allow_write_with_approval" not in manifest["server"]


async def test_gitlab_commit_mr_and_repeat_are_idempotent(tmp_path, monkeypatch):
    key = tmp_path / "token"
    key.write_text("bot-secret")
    for name, value in {
        "GITLAB_URL": "https://gitlab.test",
        "GITLAB_CATALOG_PROJECT_ID": "42",
        "GITLAB_TOKEN_FILE": str(key),
    }.items():
        monkeypatch.setenv(name, value)
    calls = []
    mr = None

    def handler(request):
        nonlocal mr
        assert request.headers["PRIVATE-TOKEN"] == "bot-secret"
        calls.append(request)
        if request.method == "GET":
            return httpx.Response(200, json=[mr] if mr else [])
        data = json.loads(request.content)
        if request.url.path.endswith("/commits"):
            manifest = json.loads(data["actions"][0]["content"])
            assert manifest["server"]["trust_read_only_annotations"] is False
            assert "bot-secret" not in data["actions"][0]["content"]
            assert data["actions"][0]["file_path"] == "catalog/servers/jira.json"
            return httpx.Response(201, json={"id": "commit"})
        mr = {
            "source_branch": data["source_branch"],
            "web_url": "https://gitlab.test/mr/1",
            "iid": 1,
            "state": "opened",
        }
        return httpx.Response(201, json=mr)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        first = await create_mr(proposal(), "owner-id", client=client)
        second = await create_mr(proposal(), "owner-id", client=client)
    assert first == second
    assert [r.method for r in calls] == ["GET", "POST", "POST", "GET"]


async def test_gitlab_missing_configuration_is_clear(monkeypatch):
    monkeypatch.delenv("GITLAB_URL", raising=False)
    with pytest.raises(SubmissionError) as error:
        await create_mr(proposal(), "owner-id")
    assert error.value.status_code == 503


@pytest.mark.parametrize("headers,expected", [({}, 401), ({"X-User-Id": "alice"}, 401)])
async def test_unsigned_submission_never_creates_mr(monkeypatch, headers, expected):
    from unittest.mock import AsyncMock

    from mcp_gateway import catalog_admin
    from mcp_gateway.api import GatewaySettings, create_app
    from mcp_gateway.config import GatewayConfig
    from mcp_gateway.service import Gateway
    from tests.helpers.auth import PUBLIC

    create = AsyncMock()
    monkeypatch.setattr(catalog_admin, "create_mr", create)
    app = create_app(
        GatewaySettings(gateway_core_public_key=PUBLIC), gateway=Gateway(GatewayConfig(servers=[]))
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://gateway"
    ) as client:
        response = await client.post(
            "/internal/mcp-submissions", headers=headers, json=proposal().model_dump()
        )
    assert response.status_code == expected
    create.assert_not_awaited()


async def test_signed_submission_uses_verified_owner_and_rejects_injected_identity(monkeypatch):
    from unittest.mock import AsyncMock

    from mcp_gateway import catalog_admin
    from mcp_gateway.api import GatewaySettings, create_app
    from mcp_gateway.config import GatewayConfig
    from mcp_gateway.service import Gateway
    from tests.helpers.auth import PUBLIC, headers

    create = AsyncMock(
        return_value={"url": "https://gitlab.test/mr/1", "iid": 1, "state": "opened"}
    )
    monkeypatch.setattr(catalog_admin, "create_mr", create)
    app = create_app(
        GatewaySettings(gateway_core_public_key=PUBLIC), gateway=Gateway(GatewayConfig(servers=[]))
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://gateway"
    ) as client:
        body = proposal().model_dump()
        response = await client.post("/internal/mcp-submissions", headers=headers(), json=body)
        assert response.status_code == 403
        create.assert_not_awaited()
        admin = headers(aud="mcp-gateway-admin", permissions=["mcp:access:manage"])
        response = await client.post(
            "/internal/admin/mcp-submissions", headers={**admin, "X-User-Id": "bob"}, json=body
        )
        assert response.status_code == 201
        assert create.await_args.args[1] == "alice"
        assert create.await_args.args[0].manifest()["auth_profile"]["managed_connection"] is True
        create.reset_mock()
        response = await client.post(
            "/internal/admin/mcp-submissions", headers=admin, json={**body, "owner": "bob"}
        )
        assert response.status_code == 400
        response = await client.post(
            "/internal/admin/mcp-submissions", headers=admin, content=b"x" * 8193
        )
        assert response.status_code == 413
    create.assert_not_awaited()


@pytest.mark.parametrize("status", [401, 403, 500])
async def test_gitlab_errors_do_not_expose_response_or_token(tmp_path, monkeypatch, status):
    token = tmp_path / "token"
    token.write_text("private-token-value")
    monkeypatch.setenv("GITLAB_URL", "https://gitlab.test")
    monkeypatch.setenv("GITLAB_CATALOG_PROJECT_ID", "3223")
    monkeypatch.setenv("GITLAB_TOKEN_FILE", str(token))
    monkeypatch.delenv("GITLAB_CA_FILE", raising=False)
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(status, text="internal-secret-response")
        )
    ) as client:
        with pytest.raises(SubmissionError) as error:
            await create_mr(proposal(), "alice", client=client)
    assert error.value.status_code == 502
    assert "private-token-value" not in str(error.value)
    assert "internal-secret-response" not in str(error.value)


@pytest.mark.parametrize(
    "listing",
    [
        {},
        {"source_branch": "x"},
        ["not-a-row"],
        "MR list",
    ],
)
async def test_unexpected_gitlab_listing_fails_before_any_write(tmp_path, monkeypatch, listing):
    key = tmp_path / "token"
    key.write_text("bot-secret")
    for name, value in {
        "GITLAB_URL": "https://gitlab.test",
        "GITLAB_CATALOG_PROJECT_ID": "42",
        "GITLAB_TOKEN_FILE": str(key),
    }.items():
        monkeypatch.setenv(name, value)
    methods = []

    def handler(request):
        methods.append(request.method)
        return httpx.Response(200, json=listing)

    # A proxy or API change returns something other than a list of MR objects.
    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    with pytest.raises(SubmissionError) as error:
        await create_mr(proposal(), "alice", client=client)
    assert error.value.status_code == 502
    assert methods == ["GET"]


@pytest.mark.parametrize(
    "fields",
    [
        {"web_url": 1, "iid": 1, "state": "opened"},
        {"web_url": "javascript:alert(1)", "iid": 1, "state": "opened"},
        {"web_url": "https://gitlab.test/mr/1", "iid": "1", "state": "opened"},
        {"web_url": "https://gitlab.test/mr/1", "iid": True, "state": "opened"},
        {"web_url": "https://gitlab.test/mr/1", "iid": 1, "state": None},
        {"web_url": "https://gitlab.test/mr/1", "iid": 1},
    ],
)
async def test_existing_mr_with_invalid_field_types_is_not_success(tmp_path, monkeypatch, fields):
    key = tmp_path / "token"
    key.write_text("bot-secret")
    for name, value in {
        "GITLAB_URL": "https://gitlab.test",
        "GITLAB_CATALOG_PROJECT_ID": "42",
        "GITLAB_TOKEN_FILE": str(key),
    }.items():
        monkeypatch.setenv(name, value)
    methods = []

    def handler(request):
        methods.append(request.method)
        branch = request.url.params["source_branch"]
        return httpx.Response(200, json=[{"source_branch": branch, **fields}])

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    with pytest.raises(SubmissionError) as error:
        await create_mr(proposal(), "alice", client=client)
    assert error.value.status_code == 502
    assert methods == ["GET"]
