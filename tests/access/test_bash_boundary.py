"""Независимые проверки: вызывающий полностью контролирует HTTP, а не только CLI."""

import asyncio
import base64
import json

import pytest

from gateway_common.errors import GatewayError
from mcp_gateway import access_repository as access
from tests.helpers.auth import headers
from tests.helpers.bash_boundary import boundary as boundary  # noqa: PLC0414 -- pytest fixture
from tests.helpers.bash_boundary import found, payload, rpc


async def test_raw_http_cannot_impersonate_owner(boundary):
    args = await found(boundary)
    result = payload(
        await rpc(
            boundary,
            "invoke_tool",
            {**args, "owner": "alice", "user_id": "alice"},
            auth=headers("bob"),
            extra_headers={"X-User-Id": "alice", "X-Owner": "alice"},
        )
    )
    assert not boundary.calls
    assert result.get("error") == "tool_not_found" or result.get("isError") is True


async def test_signed_disabled_server_cannot_be_reenabled_by_headers(boundary):
    args = await found(boundary)
    auth = headers("alice", selection={"disabled_servers": ["alpha"]})
    result = payload(
        await rpc(
            boundary,
            "invoke_tool",
            {**args, "selection": {}},
            auth=auth,
            extra_headers={"X-Assistant-Capabilities": "{}"},
        )
    )
    assert not boundary.calls
    assert result.get("error") == "tool_not_found" or result.get("isError") is True


@pytest.mark.parametrize("name", ["write", "disguised_write"])
async def test_curl_cannot_force_write_with_approved_flag(boundary, name):
    args = await found(boundary, name)
    result = payload(
        await rpc(
            boundary,
            "invoke_tool",
            {**args, "approved": True, "approval_ui": True},
            extra_headers={"X-MCP-Write-Secret": "forged", "X-Approved": "true"},
        )
    )
    assert not boundary.calls
    assert result.get("error") == "write_execution_disabled" or result.get("isError") is True


async def test_agent_cannot_grant_itself_access(boundary):
    response = await boundary.client.put(
        "/internal/admin/servers/alpha/access/bob",
        headers={**headers("bob"), "X-Admin": "true", "X-Permissions": "mcp:access:manage"},
    )
    assert response.status_code in (401, 403)
    assert not access.has_access("bob", "alpha")


async def test_tampered_jwt_owner_is_rejected(boundary):
    token = headers("bob")["Authorization"][7:]
    first, body, last = token.split(".")
    claims = json.loads(base64.urlsafe_b64decode(body + "=" * (-len(body) % 4)))
    claims["sub"] = "alice"
    body = base64.urlsafe_b64encode(json.dumps(claims).encode()).decode().rstrip("=")
    response = await boundary.client.post(
        "/mcp/",
        headers={"Authorization": f"Bearer {first}.{body}.{last}"},
        json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
    )
    assert response.status_code == 401


async def test_invoke_without_own_search_cannot_reuse_another_users_catalog(boundary):
    args = await found(boundary)
    result = payload(await rpc(boundary, "invoke_tool", args, auth=headers("bob")))
    assert result.get("error") == "tool_not_found"
    assert not boundary.calls


async def test_revocation_blocks_cached_http_invoke(boundary):
    args = await found(boundary)
    access.revoke_access("alice", "alpha")
    result = payload(await rpc(boundary, "invoke_tool", args))
    assert result.get("error") == "tool_not_found"
    assert not boundary.calls


async def test_revocation_while_waiting_for_connection_blocks_call(boundary, monkeypatch):
    args = await found(boundary)
    gateway = boundary.gateway
    checked = asyncio.Event()
    original = gateway.visible_servers

    async def visible(owner):
        result = await original(owner)
        checked.set()
        return result

    monkeypatch.setattr(gateway, "visible_servers", visible)
    # Занимаем все слоты: вызов уже прошёл первую ACL-проверку, но upstream ещё не вызван.
    held = []
    for _ in range(gateway.max_concurrent_connections):
        await gateway.connections.acquire()
        held.append(True)
    task = asyncio.create_task(gateway.invoke("alice", **args))
    try:
        await asyncio.wait_for(checked.wait(), 2)
        access.revoke_access("alice", "alpha")
    finally:
        for _ in held:
            gateway.connections.release()
    with pytest.raises(GatewayError, match="tool_not_found"):
        await asyncio.wait_for(task, 5)
    assert not boundary.calls


@pytest.mark.parametrize("tool", ["approve", "prepare_tool", "grant_access"])
async def test_readonly_main_has_no_approval_or_admin_tools(boundary, tool):
    result = await rpc(boundary, tool, {"approve": True, "user_id": "bob", "mcp_id": "alpha"})
    assert result.get("error") or result.get("result", {}).get("isError") is True
    assert not boundary.calls
    assert not access.has_access("bob", "alpha")


async def test_status_requires_signed_conversation(boundary):
    result = payload(await rpc(boundary, "approval_status", {}))
    assert result.get("error") == "approval_context_required"
    assert not boundary.calls
