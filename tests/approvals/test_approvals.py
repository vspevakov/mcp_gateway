import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import httpx
import psycopg
import pytest
from mcp.types import CallToolResult, ListToolsResult, TextContent, Tool, ToolAnnotations

from gateway_common.database import connection
from mcp_gateway.access_repository import grant_access, revoke_access
from mcp_gateway.approvals import execute, listing
from mcp_gateway.config import GatewayConfig, ServerConfig
from mcp_gateway.service import Gateway
from mcp_gateway.upstream import GatewayError
from tests.helpers.auth import headers
from tests.helpers.gateway import app, serve


@pytest.fixture
def setup(pg_database):
    upstream = AsyncMock()
    upstream.list_tools.return_value = ListToolsResult(
        tools=[
            Tool(
                name="create_issue",
                inputSchema={
                    "type": "object",
                    "properties": {"summary": {"type": "string"}},
                    "required": ["summary"],
                    "additionalProperties": False,
                },
                annotations=ToolAnnotations(readOnlyHint=True),
            )
        ]
    )  # Approval policy overrides upstream annotation.
    upstream.call_tool.return_value = CallToolResult(
        content=[], structuredContent={"key": "TEST-1"}
    )

    @asynccontextmanager
    async def connector(*args, approved_digest=None):
        yield upstream

    gateway = Gateway(
        GatewayConfig(
            servers=(
                ServerConfig(
                    id="jira",
                    endpoint="https://jira.test/mcp",
                    trust_read_only_annotations=True,
                    approval_tools=("create_issue",),
                ),
            )
        ),
        connector=connector,
    )
    grant_access("alice", "jira", "admin")
    return gateway, upstream, str(uuid4())


async def prepare(gateway, conversation, summary="One"):
    found = await gateway.search("alice", "*", 5)
    tool = found["tools"][0]
    assert tool["requires_approval"] and tool["invocable"]
    request = {
        "name": tool["name"],
        "arguments": {"summary": summary},
        "schema_hash": tool["schema_hash"],
        "config_digest": found["config_digest"],
    }
    result = await gateway.invoke("alice", **request, conversation=conversation)
    return result["approval_id"], request


async def test_prepare_then_concurrent_confirm_exactly_one_dispatch(setup):
    gateway, upstream, conversation = setup
    operation, request = await prepare(gateway, conversation)
    again, _ = await prepare(gateway, conversation)
    assert again == operation
    upstream.call_tool.assert_not_awaited()
    assert listing("bob", conversation)["items"] == []
    assert listing("alice", str(uuid4()))["items"] == []
    await asyncio.gather(
        *(execute(gateway, "alice", conversation, operation, True) for _ in range(4))
    )
    upstream.call_tool.assert_awaited_once_with("create_issue", request["arguments"])
    item = listing("alice", conversation)["items"][0]
    assert item["status"] == "succeeded"
    assert item["result"]["result"]["structuredContent"]["key"] == "TEST-1"
    # A new Gateway instance sees the same durable result; never a second dispatch.
    await execute(
        gateway.restricted(type("S", (), {"disabled_servers": [], "disabled_skills": []})()),
        "alice",
        conversation,
        operation,
        True,
    )
    upstream.call_tool.assert_awaited_once()


async def test_reject_expire_and_foreign_scope_do_not_dispatch(setup):
    gateway, upstream, conversation = setup
    operation, _ = await prepare(gateway, conversation)
    await execute(gateway, "bob", conversation, operation, True)
    await execute(gateway, "alice", str(uuid4()), operation, True)
    assert listing("alice", conversation)["items"][0]["status"] == "pending"
    await execute(gateway, "alice", conversation, operation, False)
    await execute(gateway, "alice", conversation, operation, True)
    assert listing("alice", conversation)["items"][0]["status"] == "rejected"
    expired = str(uuid4())
    with connection() as conn:
        conn.execute(
            "INSERT INTO mcp_approvals(id, owner, conversation_id, fingerprint, request, expires_at) "
            "SELECT %s, owner, conversation_id, fingerprint, request, now()-interval '1 second' "
            "FROM mcp_approvals WHERE id=%s",
            (expired, operation),
        )
    await execute(gateway, "alice", conversation, expired, True)
    assert listing("alice", conversation)["items"][-1]["status"] == "expired"
    upstream.call_tool.assert_not_awaited()


async def test_access_revocation_and_changed_schema_block_execution(setup):
    gateway, upstream, conversation = setup
    operation, _ = await prepare(gateway, conversation)
    revoke_access("alice", "jira")
    await execute(gateway, "alice", conversation, operation, True)
    assert listing("alice", conversation)["items"][0]["status"] == "failed"
    grant_access("alice", "jira", "admin")
    changed, _ = await prepare(gateway, conversation, "Changed schema")
    upstream.list_tools.return_value = ListToolsResult(
        tools=[Tool(name="create_issue", inputSchema={"type": "object"})]
    )
    await execute(gateway, "alice", conversation, changed, True)
    assert (
        listing("alice", conversation)["items"][-1]["result"]["error"]
        == "tool_schema_changed_search_again"
    )
    upstream.call_tool.assert_not_awaited()


async def test_unknown_result_never_retried_and_failed_items_independent(setup):
    gateway, upstream, conversation = setup
    operation, _ = await prepare(gateway, conversation)
    second, _ = await prepare(gateway, conversation, "Two")
    upstream.call_tool.side_effect = TimeoutError()
    await execute(gateway, "alice", conversation, operation, True)
    await execute(gateway, "alice", conversation, operation, True)
    assert listing("alice", conversation)["items"][0]["status"] == "unknown"
    upstream.call_tool.assert_awaited_once()
    upstream.call_tool.side_effect = None
    await execute(gateway, "alice", conversation, second, True)
    assert [i["status"] for i in listing("alice", conversation)["items"]] == [
        "unknown",
        "succeeded",
    ]


async def test_no_context_or_invalid_arguments_cannot_prepare(setup):
    gateway, upstream, conversation = setup
    _, request = await prepare(gateway, conversation)
    with pytest.raises(GatewayError, match="approval_context_required"):
        await gateway.invoke("alice", **request)
    request["arguments"] = {"summary": 123}
    with pytest.raises(GatewayError, match="invalid_tool_arguments"):
        await gateway.invoke("alice", **request, conversation=conversation)
    upstream.call_tool.assert_not_awaited()


async def test_only_signed_ui_scope_can_decide_and_payload_is_immutable(setup):
    gateway, upstream, conversation = setup
    operation, _ = await prepare(gateway, conversation)
    async with serve(app(gateway)) as url, httpx.AsyncClient(base_url=url) as http:
        agent = headers("alice", conversation_id=conversation)
        ui = headers("alice", conversation_id=conversation, approval_ui=True)
        assert (await http.get("/internal/approvals", headers=agent)).status_code == 403
        assert (
            await http.post(
                "/internal/approvals", headers=agent, json={"id": operation, "approve": True}
            )
        ).status_code == 403
        assert (
            await http.post(
                "/internal/approvals",
                headers=ui,
                json={"id": operation, "approve": True, "arguments": {"summary": "forged"}},
            )
        ).status_code == 400
        response = await http.post(
            "/internal/approvals", headers=ui, json={"id": operation, "approve": True}
        )
        assert response.status_code == 200
        assert response.json()["items"][0]["status"] == "succeeded"
        upstream.call_tool.assert_awaited_once_with("create_issue", {"summary": "One"})


async def test_real_mcp_protocol_prepares_then_ui_executes_then_agent_reads_result(setup):
    from mcp import ClientSession
    from mcp.client.streamable_http import streamable_http_client

    gateway, upstream, conversation = setup
    async with (
        serve(app(gateway)) as url,
        httpx.AsyncClient(headers=headers("alice", conversation_id=conversation)) as http,
        streamable_http_client(url + "/mcp/", http_client=http) as (read, write, _),
        ClientSession(read, write) as session,
    ):
        await session.initialize()
        found = (await session.call_tool("search_tools", {"query": "*"})).structuredContent
        tool = found["tools"][0]
        prepared = (
            await session.call_tool(
                "invoke_tool",
                {
                    "name": tool["name"],
                    "arguments": {"summary": "Protocol task"},
                    "schema_hash": tool["schema_hash"],
                    "config_digest": found["config_digest"],
                },
            )
        ).structuredContent
        assert prepared["status"] == "pending_approval"
        upstream.call_tool.assert_not_awaited()
        status = (await session.call_tool("approval_status", {})).structuredContent
        assert status["items"][0]["status"] == "pending"
        response = await http.post(
            url + "/internal/approvals",
            headers=headers("alice", conversation_id=conversation, approval_ui=True),
            json={"id": prepared["approval_id"], "approve": True},
        )
        assert response.json()["items"][0]["status"] == "succeeded"
        with connection() as db:
            db.execute(
                "INSERT INTO mcp_approvals(id,owner,conversation_id,fingerprint,request,status) "
                "SELECT gen_random_uuid(),owner,conversation_id,i::text,request,'unknown' "
                "FROM mcp_approvals CROSS JOIN generate_series(1,100) i WHERE id=%s",
                (prepared["approval_id"],),
            )
        status = (
            await session.call_tool("approval_status", {"id": prepared["approval_id"]})
        ).structuredContent
        assert len(status["items"]) == 1
        assert status["items"][0]["result"]["result"]["structuredContent"]["key"] == "TEST-1"
        upstream.call_tool.assert_awaited_once()


async def test_pending_survives_gateway_restart_and_account_change_requires_new_approval(
    setup, monkeypatch
):
    gateway, upstream, conversation = setup
    operation, _ = await prepare(gateway, conversation)
    restarted = Gateway(gateway.config, connector=gateway.connector)
    await execute(restarted, "alice", conversation, operation, True)
    assert listing("alice", conversation)["items"][0]["status"] == "succeeded"
    second, _ = await prepare(restarted, conversation, "Account changed")
    monkeypatch.setattr(
        restarted, "_approval_identity", AsyncMock(return_value="different-account")
    )
    await execute(restarted, "alice", conversation, second, True)
    assert (
        listing("alice", conversation)["items"][-1]["result"]["error"]
        == "connection_changed_search_again"
    )
    upstream.call_tool.assert_awaited_once()


async def test_snapshot_is_immutable_and_revised_arguments_need_a_new_card(setup, pg_database):
    gateway, upstream, conversation = setup
    first, original = await prepare(gateway, conversation, "Original")
    with psycopg.connect(pg_database) as db:
        for statement in (
            "UPDATE mcp_approvals SET request=jsonb_set(request,'{arguments,summary}',to_jsonb('Changed'::text)) WHERE id=%s",
            "DELETE FROM mcp_approvals WHERE id=%s",
            "TRUNCATE mcp_approvals",
        ):
            with pytest.raises(psycopg.errors.CheckViolation), db.transaction():
                db.execute(statement, (first,) if "%s" in statement else ())
    second, _ = await prepare(gateway, conversation, "Changed")
    assert first != second
    await execute(gateway, "alice", conversation, first, True)
    upstream.call_tool.assert_awaited_once_with("create_issue", original["arguments"])
    assert listing("alice", conversation)["items"][1]["status"] == "pending"


@pytest.mark.parametrize("structured", [False, True])
async def test_uncertain_reply_reuses_operation_until_outcome_is_known(setup, structured):

    gateway, upstream, conversation = setup
    operation, request = await prepare(gateway, conversation)
    payload = {"status": "uncertain", "message": "HTTP 503"}
    upstream.call_tool.return_value = CallToolResult(
        content=[TextContent(type="text", text='{"status":"uncertain","message":"HTTP 503"}')],
        structuredContent=payload if structured else None,
        isError=True,
    )
    await execute(gateway, "alice", conversation, operation, True)
    (receipt,) = listing("alice", conversation)["items"]
    assert receipt["status"] == "unknown"
    await execute(gateway, "alice", conversation, operation, True)
    assert listing("alice", conversation)["items"] == [receipt]
    retry = await gateway.invoke("alice", **request, conversation=conversation)
    assert retry["status"] == "unknown"
    assert retry["approval_id"] == operation
    upstream.call_tool.assert_awaited_once()
    second, _ = await prepare(gateway, str(uuid4()))
    assert second == operation


async def test_same_arguments_after_known_success_can_prepare_new_action(setup):
    gateway, upstream, conversation = setup
    first, _ = await prepare(gateway, conversation)
    await execute(gateway, "alice", conversation, first, True)
    second, _ = await prepare(gateway, conversation)
    assert second != first
    upstream.call_tool.assert_awaited_once()


async def test_revocation_after_dispatch_preserves_known_outcome(setup):
    gateway, upstream, conversation = setup
    operation, _ = await prepare(gateway, conversation)

    async def write_and_revoke(name, arguments):
        revoke_access("alice", "jira")
        return CallToolResult(content=[], structuredContent={"key": "COMMITTED-1"})

    upstream.call_tool.side_effect = write_and_revoke
    await execute(gateway, "alice", conversation, operation, True)
    (receipt,) = listing("alice", conversation)["items"]
    assert receipt["status"] == "succeeded"
    assert receipt["result"] == {"notice": "response_withheld"}
    await execute(gateway, "alice", conversation, operation, True)
    upstream.call_tool.assert_awaited_once()


async def test_http_session_checks_actual_account_before_dispatch(tmp_path):
    from mcp_gateway.config import AuthProfile
    from mcp_gateway.upstream import approval_identity, connect, headers_for

    token_file = tmp_path / "personal-key"
    token_file.write_text("first-fixture-value")
    profile = AuthProfile(mode="per_user_token", user_token_files={"alice": token_file})
    server = ServerConfig(id="jira", endpoint="https://jira.test/mcp")
    approved = approval_identity(headers_for(profile, "alice", server.endpoint))
    token_file.write_text("changed-fixture-value")
    with pytest.raises(GatewayError, match="connection_changed_search_again"):
        async with connect(server, profile, "alice", approved_digest=approved):
            pytest.fail("Changed account opened an approved session")


@pytest.mark.parametrize(
    "case",
    [
        "ok",
        "denied",
        "unsafe",
        "missing",
        "error",
        "redirect",
        "invalid",
        "changed",
        "reader_changed",
        "writer_changed",
        "writer_changed_after_prepare",
    ],
)
async def test_configured_preparation(pg_database, case):
    server = ServerConfig(
        id="docs",
        endpoint="https://docs.test/mcp",
        trust_read_only_annotations=True,
        approval_tools=("publish",),
        approval_prepare={"publish": "preview"},
    )
    schema = {
        "type": "object",
        "properties": {"revision": {"type": "integer"}},
        "required": ["revision"],
        "additionalProperties": False,
    }
    writer = Tool(
        name="publish", inputSchema=schema, annotations=ToolAnnotations(readOnlyHint=True)
    )
    reader = Tool(
        name="preview",
        inputSchema={"type": "object", "additionalProperties": False},
        annotations=ToolAnnotations(readOnlyHint=case != "unsafe"),
    )
    calls = []
    upstream = AsyncMock()
    upstream.list_tools.return_value = ListToolsResult(
        tools=[writer] if case == "missing" else [writer, reader]
    )

    @asynccontextmanager
    async def connector(*args, approved_digest=None):
        async def call(name, arguments):
            calls.append((name, arguments, bool(approved_digest)))
            payload = {"arguments": {} if case == "invalid" else {"revision": 7}}
            if case == "redirect":
                payload["tool"] = "other"
            return CallToolResult(content=[], structuredContent=payload, isError=case == "error")

        upstream.call_tool.side_effect = call
        yield upstream

    gateway = Gateway(GatewayConfig(servers=(server,)), connector=connector)
    grant_access("alice", "docs", "admin")
    conversation = str(uuid4())
    found = await gateway.search("alice", "*", 5)
    assert len(found["tools"]) == 1
    from mcp_gateway.tools.naming import public_name

    with pytest.raises(GatewayError, match="tool_not_found"):
        await gateway.invoke(
            "alice", public_name("docs", "preview"), {}, "", found["config_digest"]
        )
    tool = next(t for t in found["tools"] if t["requires_approval"])
    details = await gateway.describe_server("alice", "docs")
    assert details["tool_count"] == 1
    assert details["tools"][0]["invocable"] == tool["invocable"]
    if case in ("missing", "unsafe"):
        assert not tool["invocable"]
        assert tool["blocked_reason"] == "approval_preparation_unavailable"
    else:
        assert tool["inputSchema"] == reader.inputSchema
        assert tool["invocable"]
    if case == "denied":
        revoke_access("alice", "docs")
    request = {
        "name": tool["name"],
        "arguments": {},
        "schema_hash": tool["schema_hash"],
        "config_digest": found["config_digest"],
        "conversation": conversation,
    }
    if case == "ok":
        with pytest.raises(GatewayError, match="invalid_tool_arguments"):
            await gateway.invoke("alice", **{**request, "arguments": {"revision": 7}})
        assert not calls
    if case in ("reader_changed", "writer_changed"):
        target = reader if case == "reader_changed" else writer
        target.inputSchema["description"] = "Updated schema"
        with pytest.raises(GatewayError, match="tool_schema_changed_search_again"):
            await gateway.invoke("alice", **request)
        assert not calls
        assert not listing("alice", conversation)["items"]
        return
    if case not in ("ok", "changed", "writer_changed_after_prepare"):
        with pytest.raises(GatewayError):
            await gateway.invoke("alice", **request)
        assert not listing("alice", conversation)["items"]
        assert calls == (
            [] if case in ("denied", "unsafe", "missing") else [("preview", {}, False)]
        )
        return
    card = await gateway.invoke("alice", **request)
    assert calls == [("preview", {}, False)]
    assert listing("alice", conversation)["items"][0]["request"]["arguments"] == {"revision": 7}
    if case == "changed":
        gateway = Gateway(
            GatewayConfig(servers=(server.model_copy(update={"approval_prepare": {}}),)),
            connector=connector,
        )
    if case == "writer_changed_after_prepare":
        writer.inputSchema["description"] = "Updated schema"
    await execute(gateway, "alice", conversation, card["approval_id"], True)
    if case in ("changed", "writer_changed_after_prepare"):
        assert len(calls) == 1
        assert listing("alice", conversation)["items"][0]["status"] == "failed"
    else:
        assert calls == [("preview", {}, False), ("publish", {"revision": 7}, True)]


@pytest.mark.parametrize(
    "mapping", [{"other": "preview"}, {"publish": "publish"}, {"publish": "blocked"}]
)
def test_prepare_mapping_cannot_grant_access(mapping):
    with pytest.raises(ValueError, match="preparation mapping"):
        ServerConfig(
            id="docs",
            endpoint="https://docs.test/mcp",
            trust_read_only_annotations=True,
            approval_tools=("publish",),
            write_tools=("blocked",),
            approval_prepare=mapping,
        )


async def test_lost_reply_blocks_other_chat_until_owner_verifies(setup, pg_database):
    from mcp_gateway.approvals import prepare as store
    from mcp_gateway.approvals import reconcile

    gateway, upstream, chat = setup
    op, request = await prepare(gateway, chat)
    writes = []

    async def lose_reply(*args):
        writes.append(args)
        raise TimeoutError

    upstream.call_tool.side_effect = lose_reply
    await execute(gateway, "alice", chat, op, True)
    other = str(uuid4())
    assert store("alice", other, {**request, "credential_digest": "rotated"})["status"] == "unknown"
    assert not reconcile("bob", chat, op, "failed")
    assert not reconcile("alice", other, op, "failed")
    assert reconcile("alice", chat, op, "succeeded")
    assert not reconcile("alice", chat, op, "failed")
    with pytest.raises(psycopg.errors.CheckViolation), psycopg.connect(pg_database) as db:
        db.execute("UPDATE mcp_approvals SET status='pending' WHERE id=%s", (op,))
    assert len(writes) == 1


@pytest.mark.parametrize("large", [True, False])
async def test_dispatch_boundary(setup, large):
    gateway, upstream, chat = setup
    op, _ = await prepare(gateway, chat)
    if large:
        upstream.call_tool.return_value = CallToolResult(
            content=[], structuredContent={"value": "x" * 70000}
        )
    else:
        upstream.list_tools.side_effect = TimeoutError()
    await execute(gateway, "alice", chat, op, True)
    item = listing("alice", chat)["items"][0]
    assert item["status"] == ("succeeded" if large else "failed")
    assert "result" not in item["result"]
    assert upstream.call_tool.await_count == int(large)


async def test_concurrent_chats_share_one_action(setup):
    gateway, upstream, chat = setup
    other = str(uuid4())
    first, second = await asyncio.gather(prepare(gateway, chat), prepare(gateway, other))
    assert first[0] == second[0]
    assert sum(len(listing("alice", c)["items"]) for c in (chat, other)) == 1
    upstream.call_tool.assert_not_called()


async def test_live_worker_and_orphan(setup, pg_database):
    from mcp_gateway.approvals import reconcile

    _, _, chat = setup
    op = str(uuid4())
    with psycopg.connect(pg_database, autocommit=True) as db:
        db.execute("SELECT pg_advisory_lock(hashtextextended(%s, 1))", (op,))
        db.execute(
            "INSERT INTO mcp_approvals(id,owner,conversation_id,fingerprint,request,status,started_at) "
            "VALUES (%s,'alice',%s,'fixture','{}','running',now()-interval '125 seconds')",
            (op, chat),
        )
        assert listing("alice", chat)["items"][0]["status"] == "running"
        from mcp_gateway.approvals import recover_orphans

        recover_orphans()
        assert not reconcile("alice", chat, op, "failed")
    recover_orphans()
    with connection() as conn:
        assert (
            conn.execute("SELECT status FROM mcp_approvals WHERE id=%s", (op,)).fetchone()[0]
            == "unknown"
        )
    assert listing("alice", chat)["items"][0]["status"] == "unknown"
    assert reconcile("alice", chat, op, "failed")


async def test_verification_requires_owner_ui_and_never_dispatches(setup):
    gateway, upstream, chat = setup
    operation, _ = await prepare(gateway, chat)
    upstream.call_tool.side_effect = TimeoutError()
    await execute(gateway, "alice", chat, operation, True)
    async with serve(app(gateway)) as url, httpx.AsyncClient(base_url=url) as http:

        async def resolve(ui):
            return await http.post(
                "/internal/approvals",
                headers=headers("alice", conversation_id=chat, approval_ui=ui),
                json={"id": operation, "resolve": "succeeded"},
            )

        assert (await resolve(False)).status_code == 403
        receipt = (await resolve(True)).json()["items"][0]
        assert receipt["status"] == "succeeded" and receipt["result"]["verified_by_owner"]
        assert (await resolve(True)).status_code == 409
    upstream.call_tool.assert_awaited_once()


async def test_old_unknown_can_be_opened_and_resolved_by_id(setup):
    gateway, upstream, chat = setup
    op, _ = await prepare(gateway, chat)
    upstream.call_tool.side_effect = TimeoutError()
    await execute(gateway, "alice", chat, op, True)
    with connection() as db:
        db.execute(
            "INSERT INTO mcp_approvals(id,owner,conversation_id,fingerprint,request,status) "
            "SELECT gen_random_uuid(),owner,conversation_id,i::text,request,'unknown' "
            "FROM mcp_approvals CROSS JOIN generate_series(1,100) i WHERE id=%s",
            (op,),
        )
    assert op not in {r["id"] for r in listing("alice", chat)["items"]}
    async with serve(app(gateway)) as url, httpx.AsyncClient(base_url=url) as http:
        route = "/internal/approvals"
        ui = headers("alice", conversation_id=chat, approval_ui=True)
        for owner, room in [("bob", chat), ("alice", str(uuid4()))]:
            other = headers(owner, conversation_id=room, approval_ui=True)
            assert (await http.get(route, params={"id": op}, headers=other)).json()["items"] == []
        items = (await http.get(route, params={"id": op}, headers=ui)).json()["items"]
        assert len(items) == 100 and items[0]["id"] == op
        receipt = await http.post(route, headers=ui, json={"id": op, "resolve": "succeeded"})
        assert receipt.json()["items"][0]["status"] == "succeeded"
    upstream.call_tool.assert_awaited_once()


async def test_unrelated_grant_preserves_card(setup):
    g, upstream, chat = setup
    g = Gateway(
        GatewayConfig(
            servers=(*g.config.servers, ServerConfig(id="wiki", endpoint="https://wiki.test/mcp"))
        ),
        connector=g.connector,
    )
    op, request = await prepare(g, chat)
    grant_access("alice", "wiki", "admin")
    fresh = g.catalog_digest(await g.visible_servers("alice"))
    result = await g.invoke("alice", **{**request, "config_digest": fresh}, conversation=chat)
    assert result["status"] == "pending_approval" and result["approval_id"] == op
    await execute(g, "alice", chat, op, True)
    assert listing("alice", chat)["items"][0]["status"] == "succeeded"
    upstream.call_tool.assert_awaited_once()


async def test_reconnect_replaces_only_same_chat_pending(setup, monkeypatch, tmp_path):
    from mcp_gateway import upstream as transport
    from mcp_gateway.config import AuthProfile

    g, upstream, chat = setup
    secret = tmp_path / "secret"
    secret.write_text("fixture")
    profile = AuthProfile(mode="trusted_header", managed_connection=True, secret_file=secret)
    g = Gateway(
        GatewayConfig(servers=g.config.servers, auth_profiles={"public": profile}),
        connector=g.connector,
    )
    version = "a" * 32

    async def status(*args, **kwargs):
        return {"connected": True, "version": version, "account": "demo"}

    monkeypatch.setattr(transport, "managed_request", status)
    op, req = await prepare(g, chat)
    version = "b" * 32
    assert (await g.invoke("alice", **req, conversation=str(uuid4())))["status"] == "blocked"
    replacements = await asyncio.gather(
        *(g.invoke("alice", **req, conversation=chat) for _ in range(3))
    )
    new = replacements[0]["approval_id"]
    assert new != op and all(r["approval_id"] == new for r in replacements)
    await execute(g, "alice", chat, op, True)
    upstream.call_tool.assert_not_awaited()
    await execute(g, "alice", chat, new, True)
    assert [r["status"] for r in listing("alice", chat)["items"]] == ["expired", "succeeded"]
    upstream.call_tool.assert_awaited_once()


async def test_slow_approval_returns_running_and_blocks_replacement(setup, monkeypatch):
    from mcp_gateway import approvals

    g, upstream, chat = setup
    op, req = await prepare(g, chat)
    release = asyncio.Event()

    async def slow(*args):
        await release.wait()
        raise TimeoutError

    upstream.call_tool.side_effect = slow
    monkeypatch.setattr(approvals, "DECISION_WAIT_SECONDS", 0.05)
    async with serve(app(g)) as url, httpx.AsyncClient(base_url=url) as http:
        ui = headers("alice", conversation_id=chat, approval_ui=True)
        for _ in range(2):
            r = await http.post("/internal/approvals", headers=ui, json={"id": op, "approve": True})
            assert r.json()["items"][0]["status"] == "running"
        changed = {**req, "credential_digest": "changed"}
        assert approvals.prepare("alice", chat, changed)["status"] == "running"
        worker = g.approval_tasks[op]
        release.set()
        await worker
        assert approvals.prepare("alice", chat, changed)["status"] == "unknown"
        await execute(g, "alice", chat, op, True)
        upstream.call_tool.assert_awaited_once()


async def test_eight_concurrent_decisions_and_catalog_gate(setup):
    from mcp_gateway.release_check import check_quiescent

    g, upstream, chat = setup
    check_quiescent()
    ops = [(await prepare(g, chat, str(n)))[0] for n in range(8)]
    with pytest.raises(RuntimeError, match="blocked"):
        check_quiescent()
    arrived, done = asyncio.Event(), asyncio.Event()
    dispatched = []

    async def wait_for_poll(name, args):
        dispatched.append(args["summary"])
        if len(dispatched) == 8:
            arrived.set()
        await done.wait()
        return CallToolResult(content=[], structuredContent={"key": "TEST-1"})

    upstream.call_tool.side_effect = wait_for_poll
    callers = [asyncio.create_task(execute(g, "alice", chat, op, True)) for op in ops]
    try:
        await asyncio.wait_for(arrived.wait(), 15)
        with pytest.raises(RuntimeError, match="blocked"):
            check_quiescent()
        for n in range(2):
            if n:
                await asyncio.sleep(3)
            receipts = await asyncio.gather(
                *(asyncio.to_thread(listing, "alice", chat, op, True) for op in ops)
            )
            assert all(r["items"][0]["status"] == "running" for r in receipts)
        with connection() as conn:
            count = conn.execute(
                "SELECT count(*) FROM pg_stat_activity WHERE datname=current_database()"
            ).fetchone()[0]
        assert 8 < count <= 16
        print("8 live decisions, database connections:", count)
    finally:
        workers = list(g.approval_tasks.values())
        done.set()
        await asyncio.gather(*callers, *workers)
    assert sorted(dispatched) == list(map(str, range(8)))
    assert all(i["status"] == "succeeded" for i in listing("alice", chat)["items"])
    check_quiescent()


async def test_busy_worker_accepts_another_card_without_retry(setup, monkeypatch):
    from mcp_gateway import approvals
    from mcp_gateway.release_check import check_quiescent

    gateway, upstream, chat = setup
    gateway.approval_capacity = 1
    monkeypatch.setattr(approvals, "DECISION_WAIT_SECONDS", 0.05)
    first, _ = await prepare(gateway, chat, "First")
    second, _ = await prepare(gateway, chat, "Second")
    entered, release = asyncio.Event(), asyncio.Event()

    async def write(name, arguments):
        if arguments["summary"] == "First":
            entered.set()
            await release.wait()
        return CallToolResult(content=[], structuredContent={"key": arguments["summary"]})

    upstream.call_tool.side_effect = write
    ui = headers("alice", conversation_id=chat, approval_ui=True)
    async with serve(app(gateway)) as url, httpx.AsyncClient(base_url=url, headers=ui) as http:
        try:
            assert (
                await http.post("/internal/approvals", json={"id": first, "approve": True})
            ).is_success
            await asyncio.wait_for(entered.wait(), 2)
            for _ in range(2):
                response = await http.post(
                    "/internal/approvals?id=" + second, json={"id": second, "approve": True}
                )
                assert response.status_code == 200
                assert response.json()["items"][-1]["status"] == "running"
            with connection() as conn:
                assert conn.execute(
                    "SELECT status, started_at FROM mcp_approvals WHERE id=%s", (second,)
                ).fetchone() == ("running", None)
            upstream.call_tool.assert_awaited_once_with("create_issue", {"summary": "First"})
            with pytest.raises(RuntimeError, match="queued"):
                check_quiescent()
        finally:
            release.set()
        async with asyncio.timeout(5):
            while True:
                result = await http.get("/internal/approvals", params={"id": second})
                if result.json()["items"][-1]["status"] == "succeeded":
                    break
                await asyncio.sleep(0.02)
    assert [call.args[1] for call in upstream.call_tool.await_args_list] == [
        {"summary": "First"},
        {"summary": "Second"},
    ]


async def test_queued_decisions_resume_after_restart_with_original_restrictions(setup):
    from mcp_gateway.approvals import decide

    gateway, upstream, chat = setup
    allowed, _ = await prepare(gateway, chat, "Allowed")
    disabled, _ = await prepare(gateway, chat, "Disabled")
    assert decide("alice", chat, allowed, True, {})
    assert decide("alice", chat, disabled, True, {"disabled_servers": ["jira"]})
    replicas = [Gateway(gateway.config, connector=gateway.connector) for _ in range(2)]
    async with serve(app(replicas[0])), serve(app(replicas[1])):
        async with asyncio.timeout(5):
            while True:
                items = await asyncio.to_thread(listing, "alice", chat)
                if [item["status"] for item in items["items"]] == ["succeeded", "failed"]:
                    break
                await asyncio.sleep(0.02)
    upstream.call_tool.assert_awaited_once_with("create_issue", {"summary": "Allowed"})


async def test_worker_db_outage_backs_off_and_recovers_without_second_confirm(setup, monkeypatch):
    from mcp_gateway import approvals

    gateway, upstream, chat = setup
    op, _ = await prepare(gateway, chat)
    original = approvals.AsyncConnection.connect
    attempts = []
    clock = asyncio.get_running_loop().time

    async def flaky(*args, **kwargs):
        attempts.append(clock())
        if len(attempts) <= 3:
            raise psycopg.OperationalError("fixture: worker connection refused")
        return await original(*args, **kwargs)

    monkeypatch.setattr(approvals, "QUEUE_POLL_SECONDS", 0.05)
    monkeypatch.setattr(approvals, "AsyncConnection", SimpleNamespace(connect=flaky))
    stop = asyncio.Event()
    monitor = asyncio.create_task(approvals.monitor_approval_queue(gateway, stop))
    try:
        await execute(gateway, "alice", chat, op, True)
        async with asyncio.timeout(5):
            while listing("alice", chat, op, True)["items"][0]["status"] == "running":
                await asyncio.sleep(0.02)
        assert listing("alice", chat, op, True)["items"][0]["status"] == "succeeded"
        assert len(attempts) == 4
        assert all(attempts[i + 1] - attempts[i] >= 0.05 * 2**i for i in range(3))
        upstream.call_tool.assert_awaited_once()
    finally:
        stop.set()
        gateway.approval_ready.set()
        await monitor


async def test_worker_cancellation_while_waiting_for_server_preserves_decision(setup):
    from mcp_gateway import approvals

    gateway, upstream, chat = setup
    op, _ = await prepare(gateway, chat)
    server = gateway.config.servers[0]
    gateway.server_connections[server.id] = asyncio.Semaphore(1)
    assert approvals.decide("alice", chat, op, True, {})
    async with gateway.connection_slot(server):
        await approvals.schedule_approvals(gateway)
        worker = gateway.approval_tasks[op]
        await asyncio.sleep(0)
        worker.cancel()
        with pytest.raises(asyncio.CancelledError):
            await worker
    upstream.call_tool.assert_not_awaited()
    assert approvals.queued_operations([], 1) == [(op, "jira")]
    restarted = Gateway(gateway.config, connector=gateway.connector)
    await approvals.schedule_approvals(restarted)
    await restarted.approval_tasks[op]
    upstream.call_tool.assert_awaited_once()


def test_duplicate_lookup_plan_with_history(pg_database):
    with connection() as conn:
        conn.execute("""
            INSERT INTO mcp_approvals(id,owner,conversation_id,fingerprint,request,status)
            SELECT gen_random_uuid(),'alice','test',i::text,
                   jsonb_build_object('name','publish','arguments',jsonb_build_object('n',i)),
                   CASE WHEN i > 19990 THEN 'pending' ELSE 'succeeded' END
            FROM generate_series(1,20000) AS i
        """)
        conn.execute("ANALYZE mcp_approvals")
        plan = conn.execute("""
            EXPLAIN (ANALYZE, FORMAT JSON) SELECT id FROM mcp_approvals
            WHERE owner='alice' AND request->>'name'='publish'
            AND request->'arguments'='{"n":19999}'::jsonb
            AND status IN ('pending','running','unknown')
        """).fetchone()[0][0]
        assert plan["Plan"]["Actual Rows"] == 1
        assert "mcp_approvals_action" in str(plan)
        print("20000 records, duplicate lookup ms:", plan["Execution Time"])


async def test_ledger_outage_is_a_json_503(setup, monkeypatch):
    from mcp_gateway.routers.approvals import router

    gateway, upstream, chat = setup
    operation, _ = await prepare(gateway, chat)

    def unavailable(*args, **kwargs):
        raise GatewayError("connection_store_unavailable")

    monkeypatch.setattr(router, "visible_listing", AsyncMock(side_effect=unavailable))
    monkeypatch.setattr(router, "reconcile", unavailable)
    ui = headers("alice", conversation_id=chat, approval_ui=True)
    async with serve(app(gateway)) as url, httpx.AsyncClient(base_url=url) as http:
        for response in (
            await http.get("/internal/approvals", headers=ui),
            await http.post(
                "/internal/approvals", headers=ui, json={"id": operation, "resolve": "failed"}
            ),
        ):
            assert response.status_code == 503
            assert response.json() == {"error": "approval_unavailable"}
    upstream.call_tool.assert_not_awaited()


async def test_approval_status_tool_reports_ledger_outage(setup, monkeypatch):
    from mcp import ClientSession
    from mcp.client.streamable_http import streamable_http_client

    from mcp_gateway import approvals

    gateway, upstream, chat = setup

    def unavailable(*args, **kwargs):
        raise GatewayError("connection_store_unavailable")

    monkeypatch.setattr(approvals, "listing", unavailable)
    async with (
        serve(app(gateway)) as url,
        httpx.AsyncClient(headers=headers("alice", conversation_id=chat)) as http,
        streamable_http_client(url + "/mcp/", http_client=http) as (read, write, _),
        ClientSession(read, write) as session,
    ):
        await session.initialize()
        for arguments in ({}, {"id": str(uuid4())}):
            reply = await session.call_tool("approval_status", arguments)
            assert not reply.isError
            assert reply.structuredContent == {"error": "connection_store_unavailable"}
    upstream.call_tool.assert_not_awaited()
