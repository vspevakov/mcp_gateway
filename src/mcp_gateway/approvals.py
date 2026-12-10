"""Durable approval ledger. A claimed operation is never automatically dispatched twice."""

import asyncio
import hashlib
import json
import logging
from contextlib import nullcontext
from dataclasses import dataclass
from uuid import uuid4

from psycopg import AsyncConnection
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from gateway_common.database import connection, database_url
from mcp_gateway.selection import CapabilitySelection, selection_data
from mcp_gateway.upstream import GatewayError

# Fast executions can return a final receipt on the original HTTP request.
DECISION_WAIT_SECONDS = 5
QUEUE_POLL_SECONDS = 1
MAX_QUEUE_BACKOFF_SECONDS = 30


def recover_orphans():
    """A live executor owns the session lock, even during a long MCP call."""
    with connection() as conn:
        conn.execute(
            "UPDATE mcp_approvals SET status='unknown' "
            "WHERE status='running' AND started_at < now()-interval '2 minutes' "
            "AND pg_try_advisory_xact_lock(hashtextextended(id::text, 1))"
        )


async def monitor_orphans(stop):
    while not stop.is_set():
        try:
            await asyncio.to_thread(recover_orphans)
        except GatewayError:
            logging.getLogger(__name__).warning("MCP approval recovery unavailable")
        try:
            await asyncio.wait_for(stop.wait(), 20)
        except TimeoutError:
            continue


def _expire(conn, owner, conversation):
    # Serialize ledger decisions across chats, never hold this lock during MCP I/O.
    conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (owner,))
    conn.execute(
        "UPDATE mcp_approvals SET status='expired' WHERE owner=%s AND conversation_id=%s "
        "AND status='pending' AND expires_at<=now()",
        (owner, conversation),
    )
    # A worker may have died after dispatch. Never retry an uncertain external write.
    conn.execute(
        "UPDATE mcp_approvals SET status='unknown' WHERE owner=%s AND conversation_id=%s "
        "AND status='running' AND started_at < now()-interval '2 minutes' "
        "AND pg_try_advisory_xact_lock(hashtextextended(id::text, 1))",
        (owner, conversation),
    )


def prepare(owner, conversation, request):
    fingerprint = hashlib.sha256(json.dumps(request, sort_keys=True).encode()).hexdigest()
    with connection() as conn:
        _expire(conn, owner, conversation)
        existing = conn.execute(
            "SELECT id, status, conversation_id, fingerprint FROM mcp_approvals WHERE owner=%s "
            "AND request->>'name'=%s AND request->'arguments'=%s "
            "AND (status IN ('running','unknown') "
            "OR (status='pending' AND expires_at>now())) "
            "ORDER BY (status='pending'), created_at LIMIT 1",
            (owner, request["name"], Jsonb(request["arguments"])),
        ).fetchone()
        if existing:
            operation, status, original_chat, original_hash = existing
            if (
                status == "pending"
                and original_chat == conversation
                and original_hash == fingerprint
            ):
                return {"approval_id": str(operation), "status": "pending_approval"}
            if status == "pending" and original_chat == conversation:
                # Same action, different binding. Retire the old immutable card
                # under the same owner lock and transaction as the new insert.
                conn.execute(
                    "UPDATE mcp_approvals SET status='expired' WHERE id=%s AND status='pending'",
                    (operation,),
                )
            else:
                return {
                    "approval_id": str(operation),
                    "conversation_id": original_chat,
                    "status": "blocked" if status == "pending" else status,
                    "message": "Review the existing action in its original chat before proposing it again.",
                }
        count = conn.execute(
            "SELECT count(*) FROM mcp_approvals WHERE owner=%s AND conversation_id=%s "
            "AND (status='pending' OR (status='running' AND queued_at IS NOT NULL AND started_at IS NULL))",
            (owner, conversation),
        ).fetchone()[0]
        if count >= 50:
            raise GatewayError("approval_limit_reached")
        row = conn.execute(
            "INSERT INTO mcp_approvals(id,owner,conversation_id,fingerprint,request) "
            "VALUES (%s,%s,%s,%s,%s) ON CONFLICT (owner,conversation_id,fingerprint) "
            "WHERE status='pending' DO UPDATE SET fingerprint=EXCLUDED.fingerprint RETURNING id",
            (uuid4(), owner, conversation, fingerprint, Jsonb(request)),
        ).fetchone()
    return {
        "approval_id": str(row[0]),
        "status": "pending_approval",
        "message": "Prepared, NOT executed. Prepare other requested tasks, then ask the user to confirm the cards in chat. Do not repeat this call.",
    }


def listing(owner, conversation, focus=None, single=False):
    query = (
        "SELECT id, request, status, result, created_at, expires_at, "
        "((status='pending' AND expires_at<=now()) OR "
        "(status='running' AND started_at<now()-interval '2 minutes')) AS stale "
        "FROM mcp_approvals WHERE owner=%s AND conversation_id=%s "
    )
    query += (
        "AND id=%s::uuid"
        if single
        else (
            "ORDER BY (id=%s::uuid) DESC, (status='pending') DESC, "
            "(status='unknown') DESC, (status='running') DESC, "
            "created_at DESC, id DESC LIMIT 100"
        )
    )
    params = (owner, conversation, focus)
    with connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        rows = cur.execute(query, params).fetchall()
        if any(row["stale"] for row in rows):
            _expire(conn, owner, conversation)
            rows = cur.execute(query, params).fetchall()
    for row in rows:
        del row["stale"]
    return {
        "items": [
            {
                **r,
                "request": {k: v for k, v in r["request"].items() if k != "credential_digest"},
                "id": str(r["id"]),
                "created_at": r["created_at"].isoformat(),
                "expires_at": r["expires_at"].isoformat(),
            }
            for r in sorted(rows, key=lambda row: row["created_at"])
        ]
    }


def decide(owner, conversation, operation, approve, selection):
    with connection() as conn:
        _expire(conn, owner, conversation)
        # Older installations may already have several pending cards for one action.
        if (
            approve
            and conn.execute(
                "SELECT 1 FROM mcp_approvals a JOIN mcp_approvals b ON b.owner=a.owner "
                "AND b.request->>'name'=a.request->>'name' "
                "AND b.request->'arguments'=a.request->'arguments' "
                "WHERE a.id=%s AND a.owner=%s AND a.conversation_id=%s AND b.id<>a.id "
                "AND (b.status IN ('running','unknown') OR "
                "(b.status='succeeded' AND b.finished_at>=a.created_at)) LIMIT 1",
                (operation, owner, conversation),
            ).fetchone()
        ):
            conn.execute(
                "UPDATE mcp_approvals SET status='expired' WHERE id=%s AND status='pending'",
                (operation,),
            )
            return False
        if not approve:
            conn.execute(
                "UPDATE mcp_approvals SET status='rejected', started_at=now() "
                "WHERE id=%s AND owner=%s AND conversation_id=%s AND status='pending' "
                "AND expires_at>clock_timestamp()",
                (operation, owner, conversation),
            )
            return False
        return bool(
            conn.execute(
                "UPDATE mcp_approvals SET status='running', queued_at=clock_timestamp(), "
                "approval_selection=%s "
                "WHERE id=%s AND owner=%s AND conversation_id=%s AND status='pending' "
                "AND expires_at>clock_timestamp()",
                (Jsonb(selection), operation, owner, conversation),
            ).rowcount
        )


def finish(operation, status, result):
    with connection() as conn:
        conn.execute(
            "UPDATE mcp_approvals SET status=%s,result=%s,finished_at=now() "
            "WHERE id=%s AND status IN ('running','unknown') AND finished_at IS NULL",
            (status, Jsonb(result), operation),
        )


async def persist_outcome(operation, status, result):
    # Retry only the conditional ledger update, never the external call.
    for attempt in range(3):
        try:
            await asyncio.to_thread(finish, operation, status, result)
            return
        except GatewayError as error:
            if str(error) != "connection_store_unavailable" or attempt == 2:
                raise
            await asyncio.sleep(0.2 * (attempt + 1))


def result_status(result):
    """An upstream can lose its response after the service commits the operation."""
    wire = result.get("result", {})
    payload = wire.get("structuredContent")
    if not isinstance(payload, dict):
        blocks = wire.get("content", [])
        if len(blocks) == 1 and blocks[0].get("type") == "text":
            try:
                payload = json.loads(blocks[0].get("text", ""))
            except (TypeError, ValueError):
                payload = None
    if isinstance(payload, dict) and payload.get("status") in ("uncertain", "unknown"):
        return "unknown"
    if isinstance(payload, dict) and payload.get("status") in (
        "error",
        "failed",
        "needs_connection",
    ):
        return "failed"
    return "failed" if result.get("error") else "succeeded"


@dataclass
class Outcome:
    dispatched: bool = False
    status: str | None = None


async def execute_queued(gateway, operation, server_id):
    server = next((s for s in gateway.config.servers if s.enabled and s.id == server_id), None)
    # Leave started_at NULL until BOTH local permits are available. Cancellation or
    # restart during the wait leaves the confirmation recoverable by any replica.
    async with (
        gateway.connection_slot(server) if server else nullcontext(),
        await AsyncConnection.connect(database_url(), autocommit=True, connect_timeout=5) as lease,
    ):
        cursor = await lease.execute(
            "SELECT pg_try_advisory_lock(hashtextextended(%s, 1))", (operation,)
        )
        if not (await cursor.fetchone())[0]:
            return
        async with lease.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                "UPDATE mcp_approvals SET started_at=clock_timestamp() "
                "WHERE id=%s AND status='running' AND started_at IS NULL AND queued_at IS NOT NULL "
                "RETURNING owner, request, approval_selection",
                (operation,),
            )
            job = await cur.fetchone()
        if job is None:
            return
        outcome = Outcome()
        result = {"error": "execution_interrupted"}
        try:
            scoped = gateway.restricted(
                CapabilitySelection.model_validate(job["approval_selection"])
            )
            result = await scoped.invoke(
                job["owner"],
                **job["request"],
                approved=True,
                outcome=outcome,
                reserved_server=server,
            )
        except Exception as error:  # noqa: BLE001 -- settle interrupted operations conservatively
            result = {
                "error": str(error) if isinstance(error, GatewayError) else "execution_interrupted"
            }
        finally:
            status = outcome.status or ("unknown" if outcome.dispatched else "failed")
            if outcome.status and "result" not in result:
                result = {"notice": "response_withheld"}
            await asyncio.shield(persist_outcome(operation, status, result))
        return True


def queued_operations(active, limit):
    with connection() as conn:
        rows = conn.execute(
            "SELECT id, split_part(request->>'name', '__', 1) FROM mcp_approvals "
            "WHERE status='running' AND started_at IS NULL AND queued_at IS NOT NULL "
            "AND NOT (id=ANY(%s::uuid[])) "
            "ORDER BY queued_at, id LIMIT %s",
            (active, limit),
        ).fetchall()
    return [(str(operation), server_id) for operation, server_id in rows]


async def schedule_approvals(gateway):
    tasks = gateway.approval_tasks
    loop = asyncio.get_running_loop()

    def back_off():
        now = loop.time()
        if now >= gateway.approval_retry_at:
            gateway.approval_retry_delay = min(
                MAX_QUEUE_BACKOFF_SECONDS, max(QUEUE_POLL_SECONDS, 2 * gateway.approval_retry_delay)
            )
            gateway.approval_retry_at = now + gateway.approval_retry_delay

    def retire(task, operation):
        tasks.pop(operation, None)
        if task.cancelled():
            return
        if task.exception() is not None:
            back_off()
            logging.getLogger(__name__).error("MCP approval worker failed")
        elif task.result():
            if loop.time() >= gateway.approval_retry_at:
                gateway.approval_retry_delay = 0.0
            gateway.approval_ready.set()

    async with gateway.approval_schedule_lock:
        slots = gateway.approval_capacity - len(tasks)
        if slots == 0 or loop.time() < gateway.approval_retry_at:
            return
        try:
            operations = await asyncio.to_thread(queued_operations, list(tasks), slots)
        except GatewayError:
            back_off()
            logging.getLogger(__name__).warning("MCP approval queue unavailable")
            return
        for operation, server_id in operations:
            task = asyncio.create_task(execute_queued(gateway, operation, server_id))
            tasks[operation] = task
            task.add_done_callback(lambda done, operation=operation: retire(done, operation))


async def monitor_approval_queue(gateway, stop):
    while not stop.is_set():
        gateway.approval_ready.clear()
        await schedule_approvals(gateway)
        try:
            await asyncio.wait_for(gateway.approval_ready.wait(), QUEUE_POLL_SECONDS)
        except TimeoutError:
            continue


async def execute(gateway, owner, conversation, operation, approve, *, selection=None):
    accepted = await asyncio.to_thread(
        decide, owner, conversation, operation, approve, selection_data(selection)
    )
    if not accepted:
        return
    await schedule_approvals(gateway)
    task = gateway.approval_tasks.get(operation)
    if task:
        # A slow call or disconnected client must not cancel the worker.
        await asyncio.wait({task}, timeout=DECISION_WAIT_SECONDS)


def reconcile(owner, conversation, operation, status):
    with connection() as conn:
        _expire(conn, owner, conversation)
        return (
            conn.execute(
                "UPDATE mcp_approvals SET status=%s, finished_at=now(), "
                "result=jsonb_build_object('verified_by_owner', true, 'previous', result) "
                "WHERE owner=%s AND conversation_id=%s AND id=%s AND status='unknown' "
                "AND pg_try_advisory_xact_lock(hashtextextended(id::text, 1)) RETURNING id",
                (status, owner, conversation, operation),
            ).fetchone()
            is not None
        )


async def visible_listing(gateway, owner, conversation, focus=None, *, single=False):
    cards = await asyncio.to_thread(listing, owner, conversation, focus, single)
    if not cards["items"]:
        return cards
    visible = {server.id for server in await gateway.visible_servers(owner)}
    for card in cards["items"]:
        if card["request"]["name"].partition("__")[0] not in visible:
            card["result"] = {"notice": "response_withheld"}
    return cards
