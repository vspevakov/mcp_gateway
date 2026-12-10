import asyncio
from concurrent.futures import ThreadPoolExecutor

import psycopg
import pytest

from mcp_gateway import access_repository as mcp_access
from mcp_gateway.migrate import migrate
from mcp_gateway.selection import CapabilitySelection
from mcp_gateway.service import public_name
from mcp_gateway.tools.skill_loader import SkillLoader
from mcp_gateway.tools.skill_models import (
    MANIFEST_URI,
    ServiceManifest,
    digest,
    manifest_text,
)
from mcp_gateway.tools.skill_resources import read_manifest
from mcp_gateway.upstream import GatewayError
from skill_gateway import access_repository as access
from skill_gateway.service import SkillGateway


async def test_mcp_skills_inherit_server_grants(pg_database, skill_fixture, monkeypatch):
    f = skill_fixture
    mcp_access.grant_access("alice", "alpha", "admin")
    mcp_access.grant_access("bob", "beta", "admin")
    counts = []
    original = mcp_access.async_list_allowed_mcp

    def counted(owner):
        counts.append(owner)
        return original(owner)

    monkeypatch.setattr(mcp_access, "async_list_allowed_mcp", counted)
    alice, bob = await asyncio.gather(
        f.gateway.search_skills("alice", "*", 10), f.gateway.search_skills("bob", "*", 10)
    )
    assert {s["name"] for s in alice["skills"]} == {
        public_name("alpha", n) for n in ("common", "secret")
    }
    assert {s["server"] for s in bob["skills"]} == {"beta"}
    assert len(bob["skills"]) == 2
    assert sorted(counts) == ["alice", "alice", "bob", "bob"]
    assert sorted(f.contacts) == [("alpha", "alice"), ("beta", "bob")]
    assert all(uri == MANIFEST_URI for uri in f.reads)


async def test_mcp_revoke_blocks_skill_search_and_load(pg_database, skill_fixture):
    f = skill_fixture
    mcp_access.grant_access("alice", "alpha", "admin")
    skill = (await f.gateway.search_skills("alice", "*", 10))["skills"][0]
    args = (
        skill["name"],
        skill["version"],
        skill["sha256"],
        f.gateway.catalog_digest(await f.gateway.visible_servers("alice")),
    )
    assert (await f.gateway.load_skill("alice", *args))["instructions"] == "Instructions for common"
    mcp_access.revoke_access("alice", "alpha")
    f.reads.clear()
    f.contacts.clear()
    with pytest.raises(GatewayError, match="^skill_not_found$"):
        await f.gateway.load_skill("alice", *args)
    assert (await f.gateway.search_skills("alice", "*", 10))["skills"] == []
    assert f.reads == f.contacts == []


async def test_independent_grant_cannot_expose_mcp_skills(pg_database, skill_fixture):
    f = skill_fixture
    access.grant_access("alice", "common", "admin")
    assert (await f.gateway.search_skills("alice", "*", 10))["skills"] == []
    with pytest.raises(GatewayError, match="^skill_not_found$"):
        await f.gateway.load_skill(
            "alice",
            public_name("alpha", "common"),
            "1.0.0",
            f.descriptors[0].sha256,
            f.gateway.catalog_digest(await f.gateway.visible_servers("alice")),
        )
    assert f.contacts == f.reads == []


async def test_disabled_skill_and_server_restrict_grants(pg_database, skill_fixture):
    f = skill_fixture
    mcp_access.grant_access("alice", "alpha", "admin")
    for selection in (
        CapabilitySelection(disabled_skills=[public_name("alpha", "common")]),
        CapabilitySelection(disabled_servers=["alpha"]),
    ):
        scoped = f.gateway.restricted(selection)
        found = await scoped.search_skills("alice", "*", 10)
        assert public_name("alpha", "common") not in [s["name"] for s in found["skills"]]
        with pytest.raises(GatewayError):
            await scoped.load_skill(
                "alice",
                public_name("alpha", "common"),
                "1.0.0",
                f.descriptors[0].sha256,
                f.gateway.catalog_digest(await f.gateway.visible_servers("alice")),
            )


async def test_list_available_does_not_request_tools_or_instructions(skill_fixture, monkeypatch):
    f = skill_fixture

    async def forbidden_tools(*args, **kwargs):
        pytest.fail("Поиск описаний не должен загружать каталог tools")

    monkeypatch.setattr(f.session, "list_tools", forbidden_tools)
    loader = SkillLoader()
    assert await loader.list_available(f.session, f.manifest_hash) == f.descriptors
    assert f.reads == [MANIFEST_URI]


async def test_list_available_preserves_manifest_validation_and_empty_catalog(skill_fixture):
    f = skill_fixture
    loader = SkillLoader()
    with pytest.raises(GatewayError, match="skill_manifest_not_approved"):
        await loader.list_available(f.session, "0" * 64)
    empty = manifest_text(ServiceManifest(skills=()))
    f.resources[MANIFEST_URI] = ("application/json", empty)
    assert await loader.list_available(f.session, digest(empty)) == ()


async def test_missing_tool_does_not_block_skill_search_or_load(pg_database, skill_fixture):
    f = skill_fixture
    mcp_access.grant_access("alice", "alpha", "admin")
    f.tools.clear()
    found = await f.gateway.search_skills("alice", "*", 10)
    assert len(found["skills"]) == 2
    assert found["unavailable_servers"] == []
    assert f.reads == [MANIFEST_URI]
    skill = found["skills"][0]
    f.reads.clear()
    loaded = await f.gateway.load_skill(
        "alice", skill["name"], skill["version"], skill["sha256"], found["config_digest"]
    )
    assert loaded["instructions"] == "Instructions for common"
    assert loaded["tool_names"] == ["read"]
    assert "tools" not in loaded
    assert f.reads == [MANIFEST_URI, "skill://common/1.0.0"]
    # Отсутствующий инструмент по-прежнему нельзя выполнить.
    with pytest.raises(GatewayError, match="tool_not_found"):
        await f.gateway.invoke(
            "alice", public_name("alpha", "read"), {}, "0" * 64, found["config_digest"]
        )
    assert f.calls == []


async def test_load_skill_does_not_request_tool_catalog(skill_fixture, monkeypatch):
    f = skill_fixture

    async def forbidden_tools(*args, **kwargs):
        pytest.fail("Загрузка skill не должна обращаться к каталогу tools")

    monkeypatch.setattr(f.session, "list_tools", forbidden_tools)
    manifest = await read_manifest(f.session, f.manifest_hash)
    f.reads.clear()
    loaded = await SkillLoader().load(
        f.session, manifest, "common", "1.0.0", f.descriptors[0].sha256
    )
    assert loaded.instructions == "Instructions for common"
    assert f.reads == ["skill://common/1.0.0"]


@pytest.mark.parametrize("failure", ["manifest", "version", "instructions", "missing_version"])
async def test_skill_load_preserves_integrity_checks(pg_database, skill_fixture, failure):
    f = skill_fixture
    mcp_access.grant_access("alice", "alpha", "admin")
    expected = f.descriptors[0].sha256
    version = "1.0.0"
    if failure == "manifest":
        mime, text = f.resources[MANIFEST_URI]
        f.resources[MANIFEST_URI] = (mime, text + " ")
    elif failure == "version":
        expected = "0" * 64
    elif failure == "instructions":
        f.resources["skill://common/1.0.0"] = ("text/markdown", "Tampered text")
    else:
        version = "9.0.0"
    codes = {
        "manifest": "skill_manifest_not_approved",
        "version": "skill_version_changed_search_again",
        "instructions": "skill_integrity_failed",
        "missing_version": "skill_not_found",
    }
    with pytest.raises(GatewayError, match=codes[failure]):
        await f.gateway.load_skill(
            "alice",
            public_name("alpha", "common"),
            version,
            expected,
            f.gateway.catalog_digest(await f.gateway.visible_servers("alice")),
        )
    assert f.reads.count(MANIFEST_URI) == 1
    if failure != "instructions":
        assert f.reads == [MANIFEST_URI]


def test_assignments_are_scoped_idempotent_and_replaceable(pg_database):
    assert not access.has_access("alice", "common")
    assert access.grant_access("alice", "common", "admin")
    assert not access.grant_access("alice", "common", "other-admin")
    assert access.has_access("alice", "common")
    assert not access.has_access("alice", "other")
    assert not access.has_access("bob", "common")
    access.grant_access("alice", "other", "admin")
    assert access.list_allowed_skill_ids("alice") == ["common", "other"]
    access.replace_allowed_users("common", ["alice", "bob", "bob"], "other-admin")
    with psycopg.connect(pg_database) as db:
        assert (
            db.execute(
                "SELECT granted_by FROM skill_access WHERE user_id='alice' AND skill_id='common'"
            ).fetchone()[0]
            == "admin"
        )
    assert access.list_allowed_users("common") == ["alice", "bob"]
    access.replace_allowed_users("common", [], "admin")
    assert access.list_allowed_users("common") == []
    assert access.has_access("alice", "other")
    assert access.revoke_access("alice", "other")
    assert not access.revoke_access("alice", "other")


def test_replacement_rollback_and_parallel_updates(pg_database):
    access.grant_access("alice", "common", "admin")
    with psycopg.connect(pg_database) as db:
        db.execute("ALTER TABLE skill_access ADD CONSTRAINT reject_bob CHECK (user_id <> 'bob')")
    with pytest.raises(GatewayError):
        access.replace_allowed_users("common", ["bob"], "admin")
    assert access.list_allowed_users("common") == ["alice"]

    def replace(users):
        access.replace_allowed_users("common", users, "admin")

    with ThreadPoolExecutor(max_workers=2) as executor:
        list(executor.map(replace, [["alice", "carol"], ["dave", "eve"]]))
    assert access.list_allowed_users("common") in (["alice", "carol"], ["dave", "eve"])


def test_initial_schema_has_independent_grants_without_legacy_tables(pg_empty):
    assert migrate(pg_empty) == [
        "001_initial_schema.sql",
        "002_mcp_approvals.sql",
        "003_immutable_approval.sql",
        "004_approval_states.sql",
        "005_durable_approval_queue.sql",
    ]
    assert migrate(pg_empty) == []
    mcp_access.grant_access("alice", "alpha", "admin")
    assert mcp_access.has_access("alice", "alpha")
    assert access.list_allowed_skill_ids("alice") == []
    with psycopg.connect(pg_empty) as db:
        tables = {
            row[0]
            for row in db.execute(
                "SELECT tablename FROM pg_tables WHERE schemaname='public'"
            ).fetchall()
        }
        assert tables == {
            "gateway_schema_migrations",
            "mcp_approvals",
            "connections",
            "mcp_access",
            "skills",
            "skill_access",
        }
        assert (
            db.execute(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_name='skill_access' AND column_name='mcp_id'"
            ).fetchall()
            == []
        )


async def test_mcp_skills_do_not_depend_on_independent_acl(pg_database, skill_fixture):
    f = skill_fixture
    mcp_access.grant_access("alice", "alpha", "admin")
    with psycopg.connect(pg_database) as db:
        db.execute("DROP TABLE skill_access")
    assert len((await f.gateway.search_skills("alice", "*", 10))["skills"]) == 2
    assert (
        await f.gateway.load_skill(
            "alice",
            public_name("alpha", "common"),
            "1.0.0",
            f.descriptors[0].sha256,
            f.gateway.catalog_digest(await f.gateway.visible_servers("alice")),
        )
    )["instructions"]
    with pytest.raises(GatewayError, match="connection_store_unavailable"):
        await SkillGateway().search("alice", "*", 10)
    with pytest.raises(GatewayError, match="connection_store_unavailable"):
        await SkillGateway().load("alice", "common", "1.0.0", f.descriptors[0].sha256)


async def test_skill_permissions_through_real_mcp_interface(pg_database, skill_fixture):
    from tests.helpers.gateway import app, client, serve

    f = skill_fixture
    mcp_access.grant_access("alice", "alpha", "admin")
    async with (
        serve(app(f.gateway)) as url,
        client(url, "alice") as alice,
        client(url, "bob") as bob,
    ):
        found = (await alice.call_tool("search_skills", {"query": "*"})).structuredContent
        skill = found["skills"][0]
        arguments = {key: skill[key] for key in ("name", "version", "sha256")}
        arguments["config_digest"] = found["config_digest"]
        assert (await bob.call_tool("search_skills", {"query": "*"})).structuredContent[
            "skills"
        ] == []
        assert (await bob.call_tool("load_skill", arguments)).structuredContent == {
            "error": "skill_not_found"
        }
        loaded = (await alice.call_tool("load_skill", arguments)).structuredContent
        assert loaded["instructions"] == "Instructions for common"
        mcp_access.revoke_access("alice", "alpha")
        before = list(f.reads)
        assert (await alice.call_tool("load_skill", arguments)).structuredContent == {
            "error": "skill_not_found"
        }
        assert f.reads == before
