import psycopg
import pytest

from mcp_gateway import access_repository as mcp_access
from mcp_gateway.selection import CapabilitySelection
from mcp_gateway.upstream import GatewayError
from skill_gateway import access_repository as access
from skill_gateway import loader
from skill_gateway.service import SkillGateway


def test_search_discovers_latest_version_and_explicit_older_versions(pg_database):
    for minor in range(12):
        loader.publish("review", f"1.{minor}.0", "Review a plan", f"Instructions {minor}")
    latest = loader.publish("review", "2.0.0", "Review a plan", "Latest instructions")
    loader.publish("another", "1.0.0", "Another plan", "Another skill")
    loader.publish("hidden", "99.0.0", "Hidden plan", "Hidden instructions")
    for name in ("review", "another"):
        access.grant_access("alice", name, "admin")
    found = loader.search("alice", "review", 1)["skills"]
    assert [(s["name"], s["version"], s["sha256"]) for s in found] == [("review", "2.0.0", latest)]
    assert [s["name"] for s in loader.search("alice", "*", 10)["skills"]] == ["another", "review"]
    old = loader.search("alice", "review", 1, version="1.10.0")["skills"][0]
    assert (
        loader.load("alice", old["name"], old["version"], old["sha256"])["instructions"]
        == "Instructions 10"
    )
    assert loader.search("alice", "review", 1, version="9.0.0")["skills"] == []
    assert (
        loader.search("alice", "review", 1, disabled=["review"], version="1.10.0")["skills"] == []
    )
    access.revoke_access("alice", "review")
    assert loader.search("alice", "review", 1, version="1.10.0")["skills"] == []


def test_latest_version_comparison_is_numeric(pg_database):
    for version in ["1.9.0", "1.10.0", "1.2.11", "1.2.9"]:
        loader.publish("review", version, "Review", version)
    access.grant_access("alice", "review", "admin")
    assert loader.search("alice", "*", 10)["skills"][0]["version"] == "1.10.0"


async def test_exact_version_selection_through_mcp(pg_database, skill_fixture):
    from tests.helpers.gateway import app, client, serve

    first = loader.publish("review", "1.0.0", "Review", "First")
    loader.publish("review", "2.0.0", "Review", "Second")
    access.grant_access("alice", "review", "admin")
    async with serve(app(skill_fixture.gateway)) as url, client(url, "alice") as session:
        default = await session.call_tool("search_independent_skills", {"query": "review"})
        assert default.structuredContent["skills"][0]["version"] == "2.0.0"
        old = await session.call_tool(
            "search_independent_skills", {"query": "review", "version": "1.0.0"}
        )
        assert old.structuredContent["skills"][0]["sha256"] == first


async def test_independent_search_load_revoke_and_no_mcp_contacts(pg_database, skill_fixture):
    f = skill_fixture
    skills = SkillGateway()
    sha = loader.publish("common", "1.0.0", "Review a plan", "Independent instructions")
    loader.publish("secret", "1.0.0", "Secret description", "Secret instructions")
    access.grant_access("alice", "common", "admin")
    access.grant_access("bob", "secret", "admin")
    # Одинаковый ID с MCP-skill не даёт доступа к серверу.
    assert (await f.gateway.search_skills("alice", "*", 10))["skills"] == []
    assert (await f.gateway.search("alice", "*", 10))["tools"] == []
    result = await skills.search("alice", "plan", 10)
    assert [s["name"] for s in result["skills"]] == ["common"]
    assert "instructions" not in result["skills"][0]
    assert (await skills.search("alice", "secret", 10))["skills"] == []
    assert (await skills.load("alice", "common", "1.0.0", sha))[
        "instructions"
    ] == "Independent instructions"
    for name in ("common", "missing"):
        with pytest.raises(GatewayError, match="^skill_not_found$"):
            await skills.load("bob", name, "1.0.0", sha)
    assert f.contacts == []
    access.revoke_access("alice", "common")
    assert (await skills.search("alice", "*", 10))["skills"] == []
    with pytest.raises(GatewayError, match="^skill_not_found$"):
        await skills.load("alice", "common", "1.0.0", sha)
    # И наоборот: MCP grant не раскрывает независимые инструкции.
    mcp_access.grant_access("alice", "alpha", "admin")
    assert (await skills.search("alice", "*", 10))["skills"] == []
    assert len((await f.gateway.search_skills("alice", "*", 10))["skills"]) == 2


async def test_independent_restrictions_and_mcp_revoke_are_separate(pg_database, skill_fixture):
    f = skill_fixture
    skills = SkillGateway()
    sha = loader.publish("common", "1.0.0", "Plan", "Instructions")
    access.grant_access("alice", "common", "admin")
    mcp_access.grant_access("alice", "alpha", "admin")
    mcp_access.revoke_access("alice", "alpha")
    selection = CapabilitySelection(disabled_servers=["alpha"])
    assert (
        await skills.load(
            "alice", "common", "1.0.0", sha, disabled_skills=selection.disabled_skills
        )
    )["instructions"]
    selection = CapabilitySelection(disabled_skills=["common"])
    assert (await skills.search("alice", "*", 10, disabled_skills=selection.disabled_skills))[
        "skills"
    ] == []
    with pytest.raises(GatewayError, match="skill_disabled_for_this_task"):
        await skills.load(
            "alice", "common", "1.0.0", sha, disabled_skills=selection.disabled_skills
        )
    # Отзыв независимого skill не отзывает MCP-tools.
    mcp_access.grant_access("alice", "alpha", "admin")
    access.revoke_access("alice", "common")
    tool = (await f.gateway.search("alice", "*", 10))["tools"][0]
    await f.gateway.invoke(
        "alice",
        tool["name"],
        {},
        tool["schema_hash"],
        f.gateway.catalog_digest(await f.gateway.visible_servers("alice")),
    )
    assert f.calls == ["read"]


def test_independent_immutable_versions_and_integrity(pg_database):
    sha = loader.publish("review", "1.0.0", "Review", "Instructions")
    assert loader.publish("review", "1.0.0", "Review", "Instructions") == sha
    with pytest.raises(GatewayError, match="skill_version_already_exists"):
        loader.publish("review", "1.0.0", "Review", "Changed instructions")
    access.grant_access("alice", "review", "admin")
    with pytest.raises(GatewayError, match="skill_version_changed_search_again"):
        loader.load("alice", "review", "1.0.0", "0" * 64)
    second = loader.publish("review", "2.0.0", "Review", "New instructions")
    assert loader.load("alice", "review", "2.0.0", second)["instructions"] == "New instructions"
    with psycopg.connect(pg_database) as db:
        db.execute("UPDATE skills SET instructions='Tampered' WHERE skill_id='review'")
    with pytest.raises(GatewayError, match="skill_integrity_failed"):
        loader.load("alice", "review", "1.0.0", sha)


@pytest.mark.parametrize("instructions", ["", "я" * 12289])
def test_independent_instruction_byte_limit(pg_database, instructions):
    with pytest.raises(ValueError, match="invalid_skill"):
        loader.publish("review", "1.0.0", "Review", instructions)


async def test_independent_permissions_via_real_mcp_interface(pg_database, skill_fixture):
    from tests.helpers.gateway import app, client, serve

    sha = loader.publish("common", "1.0.0", "Plan", "Independent instructions")
    access.grant_access("alice", "common", "admin")
    async with (
        serve(app(skill_fixture.gateway)) as url,
        client(url, "alice") as alice,
        client(url, "bob") as bob,
    ):
        result = (
            await alice.call_tool("search_independent_skills", {"query": "*"})
        ).structuredContent
        assert result["skills"][0]["name"] == "common"
        args = {"name": "common", "version": "1.0.0", "sha256": sha}
        assert (await alice.call_tool("load_independent_skill", args)).structuredContent[
            "instructions"
        ] == "Independent instructions"
        assert (
            await bob.call_tool("search_independent_skills", {"query": "*"})
        ).structuredContent == {"skills": []}
        assert (await bob.call_tool("load_independent_skill", args)).structuredContent == {
            "error": "skill_not_found"
        }
        access.revoke_access("alice", "common")
        assert (await alice.call_tool("load_independent_skill", args)).structuredContent == {
            "error": "skill_not_found"
        }
    assert skill_fixture.contacts == []


async def test_skill_api_isolates_request_restrictions_without_mcp_gateway(
    pg_database, skill_fixture, monkeypatch
):
    import asyncio
    import json

    from mcp_gateway.selection import SELECTION_HEADER
    from tests.helpers.gateway import app, client, serve

    sha = loader.publish("common", "1.0.0", "Plan", "Instructions")
    loader.publish("always-off", "1.0.0", "Disabled", "Disabled instructions")
    for name in ("common", "always-off"):
        access.grant_access("alice", name, "admin")
    gateway = skill_fixture.gateway.restricted(CapabilitySelection(disabled_skills=["always-off"]))
    application = app(gateway)

    def forbid_mcp_scope(selection):
        pytest.fail("Запрос независимых skills не должен создавать вариант MCP Gateway")

    monkeypatch.setattr(gateway, "restricted", forbid_mcp_scope)
    async with (
        serve(application) as url,
        client(
            url, extra_headers={SELECTION_HEADER: json.dumps({"disabled_skills": ["common"]})}
        ) as restricted,
        client(url) as unrestricted,
    ):
        hidden, visible = await asyncio.gather(
            restricted.call_tool("search_independent_skills", {"query": "*"}),
            unrestricted.call_tool("search_independent_skills", {"query": "*"}),
        )
        assert hidden.structuredContent == {"skills": []}
        assert [s["name"] for s in visible.structuredContent["skills"]] == ["common"]
        args = {"name": "common", "version": "1.0.0", "sha256": sha}
        assert (await restricted.call_tool("load_independent_skill", args)).structuredContent == {
            "error": "skill_disabled_for_this_task"
        }
        assert (await unrestricted.call_tool("load_independent_skill", args)).structuredContent[
            "instructions"
        ] == "Instructions"
    assert skill_fixture.contacts == []
