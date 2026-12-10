"""Загрузка инструкций MCP. Доступ к серверу проверяет Gateway."""

from dataclasses import dataclass

from mcp_gateway.tools.skill_models import MAX_SKILL_BYTES, ServiceManifest, SkillDescriptor, digest
from mcp_gateway.tools.skill_resources import read_manifest, read_text_resource
from mcp_gateway.upstream import GatewayError


@dataclass(frozen=True)
class LoadedSkill:
    skill: SkillDescriptor
    instructions: str


class SkillLoader:
    async def list_available(self, session, approved_hash):
        """Получить описания из утверждённого манифеста без чтения инструкций и tools."""
        manifest = await read_manifest(session, approved_hash)
        return manifest.skills

    async def load(self, session, manifest: ServiceManifest, skill_id, version, sha256):
        """Загрузить инструкции из манифеста, уже проверенного через read_manifest.

        Вызывающий код проверяет доступ к MCP и хеш манифеста до вызова этого метода.
        Здесь проверяются версия, ожидаемый хеш и целостность текста skill.
        """
        skill = next(
            (s for s in manifest.skills if s.id == skill_id and s.version == version), None
        )
        if skill is None:
            raise GatewayError("skill_not_found")
        if skill.sha256 != sha256:
            raise GatewayError("skill_version_changed_search_again")
        instructions = await read_text_resource(
            session, skill.content_uri, max_bytes=MAX_SKILL_BYTES, mime="text/markdown"
        )
        if digest(instructions) != skill.sha256:
            raise GatewayError("skill_integrity_failed")
        return LoadedSkill(skill, instructions)
