"""Поиск и загрузка независимых skills без подключения к MCP-серверам."""

import asyncio

from gateway_common.responses import bounded_result
from skill_gateway import loader


class SkillGateway:
    def __init__(self, *, disabled_skills=()):
        self.disabled_skills = frozenset(disabled_skills)

    async def search(self, owner, query, limit, *, disabled_skills=(), version=None):
        """Найти доступные описания с учётом ограничений текущего запроса."""
        disabled = self.disabled_skills | frozenset(disabled_skills)
        return bounded_result(
            await asyncio.to_thread(loader.search, owner, query, limit, disabled, version=version)
        )

    async def load(self, owner, name, version, sha256, *, disabled_skills=()):
        """Загрузить инструкции после повторной проверки прав и целостности."""
        disabled = self.disabled_skills | frozenset(disabled_skills)
        return bounded_result(
            await asyncio.to_thread(loader.load, owner, name, version, sha256, disabled)
        )
