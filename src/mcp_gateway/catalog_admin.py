"""Администрирование каталога: проверка заявок и создание изменений для ревью в GitLab."""

import hashlib
import json
import os
import ssl
from pathlib import Path
from urllib.parse import quote, urlsplit

import httpx
from pydantic import BaseModel, ConfigDict, Field


class SubmissionError(Exception):
    def __init__(self, status_code, detail):
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail


class Proposal(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str = Field(pattern=r"^[a-z][a-z0-9_-]{0,23}$")
    endpoint: str = Field(max_length=500)
    description: str = Field(min_length=1, max_length=1200)

    def manifest(self):
        if "__" in self.id:
            raise ValueError
        value = self.endpoint
        u = urlsplit(value)
        if (
            u.scheme != "https"
            or not u.hostname
            or u.username
            or u.password
            or u.query
            or u.fragment
            or any(ord(c) < 33 for c in value)
        ):
            raise ValueError
        return {
            "auth_profile": {
                "mode": "trusted_header",
                "managed_connection": True,
                "secret_file": f"/run/secrets/{self.id}_service",
            },
            "server": {
                "id": self.id,
                "endpoint": self.endpoint,
                "enabled": False,
                "description": self.description,
                "auth_profile": self.id,
                "trust_read_only_annotations": False,
            },
        }


def merge_request(row):
    """Report an MR only when GitLab returned the documented field types."""
    if (
        not isinstance(row, dict)
        or not isinstance(row.get("web_url"), str)
        or not row["web_url"].startswith("https://")
        or type(row.get("iid")) is not int
        or not isinstance(row.get("state"), str)
    ):
        raise SubmissionError(
            502, "Результат запроса к GitLab не подтверждён. Повторите запрос с теми же полями"
        )
    return {"url": row["web_url"], "iid": row["iid"], "state": row["state"]}


async def create_mr(proposal, owner, *, client=None):
    manifest = proposal.manifest()
    base, project, token_file = (
        os.getenv(n, "") for n in ("GITLAB_URL", "GITLAB_CATALOG_PROJECT_ID", "GITLAB_TOKEN_FILE")
    )
    if not base or not project or not token_file:
        raise SubmissionError(503, "Создание MR ещё не настроено администратором")
    u = urlsplit(base)
    if u.scheme != "https" or not u.hostname or u.username or u.password or u.query or u.fragment:
        raise SubmissionError(503, "Некорректная настройка GitLab")
    body = json.dumps(manifest, ensure_ascii=False, sort_keys=True, indent=2) + "\n"
    digest = hashlib.sha256((owner + "\0" + body).encode()).hexdigest()[:24]
    branch = "mcp/" + proposal.id + "-" + digest
    prefix = base.rstrip("/") + "/api/v4/projects/" + quote(project, safe="")
    target = os.getenv("GITLAB_TARGET_BRANCH", "master")
    try:
        token = Path(token_file).read_text().strip()
        if not token:
            raise ValueError
        verify = ssl.create_default_context(cafile=os.getenv("GITLAB_CA_FILE") or None)
    except (OSError, ValueError):
        raise SubmissionError(503, "Интеграция каталога с GitLab настроена некорректно") from None

    async def perform(http):
        async def request(method, path, **kwargs):
            result = await http.request(
                method, prefix + path, headers={"PRIVATE-TOKEN": token}, **kwargs
            )
            if result.status_code >= 400 and result.status_code not in {400, 404, 409}:
                raise SubmissionError(502, "GitLab временно недоступен или отклонил доступ")
            return result

        async def existing():
            result = await request(
                "GET",
                "/merge_requests",
                params={
                    "source_branch": branch,
                    "target_branch": target,
                    "scope": "all",
                    "per_page": 100,
                },
            )
            rows = result.json() if result.status_code == 200 else None
            # `200 {}` must not read as "no MR yet": that would trigger the commit/MR POSTs.
            if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
                raise SubmissionError(502, "Не удалось проверить MR в GitLab")
            return next((row for row in rows if row.get("source_branch") == branch), None)

        if row := await existing():
            return merge_request(row)
        path = "catalog/servers/" + proposal.id + ".json"
        # Один коммит создаёт ветку и манифест; повторная попытка проверяет точное совпадение содержимого.
        result = await request(
            "POST",
            "/repository/commits",
            json={
                "branch": branch,
                "start_branch": target,
                "commit_message": "Add MCP " + proposal.id,
                "actions": [{"action": "create", "file_path": path, "content": body}],
            },
        )
        if result.status_code != 201:
            readback = await request(
                "GET", "/repository/files/" + quote(path, safe="") + "/raw", params={"ref": branch}
            )
            if readback.status_code != 200 or readback.text != body:
                raise SubmissionError(
                    409,
                    "Ветка не создана или содержит другую версию. Проверьте GitLab и повторите запрос",
                )
        result = await request(
            "POST",
            "/merge_requests",
            json={
                "source_branch": branch,
                "target_branch": target,
                "title": "Add MCP " + proposal.id,
                "description": "MVP submission. Verify endpoint, CA, service secret reference, managed methods, tool effects and access before enabling. Read-only annotations require explicit reviewer opt-in. No user secrets are stored in this repository.",
                "remove_source_branch": True,
            },
        )
        if result.status_code == 201:
            row = result.json()
        else:
            row = await existing()
            if not row:
                raise SubmissionError(
                    502, "Коммит создан, но MR не подтверждён. Повторите запрос с теми же полями"
                )
        return merge_request(row)

    try:
        if client is not None:
            return await perform(client)
        async with httpx.AsyncClient(
            timeout=20, verify=verify, trust_env=False, follow_redirects=False
        ) as http:
            return await perform(http)
    except (httpx.HTTPError, ValueError, KeyError, TypeError, OSError):
        # TypeError: GitLab (or a proxy) returned JSON of an unexpected shape.
        raise SubmissionError(
            502, "Результат запроса к GitLab не подтверждён. Повторите запрос с теми же полями"
        ) from None
