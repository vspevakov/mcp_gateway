"""Локальный выбор доступных MCP по описаниям; без сети и без предоставления прав."""

import math
import re
from collections import Counter
from dataclasses import dataclass

from mcp_gateway.config import ServerConfig
from mcp_gateway.tools.search import _field_score, tokenize

SERVER_BATCH_SIZE = 5
# Только слова оформления запроса; значимые глаголы get/create/delete сохраняются.
STOP_WORDS = frozenset(
    [
        "a",
        "an",
        "the",
        "for",
        "to",
        "of",
        "in",
        "on",
        "with",
        "and",
        "or",
        "please",
        "me",
        "найди",
        "найти",
        "покажи",
        "показать",
        "пожалуйста",
        "мне",
        "в",
        "на",
        "по",
        "для",
        "и",
        "или",
        "о",
        "об",
        "с",
    ]
)


def query_terms(query):
    return set(tokenize(query)) - STOP_WORDS


@dataclass(frozen=True, slots=True)
class ServerHit:
    server: ServerConfig
    score: float


def rank_servers(servers, query):
    """BM25 по имени (вес 4) и описанию (вес 1), статистика только доступных MCP."""
    terms = query_terms(query)
    fields = [
        (server, Counter(tokenize(server.id)), Counter(tokenize(server.description)))
        for server in servers
    ]
    count = len(fields)
    if not count:
        return []
    frequency = Counter()
    for _, name, description in fields:
        frequency.update(name.keys() | description.keys())
    idf = {
        word: math.log1p((count - frequency[word] + 0.5) / (frequency[word] + 0.5))
        for word in terms
        if frequency[word]
    }
    average_name = sum(sum(name.values()) for _, name, _ in fields) / count
    average_description = sum(sum(description.values()) for _, _, description in fields) / count
    hits = [
        ServerHit(
            server,
            4 * _field_score(name, sum(name.values()), average_name, idf)
            + _field_score(description, sum(description.values()), average_description, idf),
        )
        for server, name, description in fields
    ]
    return sorted(hits, key=lambda hit: (-hit.score, hit.server.id))


def search_plan(servers, query, exhaustive=False):
    """Не угадывать топ-5, если метаданные ничего не говорят о запросе."""
    if exhaustive or query.strip() == "*":
        return [ServerHit(server, 0) for server in servers], "exhaustive"
    if not tokenize(query):
        return [], "empty_query"
    # Публичное имя однозначно указывает namespace, но только среди разрешённых серверов.
    for server in servers:
        if query.strip().startswith(server.id + "__"):
            return [ServerHit(server, 1)], "qualified_tool"
    # Для точного raw tool name метаданные сервера недостаточны: ищем во всех каталогах.
    if re.fullmatch(r"[\w.-]+", query.strip()):
        return [ServerHit(server, 0) for server in servers], "tool_identifier"
    hits = rank_servers(servers, query)
    if not hits or hits[0].score == 0:
        return hits, "no_server_match"
    if len(hits) > 1 and math.isclose(hits[0].score, hits[1].score, rel_tol=1e-9, abs_tol=1e-12):
        return hits, "ambiguous_servers"
    return hits, "routed"


def sufficient_matches(hits, query, servers):
    """Остановиться можно только на сильном совпадении доступного для вызова tool."""
    for hit in hits:
        if not hit.tool.is_invocable(servers[hit.tool.server_id]):
            continue
        if hit.exact_name:
            return True
        terms = query_terms(query) - set(tokenize(hit.tool.server_id))
        if terms and terms <= hit.tool.name_terms.keys() | hit.tool.description_terms.keys():
            return True
    return False


def tied_boundary(plan, end):
    return (
        end < len(plan)
        and plan[end - 1].score > 0
        and math.isclose(plan[end - 1].score, plan[end].score, rel_tol=1e-9, abs_tol=1e-12)
    )
