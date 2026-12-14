"""Неизменяемый поисковый снимок и взвешенный BM25; без сети и проверок прав."""

import hashlib
import heapq
import json
import math
import re
from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType

from mcp_gateway.tools.naming import public_name

K1 = 1.2
B = 0.75
SERVER_BONUS = 0.25


def tokenize(text):
    """Разделить snake_case, camelCase, аббревиатуры и обычные Unicode-слова."""
    # Проверки границы фиксированной длины не перебирают длинные строки из заглавных букв.
    text = re.sub(r"(?<=[A-Z])(?=[A-Z][a-z])", " ", text)
    text = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", " ", text)
    return tuple(re.findall(r"[^\W_]+", text.casefold()))


@dataclass(frozen=True, slots=True)
class SearchWeights:
    name: float = 4.0
    description: float = 1.0

    def __post_init__(self):
        if any(not math.isfinite(w) or w < 0 for w in (self.name, self.description)) or not (
            self.name + self.description > 0
        ):
            raise ValueError("Search weights must be finite, nonnegative and not both zero")


DEFAULT_WEIGHTS = SearchWeights()


def tool_flags(server, name, readable, preparation_available):
    approval = name in server.approval_tools
    flags = {"requires_approval": approval, "invocable": readable or approval}
    if name in server.approval_prepare and not preparation_available:
        return {**flags, "invocable": False, "blocked_reason": "approval_preparation_unavailable"}
    if not flags["invocable"]:
        flags["blocked_reason"] = "write_execution_disabled"
    return flags


@dataclass(frozen=True, slots=True)
class SearchTool:
    server_id: str
    name: str
    public_name: str
    description: str
    input_json: str
    output_json: str | None
    schema_hash: str
    read_only: bool
    name_terms: Mapping[str, int]
    description_terms: Mapping[str, int]
    name_length: int
    description_length: int

    @classmethod
    def build(cls, server_id, tool):
        name_terms = Counter(tokenize(tool.name))
        description = tool.description or ""
        description_terms = Counter(tokenize(description))
        input_json = json.dumps(tool.inputSchema, sort_keys=True)
        return cls(
            server_id,
            tool.name,
            public_name(server_id, tool.name),
            description,
            input_json,
            json.dumps(tool.outputSchema) if tool.outputSchema is not None else None,
            hashlib.sha256(input_json.encode()).hexdigest(),
            bool(tool.annotations and tool.annotations.readOnlyHint is True),
            MappingProxyType(dict(name_terms)),
            MappingProxyType(dict(description_terms)),
            sum(name_terms.values()),
            sum(description_terms.values()),
        )

    def is_invocable(self, server):
        return bool(
            server.trust_read_only_annotations
            and self.read_only
            and self.name not in server.write_tools
            and self.name not in server.approval_tools
        )

    def invocation_hash(self, reader):
        if reader is None:
            return self.schema_hash
        # A change to either input contract requires a new search before preparation.
        pair = f"prepare-v1:{reader.schema_hash}:{self.schema_hash}"
        return hashlib.sha256(pair.encode()).hexdigest()

    def view(self, server, *, reader=None):
        return {
            "name": self.public_name,
            "server": self.server_id,
            "description": self.description[:4000],
            "inputSchema": json.loads(reader.input_json if reader else self.input_json),
            **(
                {"outputSchema": json.loads(self.output_json)}
                if self.output_json is not None
                else {}
            ),
            "schema_hash": self.invocation_hash(reader),
            **tool_flags(server, self.name, self.is_invocable(server), reader is not None),
        }


@dataclass(frozen=True, slots=True, weakref_slot=True)
class SearchCatalog:
    server_id: str
    tools: tuple[SearchTool, ...]
    document_frequency: Mapping[str, int]
    name_length: int
    description_length: int
    size_bytes: int

    @classmethod
    def build(cls, server_id, tools):
        documents = tuple(SearchTool.build(server_id, tool) for tool in tools)
        frequency = Counter()
        size = 0
        for tool in documents:
            frequency.update(set(tool.name_terms) | set(tool.description_terms))
            # Приближение сериализованного размера данных И индекса, не точный RSS Python.
            size += len(
                json.dumps(
                    [
                        tool.server_id,
                        tool.name,
                        tool.public_name,
                        tool.description,
                        tool.input_json,
                        tool.output_json,
                        tool.schema_hash,
                        tool.read_only,
                        dict(tool.name_terms),
                        dict(tool.description_terms),
                    ],
                    ensure_ascii=False,
                ).encode()
            )
        size += len(json.dumps(frequency, ensure_ascii=False).encode())
        return cls(
            server_id,
            documents,
            MappingProxyType(dict(frequency)),
            sum(t.name_length for t in documents),
            sum(t.description_length for t in documents),
            size,
        )


@dataclass(frozen=True, slots=True)
class SearchHit:
    tool: SearchTool
    score: float
    exact_name: bool
    name_score: float
    description_score: float
    server_score: float
    matched_name: tuple[str, ...]
    matched_description: tuple[str, ...]

    def explain(self):
        return {
            "tool": f"{self.tool.server_id}:{self.tool.name}",
            "score": round(self.score, 6),
            "exact_name": self.exact_name,
            "name_score": round(self.name_score, 6),
            "description_score": round(self.description_score, 6),
            "server_score": self.server_score,
            "matched_name": list(self.matched_name),
            "matched_description": list(self.matched_description),
        }


def _field_score(frequencies, length, average, idf):
    normalizer = K1 * (1 - B + B * length / average) if average else K1
    return sum(
        weight * frequencies[word] * (K1 + 1) / (frequencies[word] + normalizer)
        for word, weight in idf.items()
        if word in frequencies
    )


def rank_catalogs(catalogs, query, limit, *, weights=DEFAULT_WEIGHTS, explain=False):
    """Единая статистика только доступных каталогов. Точное имя важнее BM25-score."""
    count = sum(len(c.tools) for c in catalogs)
    if not count or limit <= 0:
        return []
    query = query.strip()
    terms = set(tokenize(query))
    wildcard = query == "*"
    if not terms and not wildcard:
        return []
    idf = {
        word: math.log1p((count - frequency + 0.5) / (frequency + 0.5))
        for word in terms
        if (frequency := sum(c.document_frequency.get(word, 0) for c in catalogs))
    }
    average_name = sum(c.name_length for c in catalogs) / count
    average_description = sum(c.description_length for c in catalogs) / count
    hits = []
    for catalog in catalogs:
        server_score = SERVER_BONUS * len(terms & set(tokenize(catalog.server_id)))
        for tool in catalog.tools:
            exact = not wildcard and query.casefold() in (
                tool.name.casefold(),
                tool.public_name.casefold(),
            )
            name_score = weights.name * _field_score(
                tool.name_terms, tool.name_length, average_name, idf
            )
            description_score = weights.description * _field_score(
                tool.description_terms, tool.description_length, average_description, idf
            )
            score = name_score + description_score + server_score
            if not wildcard and not exact and score <= 0:
                continue
            hits.append(
                SearchHit(
                    tool,
                    score,
                    exact,
                    name_score,
                    description_score,
                    server_score,
                    tuple(sorted(terms & tool.name_terms.keys())) if explain else (),
                    tuple(sorted(terms & tool.description_terms.keys())) if explain else (),
                )
            )
    return heapq.nsmallest(limit, hits, key=lambda h: (-h.exact_name, -h.score, h.tool.public_name))
