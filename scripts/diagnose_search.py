"""Сравнить прежний substring-поиск и production BM25 на одном снимке каталога."""

import argparse
import asyncio
import copy
import json
import math
import re
import statistics
import time
from pathlib import Path

from mcp.types import Tool, ToolAnnotations

from mcp_gateway.config import GatewayConfig, ServerConfig, load_config
from mcp_gateway.service import Gateway
from mcp_gateway.tools.search import SearchCatalog, SearchWeights, rank_catalogs

ROOT = Path(__file__).resolve().parents[1]


def read_json(path):
    if path.stat().st_size > 16 * 1024 * 1024:
        raise ValueError("Diagnostic input exceeds 16 MiB")
    return json.loads(path.read_text(encoding="utf-8"))


def offline_catalog(path):
    data = read_json(path)
    servers, raw = {}, {}
    for entry in data["servers"]:
        server = ServerConfig(
            id=entry["id"],
            endpoint=f"https://diagnostic.invalid/{entry['id']}",
            trust_read_only_annotations=entry.get("trust_read_only_annotations", False),
            write_tools=tuple(entry.get("write_tools", [])),
        )
        if server.id in servers:
            raise ValueError("Duplicate diagnostic server ID")
        servers[server.id] = server
        raw[server.id] = [Tool.model_validate(tool) for tool in entry["tools"]]
    GatewayConfig(servers=tuple(servers.values()))
    return data.get("label", "offline snapshot"), servers, raw, []


async def live_catalog(path, owner):
    # Доверенная локальная CLI: права и текущие credentials проверяются тем же Gateway.
    gateway = Gateway(load_config(path))
    servers, raw, unavailable = {}, {}, []
    for server in await gateway.visible_servers(owner):
        try:
            async with asyncio.timeout(gateway.config.search_timeout_seconds):
                catalog = await gateway._search_catalog(server, owner)
        except Exception:  # noqa: BLE001 -- не печатаем credentials/ответы upstream в CLI
            unavailable.append(server.id)
            continue
        servers[server.id] = server
        raw[server.id] = [
            Tool(
                name=t.name,
                description=t.description,
                inputSchema=json.loads(t.input_json),
                outputSchema=json.loads(t.output_json) if t.output_json is not None else None,
                annotations=ToolAnnotations(readOnlyHint=t.read_only),
            )
            for t in catalog.tools
        ]
    return "live authorized snapshot", servers, raw, unavailable


def legacy_search(servers, raw, query, limit, *, explain=False):
    """Старый warm path: deepcopy каталога, substring-score, view для всех совпадений."""
    words = set(re.findall(r"\w+", query.casefold()))
    matches = []
    for server_id, tools in raw.items():
        for tool in copy.deepcopy(tools):
            name = tool.name.casefold()
            description = (tool.description or "").casefold()
            text = f"{server_id} {name} {description}"
            score = sum(word in text for word in words)
            if words and not score:
                continue
            view = Gateway.tool_view(servers[server_id], tool)
            matches.append(
                (
                    score,
                    view,
                    {
                        "tool": f"{server_id}:{tool.name}",
                        "score": score,
                        "matched_name": sorted(w for w in words if w in name),
                        "matched_description": sorted(w for w in words if w in description),
                    }
                    if explain
                    else None,
                )
            )
    return sorted(matches, key=lambda item: (-item[0], item[1]["name"]))[:limit]


def prepare(raw):
    return tuple(SearchCatalog.build(server, tools) for server, tools in raw.items())


def new_search(servers, catalogs, query, limit, weights, *, explain=False):
    hits = rank_catalogs(catalogs, query, limit, weights=weights, explain=explain)
    views = [hit.tool.view(servers[hit.tool.server_id]) for hit in hits]
    return hits, views


def quality(rows, algorithm):
    positive = [r for r in rows if r.get("expected")]
    negative = [r for r in rows if r.get("expected") == []]
    ranks = []
    for row in positive:
        rank = next(
            (i for i, hit in enumerate(row[algorithm], 1) if hit["tool"] in row["expected"]), None
        )
        ranks.append(rank)
    return {
        "positive_queries": len(positive),
        "negative_queries": len(negative),
        "top1_hits": sum(r == 1 for r in ranks),
        "top_k_hits": sum(r is not None for r in ranks),
        "mrr_at_k": round(sum(1 / r for r in ranks if r) / len(ranks), 4) if ranks else None,
        "correct_empty_results": sum(not r[algorithm] for r in negative),
    }


def compare(servers, raw, queries, limit, weights):
    catalogs = prepare(raw)
    rows = []
    for case in queries:
        query = case["query"]
        if not isinstance(query, str) or not 1 <= len(query) <= 200:
            raise ValueError("Query length must be 1..200")
        hits, _ = new_search(servers, catalogs, query, limit, weights, explain=True)
        rows.append(
            {
                "query": query,
                "expected": case.get("expected"),
                "old": [hit[2] for hit in legacy_search(servers, raw, query, limit, explain=True)],
                "new": [hit.explain() for hit in hits],
            }
        )
    return {"queries": rows, "quality": {mode: quality(rows, mode) for mode in ("old", "new")}}


def scaled_catalog(raw, count):
    if not count:
        return raw
    templates = [(server, tool) for server, tools in raw.items() for tool in tools]
    if not templates:
        return raw
    scaled = {server: [] for server in raw}
    for i in range(count):
        server, tool = templates[i % len(templates)]
        scaled[server].append(tool.model_copy(update={"name": f"{tool.name}_bench_{i}"}, deep=True))
    return scaled


def benchmark(servers, raw, queries, limit, weights, repeats):
    started = time.perf_counter()
    catalogs = prepare(raw)
    build_ms = (time.perf_counter() - started) * 1000
    timings = {"old": [], "new": []}
    operations = {
        "old": lambda q: legacy_search(servers, raw, q, limit),
        "new": lambda q: new_search(servers, catalogs, q, limit, weights),
    }
    for query in queries:
        for operation in operations.values():
            operation(query)
    for repetition in range(repeats):
        # Чередуем порядок, чтобы второй алгоритм не получал постоянного преимущества прогрева.
        order = ("old", "new") if repetition % 2 == 0 else ("new", "old")
        for query in queries:
            for mode in order:
                started = time.perf_counter()
                operations[mode](query)
                timings[mode].append((time.perf_counter() - started) * 1000)
    return {
        "scope": "local warm ranking + result materialization; excludes PostgreSQL, MCP network and schema validation",
        "tool_count": sum(len(tools) for tools in raw.values()),
        "index_build_ms": round(build_ms, 3),
        **{
            mode: {
                "samples": len(values),
                "median_ms": round(statistics.median(values), 3),
                "p95_ms": round(sorted(values)[math.ceil(len(values) * 0.95) - 1], 3),
            }
            for mode, values in timings.items()
        },
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group()
    source.add_argument(
        "--catalog", type=Path, help="Offline JSON snapshot; defaults to the synthetic example"
    )
    source.add_argument(
        "--config", type=Path, help="Load tools from allowed MCPs using local Gateway credentials"
    )
    parser.add_argument("--owner", help="User ID for live mode (trusted local operator only)")
    query = parser.add_mutually_exclusive_group()
    query.add_argument("--queries", type=Path, help="JSON list of query/expected cases")
    query.add_argument("--query", action="append", help="Query; may be repeated")
    parser.add_argument("--limit", type=int, default=5)
    parser.add_argument("--name-weight", type=float, default=4)
    parser.add_argument("--description-weight", type=float, default=1)
    parser.add_argument("--repeats", type=int, default=10)
    parser.add_argument(
        "--benchmark-tools", type=int, default=0, help="Synthetic scale for timing only, e.g. 512"
    )
    parser.add_argument("--output", type=Path, help="Save detailed comparison as JSON")
    args = parser.parse_args()
    if (
        not 1 <= args.limit <= 10
        or not 1 <= args.repeats <= 100
        or not 0 <= args.benchmark_tools <= 8192
    ):
        parser.error("limit: 1..10, repeats: 1..100, benchmark-tools: 0..8192")
    weights = SearchWeights(args.name_weight, args.description_weight)
    if args.config:
        if not args.owner:
            parser.error("--config requires --owner")
        label, servers, raw, unavailable = asyncio.run(live_catalog(args.config, args.owner))
    else:
        label, servers, raw, unavailable = offline_catalog(
            args.catalog or ROOT / "examples/search_catalog.json"
        )
    if args.query:
        queries = [{"query": q} for q in args.query]
    elif args.queries:
        queries = read_json(args.queries)
    elif args.catalog or args.config:
        queries = [{"query": "*"}]
    else:
        queries = read_json(ROOT / "examples/search_queries.json")
    if not isinstance(queries, list) or not queries:
        parser.error("Provide a nonempty query list")
    report = compare(servers, raw, queries, args.limit, weights)
    report.update(
        label=label,
        unavailable_servers=unavailable,
        weights={"name": weights.name, "description": weights.description},
        limit=args.limit,
    )
    report["benchmark"] = benchmark(
        servers,
        scaled_catalog(raw, args.benchmark_tools),
        [q["query"] for q in queries],
        args.limit,
        weights,
        args.repeats,
    )
    print(f"Catalog: {label}; unavailable servers: {unavailable}")
    for row in report["queries"]:
        print(f"\nQuery: {row['query']}")
        for mode in ("old", "new"):
            print(mode + ": " + ", ".join(f"{h['tool']} ({h['score']})" for h in row[mode]))
        for hit in row["new"]:
            print(
                f"  {hit['tool']}: exact={hit['exact_name']}; name={hit['name_score']}; "
                f"description={hit['description_score']}; server={hit['server_score']}; "
                f"terms={hit['matched_name'] + hit['matched_description']}"
            )
    print("\nQuality:", json.dumps(report["quality"], ensure_ascii=False))
    print("Timing:", json.dumps(report["benchmark"], ensure_ascii=False))
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(
            json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )


if __name__ == "__main__":
    main()
