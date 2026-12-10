"""Сравнить полноту и охват двухэтапного и полного поиска на размеченном synthetic fixture.

Исполняет production Gateway.search без сети и БД на одинаковых готовых снимках.
Сетевые задержки и RSS измеряются отдельным HTTP/MCP нагрузочным стендом.
"""

import argparse
import asyncio
import json
from pathlib import Path

from mcp.types import Tool, ToolAnnotations
from routing_fixture import DOMAINS, fixture

from mcp_gateway.service import Gateway
from mcp_gateway.tools.naming import public_name
from mcp_gateway.tools.search import SearchCatalog


async def evaluate():
    config, raw = fixture()
    base = {sid: SearchCatalog.build(sid, tools) for sid, tools in raw.items()}
    cases = [
        {
            "query": f"{topic} record details identifier",
            "expected": [public_name(f"server{i:02d}", "get_record_000")],
            "category": "domain",
        }
        for i, (topic, _) in enumerate(DOMAINS)
    ]
    cases += [
        {"query": name, "expected": [public_name("server00", name)], "category": "raw_identifier"}
        for name in ["get_record_000", "get_record_017", "get_record_255"]
    ]
    cases += [
        {
            "query": public_name(sid, "get_record_000"),
            "expected": [public_name(sid, "get_record_000")],
            "category": "qualified_identifier",
        }
        for sid in ["server00", "server17", "server31"]
    ]
    cases += [
        {"query": q, "expected": [], "category": "negative"}
        for q in ["quantum neutrino", "???", "найти задачу"]
    ]
    cases += [
        {
            "query": "inventory record details identifier",
            "expected": [public_name("server17", "get_record_000")],
            "category": variant,
        }
        for variant in [
            "missing_descriptions",
            "tied_descriptions",
            "misleading_descriptions",
            "misleading_strong_match",
        ]
    ]
    cases += [
        {"query": name, "expected": [public_name("server17", name)], "category": "review_raw_name"}
        for name in ["balance", "me", "read.file"]
    ]
    cases += [
        {
            "query": "inventory record details identifier",
            "expected": [public_name("server17", "get_record_000")],
            "category": variant,
        }
        for variant in [
            "review_blocked_annotation",
            "review_blocked_trust",
            "review_blocked_denylist",
            "unique_misleading_match",
        ]
    ]
    cases.append({"query": "*", "expected": None, "category": "wildcard"})
    rows = []
    for case in cases:
        current = config
        catalogs = base.copy()
        variant = case["category"]
        if variant in {"missing_descriptions", "tied_descriptions"}:
            text = (
                "" if variant == "missing_descriptions" else "inventory record details identifier"
            )
            current = config.model_copy(
                update={
                    "servers": tuple(
                        s.model_copy(update={"description": text}) for s in config.servers
                    )
                }
            )
        if variant.startswith("misleading"):
            current = config.model_copy(
                update={
                    "servers": tuple(
                        s.model_copy(
                            update={
                                "description": "inventory record details identifier"
                                if i < 3
                                else ""
                                if i == 17
                                else s.description
                            }
                        )
                        for i, s in enumerate(config.servers)
                    )
                }
            )
        if variant == "misleading_strong_match":
            # Заведомо неверные описания и правдоподобные, но менее подходящие tools.
            # Этот adversarial случай показывает границу ранней остановки, а не скрывается из метрик.
            for sid in ["server00", "server01", "server02"]:
                catalogs[sid] = SearchCatalog.build(
                    sid,
                    [
                        Tool(
                            name=f"read_record_summary_{i:03d}",
                            inputSchema={},
                            description="Inventory record details identifier. "
                            + "Summary of general reference information. " * 30,
                            annotations=ToolAnnotations(readOnlyHint=True),
                        )
                        for i in range(256)
                    ],
                )
        if (
            variant == "review_raw_name"
            or variant.startswith("review_blocked")
            or variant == "unique_misleading_match"
        ):
            # Уникальный лидер: эти случаи не могут случайно уйти в fallback по равным оценкам.
            current = config.model_copy(
                update={
                    "servers": tuple(
                        s.model_copy(
                            update={
                                "description": case["query"] if i == 0 else "General services",
                                **(
                                    {"trust_read_only_annotations": False}
                                    if i == 0 and variant == "review_blocked_trust"
                                    else {}
                                ),
                                **(
                                    {"write_tools": ("summary",)}
                                    if i == 0 and variant == "review_blocked_denylist"
                                    else {}
                                ),
                            }
                        )
                        for i, s in enumerate(config.servers)
                    )
                }
            )
            for sid in catalogs:
                if sid != "server17":
                    catalogs[sid] = SearchCatalog.build(sid, [])
            catalogs["server00"] = SearchCatalog.build(
                "server00",
                [
                    Tool(
                        name="summary",
                        inputSchema={},
                        description=case["query"] + ". " + "General reference information. " * 30,
                        annotations=ToolAnnotations(
                            readOnlyHint=variant != "review_blocked_annotation"
                        ),
                    )
                ],
            )
            if variant == "review_raw_name":
                catalogs["server17"] = SearchCatalog.build(
                    "server17",
                    [
                        Tool(
                            name=case["query"],
                            inputSchema={},
                            description="Current account value",
                            annotations=ToolAnnotations(readOnlyHint=True),
                        )
                    ],
                )
        row = {**case}
        for mode in ["exhaustive", "routed"]:
            gateway = Gateway(current)
            calls = []

            async def visible(owner, current=current):
                return current.servers

            async def load(server, owner, calls=calls, catalogs=catalogs, **kwargs):
                calls.append(server.id)
                return catalogs[server.id]

            gateway.visible_servers = visible
            gateway._search_catalog = load
            result = await gateway.search(
                "fixture", "" + case["query"], 10, exhaustive=mode == "exhaustive"
            )
            names = [t["name"] for t in result["tools"]]
            expected = case["expected"]
            ranks = [names.index(name) + 1 for name in (expected or []) if name in names]
            row[mode] = {
                "top1": bool(ranks and min(ranks) == 1),
                "recall_at_10": bool(ranks),
                "reciprocal_rank": 1 / min(ranks) if ranks else 0,
                "negative_correct": not names if expected == [] else None,
                "queried": len(calls),
                "scope": result["search_scope"],
                "names": names,
            }
        rows.append(row)
    summary = {}
    for mode in ["exhaustive", "routed"]:
        positive = [r for r in rows if r["expected"]]
        negative = [r for r in rows if r["expected"] == []]
        summary[mode] = {
            "positive": len(positive),
            "top1": sum(r[mode]["top1"] for r in positive),
            "recall_at_10": sum(r[mode]["recall_at_10"] for r in positive),
            "mrr": sum(r[mode]["reciprocal_rank"] for r in positive) / len(positive),
            "negative_correct": sum(r[mode]["negative_correct"] for r in negative),
            "negative": len(negative),
            "mean_catalogs": sum(r[mode]["queried"] for r in rows) / len(rows),
        }
    return {
        "label": "Synthetic 32 MCP / 8192 tools; includes deliberately misleading metadata",
        "summary": summary,
        "cases": rows,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    result = asyncio.run(evaluate())
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, ensure_ascii=False, indent=2))
    print(json.dumps(result["summary"], ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
