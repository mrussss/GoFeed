#!/usr/bin/env python3
"""Turn FEED_RESULT log lines into per-round and median summary CSVs."""

import argparse
import csv
import statistics
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from comparison_stats import write_comparison

COLUMNS = [
    "round", "variant", "vus", "requests", "ok", "offered_rps", "ok_rps",
    "p50_ms", "p95_ms", "p99_ms", "source_reads_per_req",
    "pipelines_per_req", "candidates_per_req", "redis_bytes_out_per_req",
    "sql_per_req", "alloc_b_per_req", "mallocs_per_req", "failed", "status",
]
INT = {"round", "vus", "requests", "ok", "failed"}
FLOAT = {
    "offered_rps", "ok_rps", "p50_ms", "p95_ms", "p99_ms",
    "source_reads_per_req", "pipelines_per_req", "candidates_per_req",
    "redis_bytes_out_per_req", "sql_per_req", "alloc_b_per_req",
    "mallocs_per_req",
}
AUDIT_COLUMNS = [
    "oracle_ok", "pure_initial_batches", "hybrid_initial_batches", "refill_batches",
    "mysql_page_fallbacks", "mysql_entity_queries", "http_503",
]
TOTAL_COLUMNS = [
    "elapsed_ns", "redis_lex_calls", "redis_pipelines", "redis_candidates", "redis_bytes_out",
    "mysql_sql", "allocated_bytes", "allocations",
]
DERIVED_COLUMNS = [
    "mysql_page_fallbacks_per_req", "mysql_entity_queries_per_req", "initial_sources_per_req",
    "refills_per_req", "error_pct",
]
METRICS = [*sorted(FLOAT), *DERIVED_COLUMNS, "requests", "ok", "failed", "http_503"]
ROUND_COLUMNS = COLUMNS + AUDIT_COLUMNS + TOTAL_COLUMNS + DERIVED_COLUMNS
SUM_COLUMNS = ["variant", "vus", "rounds"] + [
    name for metric in METRICS for name in (metric, f"{metric}_min", f"{metric}_max")
]


def parse(path: Path) -> list[dict]:
    lines = path.read_text(errors="replace").splitlines()
    audits = {}
    totals = {}
    for line in lines:
        if "FEED_AUDIT," in line:
            round_no, variant, vus, *fields = line.split("FEED_AUDIT,", 1)[1].split(",")
            audits[(int(round_no), variant, int(vus))] = dict(zip(AUDIT_COLUMNS, map(int, fields)))
        if "FEED_TOTALS," in line:
            round_no, variant, vus, *fields = line.split("FEED_TOTALS,", 1)[1].split(",")
            totals[(int(round_no), variant, int(vus))] = dict(zip(TOTAL_COLUMNS, map(int, fields)))
    rows = []
    for line in lines:
        if "FEED_RESULT," not in line:
            continue
        fields = line.split("FEED_RESULT,", 1)[1].split(",")
        if len(fields) != len(COLUMNS):
            raise SystemExit(f"bad FEED_RESULT field count {len(fields)}: {line}")
        row = {}
        for key, value in zip(COLUMNS, fields):
            if key in INT:
                row[key] = int(value)
            elif key in FLOAT:
                row[key] = float(value)
            else:
                row[key] = value
        key = (row["round"], row["variant"], row["vus"])
        if key in totals:
            row.update(totals[key])
        audit = audits.get(key)
        if audit:
            row.update(audit)
            requests = row["requests"]
            row["mysql_page_fallbacks_per_req"] = round(row["mysql_page_fallbacks"] / requests, 6)
            row["mysql_entity_queries_per_req"] = round(row["mysql_entity_queries"] / requests, 6)
            row["initial_sources_per_req"] = round(
                100 * row["pure_initial_batches"] / requests + 6 * row["hybrid_initial_batches"] / requests, 6)
            row["refills_per_req"] = round(row["refill_batches"] / requests, 6)
            row["error_pct"] = round(100 * row["failed"] / requests, 6)
        rows.append(row)
    return rows


def summarize(rows: list[dict]) -> list[dict]:
    groups: dict[tuple, list[dict]] = {}
    for row in rows:
        groups.setdefault((row["variant"], row["vus"]), []).append(row)
    out = []
    for (variant, vus), items in sorted(groups.items()):
        summary = {"variant": variant, "vus": vus, "rounds": len(items)}
        for metric in METRICS:
            values = [row[metric] for row in items if row.get(metric) is not None]
            if values:
                summary[metric] = round(statistics.median(values), 6)
                summary[f"{metric}_min"] = min(values)
                summary[f"{metric}_max"] = max(values)
        out.append(summary)
    return out


def write_csv(path: Path, columns: list[str], rows: list[dict]) -> None:
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("log", type=Path)
    parser.add_argument("--out", type=Path, default=Path("."))
    args = parser.parse_args()
    rows = parse(args.log)
    if not rows:
        raise SystemExit("no FEED_RESULT rows found")
    args.out.mkdir(parents=True, exist_ok=True)
    write_csv(args.out / "rounds.csv", ROUND_COLUMNS, rows)
    summary = summarize(rows)
    write_csv(args.out / "summary.csv", SUM_COLUMNS, summary)
    write_comparison(args.out / "comparison.csv", summary, "vus", "variant", "pure", "hybrid", METRICS)
    print(f"{len(rows)} rounds -> {args.out}")


if __name__ == "__main__":
    main()