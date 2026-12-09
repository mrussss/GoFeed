#!/usr/bin/env python3
"""Turn LIKE_RESULT log lines into per-round and median summary CSVs."""

import argparse
import csv
import statistics
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from comparison_stats import write_comparison

COLUMNS = [
    "shape", "arm", "round", "workload", "target_rate", "seconds",
    "offered", "accepted", "failed", "kafka_records", "applied",
    "offered_rps", "accepted_rps", "applied_rps",
    "http_p50_ms", "http_p95_ms", "http_p99_ms",
    "peak_lag", "end_lag", "drain_s", "sql_calls", "sql_per_cmd",
    "lock_waits", "lock_ms", "partitions",
]
INT = {"round", "seconds", "offered", "accepted", "failed", "kafka_records",
       "applied", "peak_lag", "end_lag", "sql_calls", "lock_waits", "lock_ms",
       "p0", "p1", "p2", "p3"}
FLOAT = {"target_rate", "offered_rps", "accepted_rps", "applied_rps",
         "http_p50_ms", "http_p95_ms", "http_p99_ms", "drain_s", "sql_per_cmd"}
WINDOW_COLUMNS = [
    "dispatched", "window_accepted", "window_applied", "snapshot_s",
    "last_dispatch_s", "last_http_s", "sync_apply_errors", "mysql_statement_errors",
]
DERIVED_COLUMNS = [
    "scheduled", "undispatched", "window_applied_rps", "http_error_pct",
    "mysql_statement_error_pct", "final_lag",
]
ROUND_COLUMNS = COLUMNS[:-1] + ["p0", "p1", "p2", "p3"] + WINDOW_COLUMNS + DERIVED_COLUMNS
METRICS = [
    "scheduled", "dispatched", "undispatched", "accepted", "applied",
    "offered_rps", "accepted_rps", "window_applied_rps", "applied_rps",
    "http_p50_ms", "http_p95_ms", "http_p99_ms", "http_error_pct",
    "mysql_statement_error_pct", "mysql_statement_errors", "peak_lag", "end_lag",
    "final_lag", "drain_s", "sql_per_cmd", "lock_waits", "lock_ms",
]
SUM_COLUMNS = ["shape", "arm", "workload", "target_rate", "rounds"] + [
    name for metric in METRICS for name in (metric, f"{metric}_min", f"{metric}_max")
]


def parse(path: Path) -> list[dict]:
    rows = []
    lines = path.read_text(errors="replace").splitlines()
    windows = {}
    audits = set()
    for line in lines:
        if "LIKE_WINDOW," in line:
            shape, arm, round_no, *fields = line.split("LIKE_WINDOW,", 1)[1].split(",")
            windows[(shape, arm, int(round_no))] = dict(zip(WINDOW_COLUMNS, map(float, fields)))
        if "LIKE_AUDIT," in line:
            shape, arm, round_no, *_ = line.split("LIKE_AUDIT,", 1)[1].split(",")
            audits.add((shape, arm, int(round_no)))
    for line in lines:
        if "LIKE_RESULT," not in line:
            continue
        payload = line.split("LIKE_RESULT,", 1)[1]
        fields = payload.split(",")
        # Smoke logs from before the lock counters were added lack the two
        # lock fields; keep those archived lines readable.
        if len(fields) == 23:
            fields = fields[:22] + ["0", "0"] + fields[22:]
        if len(fields) != len(COLUMNS):
            raise SystemExit(f"bad LIKE_RESULT field count {len(fields)}: {line}")
        row = {}
        for key, value in zip(COLUMNS, fields):
            if key in INT:
                row[key] = int(value)
            elif key in FLOAT:
                row[key] = float(value)
            else:
                row[key] = value
        partitions = [int(value) for value in row.pop("partitions").split("|")]
        if len(partitions) != 4:
            raise SystemExit(f"bad partition split {partitions}: {line}")
        for index, value in enumerate(partitions):
            row[f"p{index}"] = value
        key = (row["shape"], row["arm"], row["round"])
        window = windows.get(key)
        if window:
            row.update(window)
            row["scheduled"] = int(row["seconds"] * row["target_rate"])
            row["offered"] = int(row["dispatched"])
            row["undispatched"] = row["scheduled"] - row["offered"]
            row["window_applied_rps"] = round(row["window_applied"] / row["snapshot_s"], 4)
            row["http_error_pct"] = round(100 * row["failed"] / max(row["offered"], 1), 6)
            if "mysql_statement_errors" in row:
                row["mysql_statement_error_pct"] = round(100 * row["mysql_statement_errors"] / max(row["sql_calls"], 1), 6)
            if key in audits:
                row["final_lag"] = 0 if row["arm"] == "kafka" else None
            if row["offered"] != row["accepted"] + row["failed"]:
                # Early smoke experiments dispatched queued arrivals after cutoff.
                row["offered"] = row["accepted"] + row["failed"]
                row["http_error_pct"] = round(100 * row["failed"] / max(row["offered"], 1), 6)
        rows.append(row)
    return rows


def summarize(rows: list[dict]) -> list[dict]:
    groups: dict[tuple, list[dict]] = {}
    for row in rows:
        groups.setdefault((row["shape"], row["arm"]), []).append(row)
    out = []
    for (shape, arm), items in sorted(groups.items()):
        summary = {
            "shape": shape, "arm": arm, "workload": items[0]["workload"],
            "target_rate": items[0]["target_rate"], "rounds": len(items),
        }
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
        raise SystemExit("no LIKE_RESULT rows found")
    args.out.mkdir(parents=True, exist_ok=True)
    write_csv(args.out / "rounds.csv", ROUND_COLUMNS, rows)
    summary = summarize(rows)
    write_csv(args.out / "summary.csv", SUM_COLUMNS, summary)
    write_comparison(args.out / "comparison.csv", summary, "shape", "arm", "sync", "kafka", METRICS)
    lag = []
    for line in args.log.read_text(errors="replace").splitlines():
        if "LIKE_LAG," in line:
            lag.append(dict(zip(["shape", "arm", "round", "elapsed_s", "lag"],
                                line.split("LIKE_LAG,", 1)[1].split(","))))
    write_csv(args.out / "lag-samples.csv", ["shape", "arm", "round", "elapsed_s", "lag"], lag)
    print(f"{len(rows)} rounds -> {args.out}")


if __name__ == "__main__":
    main()