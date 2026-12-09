#!/usr/bin/env python3
"""Recompute HTTP percentiles and check archived round completeness."""

import argparse
import csv
import gzip
from collections import Counter
from itertools import zip_longest
from pathlib import Path


def check(condition: bool, message: str) -> None:
    if not condition:
        raise SystemExit(message)


def load_rounds(directory: Path) -> list[dict]:
    with (directory / "rounds.csv").open(newline="") as handle:
        return list(csv.DictReader(handle))


def read_requests(path: Path):
    with gzip.open(path, "rt", newline="") as handle:
        yield from csv.DictReader(handle)


def verify_percentiles(latencies: list[int], row: dict, prefix: str, label: str):
    check(bool(latencies), f"{label}: no successful response to verify")
    latencies.sort()
    for p in (50, 95, 99):
        measured = latencies[(len(latencies) * p + 99) // 100 - 1] / 1_000_000
        logged = float(row[f"{prefix}p{p}_ms"])
        check(abs(measured - logged) <= 0.000501, f"{label}: P{p} differs from raw requests")


def verify_like(directory: Path, smoke: bool) -> None:
    cases = ["hot-skew-400"] if smoke else [
        "hot-skew-400", "hot-skew-1200", "hot-skew-2000", "mixed-1200", "hot-1200",
    ]
    repeats = range(1, 2 if smoke else 4)
    rows = load_rounds(directory)
    indexed = {(row["shape"], row["arm"], int(row["round"])): row for row in rows}
    check(len(rows) == len(indexed) == len(cases) * len(repeats) * 2, "unexpected Like round count")
    input_fields = ("request_id", "account_id", "video_id", "desired_liked", "scheduled_ns")
    for shape in cases:
        for repeat in repeats:
            arms = ("sync", "kafka")
            labels = [f"{shape}-{arm}-{repeat}" for arm in arms]
            if smoke and not all((shape, arm, repeat) in indexed for arm in arms):
                raise SystemExit(f"missing smoke case {shape}")
            requests = [read_requests(directory / f"{label}.requests.csv.gz") for label in labels]
            statuses = [Counter(), Counter()]
            timings = [[], []]
            for pair in zip_longest(*requests):
                check(all(pair), f"{labels}: different counts of scheduled commands")
                left, right = pair
                check(all(left[field] == right[field] for field in input_fields),
                      f"{labels}: scheduled inputs diverge at {left['request_id']}")
                for index, request in enumerate(pair):
                    status = request["status"]
                    statuses[index][status] += 1
                    if status:
                        dispatch = int(request["dispatch_ns"])
                        response = int(request["response_ns"])
                        seconds = int(indexed[(shape, arms[index], repeat)]["seconds"])
                        check(0 <= dispatch < seconds * 1_000_000_000,
                              f"{labels[index]}: request dispatched outside the window")
                        check(response >= dispatch, f"{labels[index]}: invalid response time")
                    if status == "202":
                        timings[index].append(int(request["http_latency_ns"]))
            for i, arm in enumerate(arms):
                row = indexed[(shape, arm, repeat)]
                accepted, unsent = statuses[i]["202"], statuses[i][""]
                check(accepted == int(row["accepted"]) == int(row["applied"]), f"{labels[i]}: receipt mismatch")
                check(sum(statuses[i].values()) == int(row["scheduled"]), f"{labels[i]}: scheduled count mismatch")
                check(unsent == int(row["undispatched"]), f"{labels[i]}: undispatched count mismatch")
                check(sum(statuses[i].values()) - accepted - unsent == int(row["failed"]),
                      f"{labels[i]}: HTTP error count mismatch")
                if arm == "kafka":
                    check(int(row["final_lag"]) == 0 and int(row["kafka_records"]) == accepted
                          and sum(int(row[f"p{p}"]) for p in range(4)) == accepted,
                          f"{labels[i]}: Kafka partition counts or final lag mismatch")
                verify_percentiles(timings[i], row, "http_", labels[i])
    print(f"Like {len(rows)} rounds: matched scheduled inputs, raw HTTP quantiles, applied receipts and Kafka lag")


def verify_feed(directory: Path, smoke: bool) -> None:
    rows = load_rounds(directory)
    expected = {(vus, variant, rnd) for vus in (50, 100) for variant in ("pure", "hybrid")
                for rnd in range(1, 2 if smoke else 4)}
    check({(int(r["vus"]), r["variant"], int(r["round"])) for r in rows} == expected
          and len(rows) == len(expected), "unexpected Feed round count")
    for row in rows:
        label = f"{row['vus']}vu-{row['variant']}-{row['round']}"
        requests = list(read_requests(directory / f"{label}.requests.csv.gz"))
        successes = [r for r in requests if r["status"] == "200"]
        check(len(requests) == int(row["requests"]), f"{label}: request count mismatch")
        check(len(successes) == int(row["ok"]) == int(row["oracle_ok"]), f"{label}: Oracle count mismatch")
        check(all(r["oracle_ok"] == "true" for r in successes), f"{label}: invalid successful page")
        check(sum(r["status"] == "503" for r in requests) == int(row["http_503"]), f"{label}: HTTP 503 count mismatch")
        verify_percentiles([int(r["http_latency_ns"]) for r in successes], row, "", label)
    print(f"Feed {len(rows)} rounds: matched raw HTTP quantiles, 503 counts and page Oracle results")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("experiment", choices=["like", "feed"])
    parser.add_argument("evidence", type=Path)
    parser.add_argument("--smoke", action="store_true")
    args = parser.parse_args()
    verify = verify_like if args.experiment == "like" else verify_feed
    verify(args.evidence, args.smoke)


if __name__ == "__main__":
    main()
