"""Pair per-variant medians without pooling round percentiles."""

import csv
from pathlib import Path


def write_comparison(path: Path, summary: list[dict], group: str, arm: str,
                     baseline: str, treatment: str, metrics: list[str]) -> None:
    indexed = {(row[group], row[arm]): row for row in summary}
    with path.open("w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow([group, "metric", baseline, treatment, "difference", "change_pct"])
        for key in sorted({row[group] for row in summary}):
            control = indexed.get((key, baseline))
            experiment = indexed.get((key, treatment))
            if control is None or experiment is None:
                continue
            for metric in metrics:
                if metric not in control or metric not in experiment:
                    continue
                before, after = control[metric], experiment[metric]
                change = round((after - before) / before * 100, 6) if before else ""
                writer.writerow([key, metric, before, after, round(after - before, 6), change])
