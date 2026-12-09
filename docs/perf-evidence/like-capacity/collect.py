#!/usr/bin/env python3

import csv
import sys
from pathlib import Path

source = Path(sys.argv[1])
destination = Path(__file__).resolve().parent
logs = [source / name for name in ("screen.log", "sustained.log", "refine.log", "confirm.log") if (source / name).exists()]
prefix = "workload,target_rps,seconds,"
spec = {
    "CAPACITY": (
        "cases.csv", prefix +
        "accepted,failed,kafka_records,accepted_rps,accepted_tail_rps,applied_window_rps,applied_tail_rps,applied_through_drain_rps,"
        "peak_lag,mid_lag,end_lag,end_sample_seconds,drain_seconds,http_p95_ms,http_p99_ms,"
        "visible_p95_ms,visible_p99_ms,innodb_lock_wait_ms,partition_counts",
    ),
    "CAPPOINT": ("lag-samples.csv", prefix + "elapsed_seconds,accepted,applied,lag,partition_lag"),
    "CAPSTAGE": ("stage-times.csv", prefix + "stage,calls,total_ms,p95_ms,p99_ms"),
    "CAPLANE": ("partition-saturation.csv", prefix + "partition,tail_sql_busy_pct,tail_applied_rps"),
}

for marker, (filename, fields) in spec.items():
    with (destination / filename).open("w", newline="") as output:
        writer = csv.writer(output, lineterminator="\n")
        writer.writerow(["phase"] + fields.split(","))
        for log in logs:
            for line in log.read_text().splitlines():
                _, found, payload = line.partition(f": {marker},")
                if found:
                    values = payload.split(",")
                    if len(values) != len(fields.split(",")):
                        raise ValueError(f"{log}: unexpected number of fields in {payload}")
                    writer.writerow([log.stem] + values)
