#!/usr/bin/env python3

import csv
import sys
from pathlib import Path


def collect(logs, marker, fields, output):
    with output.open("w", newline="") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        writer.writerow(fields.split(","))
        for log in logs:
            for line in log.read_text().splitlines():
                _, match, record = line.partition(f": {marker},")
                if match:
                    values = record.split(",")
                    if len(values) != len(fields.split(",")):
                        raise ValueError(f"{log}: unexpected fields in {record}")
                    writer.writerow(values)


source = Path(sys.argv[1])
destination = Path(__file__).resolve().parent
collect(
    [source / f"partition-{i}.log" for i in range(1, 4)],
    "PARTITION",
    "round,key,partitions,workload,target_rps,load_seconds,accepted,accepted_rps,"
    "http_p95_ms,http_p99_ms,applied_window_rps,applied_through_drain_rps,"
    "peak_lag,end_window_lag,drain_seconds,mean_batch,innodb_row_lock_waits,"
    "innodb_row_lock_wait_ms,transaction_p95_ms,partition_counts",
    destination / "partition-rounds.csv",
)
collect(
    [source / "fanout.log"],
    "FANOUT_BATCH",
    "followers,active_pct,batch_size,round,inbox_writes,followers_scanned,sql_queries,"
    "redis_mgets,redis_round_trips,fanout_ms,sql_ms,redis_mget_ms,redis_inbox_pipeline_ms,go_alloc_bytes",
    destination / "fanout-rounds.csv",
)
