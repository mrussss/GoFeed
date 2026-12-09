#!/usr/bin/env python3

import csv
import sys
from pathlib import Path


def gather(files, marker, fields, key_size, target):
    rows = {}
    for path in files:
        lines = path.read_text().splitlines()
        for line in lines:
            _, found, value = line.partition(f": {marker},")
            if found:
                row = value.split(",")
                if len(row) != len(fields):
                    raise ValueError(f"{path}: unexpected number of fields in {row}")
                key = tuple(row[:key_size])
                rows.setdefault(key, row)
    with (destination / target).open("w", newline="") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        writer.writerow(fields)
        writer.writerows(rows.values())


source = Path(sys.argv[1])
destination = Path(__file__).resolve().parent
sql = [source / "sql.log", source / "sql-variant.log"]
sql_key = "variant,round,workload,batch,concurrency"
gather(sql, "SQLCASE", f"{sql_key},applied,seconds,applied_rps,lock_waits,lock_wait_ms".split(","), 5, "sql-throughput.csv")
gather(sql, "SQLTX", f"{sql_key},p95_ms,p99_ms".split(","), 5, "sql-transaction-latency.csv")
gather(sql, "SQLSTAGE", f"{sql_key},stage,calls,total_ms,p95_ms,p99_ms".split(","), 6, "sql-stages.csv")
kafka = [source / "kafka.log", source / "factorial.log"] + sorted(source.glob("kafka-retry-*.log"))
gather(
    kafka,
    "KAFKACASE",
    ("variant,mode,round,workload,target_rps,load_seconds,accepted,accepted_rps,applied_window_rps,"
     "applied_second_half_rps,applied_through_drain_rps,peak_lag,end_window_lag,drain_seconds,"
     "mean_batch,visible_p95_ms,visible_p99_ms,sql_tx_p95_ms,lock_waits,lock_wait_ms").split(","),
    5, "kafka-throughput.csv",
)
