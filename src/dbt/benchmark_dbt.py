import csv
import json
import os
import socket
import subprocess
import time
from pathlib import Path
from statistics import median
from datetime import datetime, timezone

rows = []

input_mb = sum(
    f.stat().st_size
    for f in Path("bronze_cache").glob("*.csv")
) / 1_000_000

stages = [
    ("bronze_to_silver", "+social_share",
     "social_share"),
    ("silver_to_gold",
     "yearly_share facebook_decline facebook_decline_summary",
     "facebook_decline"),
    ("end_to_end", "+facebook_decline_summary",
     "facebook_decline")
]

for run in range(1, 4):
    for stage, selection, table in stages:
        started = datetime.now(timezone.utc).isoformat()
        t0 = time.perf_counter()

        subprocess.run(
            ["dbt", "run", "--profiles-dir", ".",
             "--select", *selection.split()],
            check=True,
            stdout=subprocess.DEVNULL
        )

        wall = time.perf_counter() - t0

        result = json.loads(
            Path("target/run_results.json").read_text()
        )

        model_seconds = sum(
            r["execution_time"]
            for r in result["results"]
        )

        import duckdb
        with duckdb.connect(
            "statcounter.duckdb", read_only=True
        ) as con:
            count = con.execute(
                f"SELECT COUNT(*) FROM main.{table}"
            ).fetchall()[0][0]

        rows.append({
            "engine": "dbt_duckdb",
            "dataset": "x1",
            "scale_factor": 1,
            "stage": stage,
            "run": run,
            "wall_seconds": round(wall, 4),
            "peak_rss_mb": "",
            "rows_out": count,
            "input_mb": round(input_mb, 4),
            "started_at_utc": started,
            "host_cpus": os.cpu_count(),
            "host": socket.gethostname(),
            "notes": (
                "4 dbt threads; local S3 cache; "
                "CLI startup included; "
                f"model_seconds={model_seconds:.4f}; "
                "S3 transfers excluded"
            )
        })

        print(
            f"Run {run} | {stage}: "
            f"{wall:.3f}s | "
            f"models: {model_seconds:.3f}s | "
            f"rows: {count}",
            flush=True
        )

with open(
    "../benchmark/results_dbt.csv", "w", newline=""
) as f:
    writer = csv.DictWriter(f, fieldnames=rows[0].keys())
    writer.writeheader()
    writer.writerows(rows)

print("\nMEDIAN EXECUTION TIMES")

for stage, _, _ in stages:
    values = [
        r["wall_seconds"]
        for r in rows if r["stage"] == stage
    ]
    print(f"{stage}: {median(values):.3f}s")

print("\nBENCHMARK X1: COMPLETE")
