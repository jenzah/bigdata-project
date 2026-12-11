import csv
import json
import duckdb
from pathlib import Path
from statistics import mean

con = duckdb.connect("statcounter.duckdb", read_only=True)

queries = {
    "raw_cells": """
        SELECT COUNT(*) FROM main.stg_statcounter
    """,
    "null_or_empty_values": """
        SELECT COUNT(*) FROM main.stg_statcounter
        WHERE raw_value IS NULL OR raw_value = ''
    """,
    "non_numeric_values": """
        SELECT COUNT(*) FROM main.stg_statcounter
        WHERE raw_value <> '' AND share_pct IS NULL
    """,
    "out_of_range_values": """
        SELECT COUNT(*) FROM main.stg_statcounter
        WHERE share_pct < 0 OR share_pct > 100
    """,
    "silver_rows": """
        SELECT COUNT(*) FROM main.social_share
    """,
    "countries": """
        SELECT COUNT(DISTINCT country)
        FROM main.social_share
    """,
    "country_months_sum_not_100": """
        SELECT COUNT(*) FROM (
            SELECT country, year, month
            FROM main.social_share
            GROUP BY country, year, month
            HAVING ABS(SUM(share_pct) - 100) > 1
        )
    """,
    "duplicate_keys": """
        SELECT COUNT(*) FROM (
            SELECT country, year, month, platform
            FROM main.social_share
            GROUP BY country, year, month, platform
            HAVING COUNT(*) > 1
        )
    """
}

metrics = {}

print("DATA QUALITY METRICS")

for name, query in queries.items():
    value = con.execute(query).fetchall()[0][0]
    metrics[name] = value
    print(f"{name}: {value}")

print("\nINDEPENDENT VERIFICATION: FRANCE")

results = {}

for year in [2015, 2025]:
    values = []

    for file in sorted(Path("bronze_cache").glob(f"*-{year}-*.csv")):
        with file.open(encoding="utf-8-sig", newline="") as f:
            rows = list(csv.reader(f))

        index = rows[0].index("France")
        fb = [
            float(row[index])
            for row in rows[1:]
            if row and row[0].strip().lower() == "facebook"
        ]

        if len(fb) != 1:
            raise ValueError(f"Unexpected Facebook rows: {file}")

        values.append(fb[0])

    assert len(values) == 12

    independent = mean(values)

    dbt_value = con.execute(
        """
        SELECT yearly_share
        FROM main.yearly_share
        WHERE country = 'France'
          AND platform = 'Facebook'
          AND year = ?
        """,
        [year]
    ).fetchall()[0][0]

    difference = abs(independent - dbt_value)

    print(f"Year: {year}")
    print(f"Python independent result: {independent:.4f}")
    print(f"DuckDB/dbt result: {dbt_value:.4f}")
    print(f"Difference: {difference:.8f}")

    results[str(year)] = {
        "python": independent,
        "dbt": dbt_value,
        "difference": difference,
        "months": len(values)
    }

    assert difference <= 0.01

metrics["independent_verification_france"] = results

Path("../logs/dbt_quality_metrics.json").write_text(
    json.dumps(metrics, indent=2)
)

print("\nINDEPENDENT VERIFICATION: PASS")
con.close()
