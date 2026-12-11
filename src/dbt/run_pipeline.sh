#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

BUCKET="${KUBERNETES_NAMESPACE:?Missing namespace}"
ENDPOINT="https://${AWS_S3_ENDPOINT#https://}"

mkdir -p bronze_cache exports ../data/gold_dbt ../logs

aws s3 sync \
  "s3://$BUCKET/bronze/statcounter/" \
  bronze_cache/ \
  --endpoint-url "$ENDPOINT" \
  --only-show-errors

dbt run --profiles-dir . --select +facebook_decline_summary

python - <<'PY'
import duckdb

con = duckdb.connect("statcounter.duckdb", read_only=True)

con.execute("""
    COPY main.social_share
    TO 'exports/social_share'
    (FORMAT PARQUET, PARTITION_BY (year), OVERWRITE_OR_IGNORE)
""")

for table in ["facebook_decline", "facebook_decline_summary"]:
    con.execute(f"""
        COPY main.{table}
        TO 'exports/{table}.parquet'
        (FORMAT PARQUET)
    """)

    con.execute(f"""
        COPY main.{table}
        TO '../data/gold_dbt/{table}.csv'
        (FORMAT CSV, HEADER TRUE)
    """)

con.close()
PY

aws s3 sync exports/social_share/ \
  "s3://$BUCKET/silver/social_share/" \
  --endpoint-url "$ENDPOINT" --only-show-errors

aws s3 cp exports/facebook_decline.parquet \
  "s3://$BUCKET/gold/facebook_decline/data.parquet" \
  --endpoint-url "$ENDPOINT"

aws s3 cp exports/facebook_decline_summary.parquet \
  "s3://$BUCKET/gold/facebook_decline_summary/data.parquet" \
  --endpoint-url "$ENDPOINT"

aws s3 cp ../data/gold_dbt/facebook_decline.csv \
  "s3://$BUCKET/gold/facebook_decline_csv/countries/data.csv" \
  --endpoint-url "$ENDPOINT"

aws s3 cp ../data/gold_dbt/facebook_decline_summary.csv \
  "s3://$BUCKET/gold/facebook_decline_csv/summary/data.csv" \
  --endpoint-url "$ENDPOINT"

python verify_results.py

echo "PIPELINE COMPLETE"
