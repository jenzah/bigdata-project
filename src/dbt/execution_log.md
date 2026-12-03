# DuckDB/dbt pipeline - Execution log

## 1. Environment

Execution date: 2026-11-26
Platform: Onyxia
Onyxia version: 11.7.2
Namespace: user-a-valony-ece
Service: vscode-pyspark-981518-0
Working directory: /home/onyxia/work/bigdata-project

Tool versions:
- Python: 3.13.15
- Git: 2.55.0
- AWS CLI: 2.36.40
- Kubernetes client: v1.37.0

Evidence: evidence/01_dbt_onyxia_environment.png

## 2. Dataset

Source: StatCounter Global Stats
Period: January 2015 to December 2025
Number of CSV files: 132
Total size: 3106089 bytes
Local path: src/data/raw/

Repository:
https://github.com/jenzah/bigdata-project

Clone command:
git clone https://github.com/jenzah/bigdata-project.git

## 3. S3 configuration

Bucket: s3://user-a-valony-ece/
Endpoint: https://s3.seaweedfs.adm.adaltas.cloud
Region: us-east-1

Temporary credentials retrieved from:
Onyxia > Data Storage > default profile settings.

Credentials loaded into environment variables
using masked Bash input (read -rs).
No credential values are stored in the repository.

Connection test:
aws s3 ls s3://user-a-valony-ece/ \
  --endpoint-url "https://${AWS_S3_ENDPOINT#https://}"

## 4. Technical issues and solutions

### Issue 1: InvalidAccessKeyId

The existing Onyxia service had invalid S3 credentials.
Temporary credentials were renewed manually.

### Issue 2: AWS default profile not found

The original k8s/create-config.sh script explicitly
required the AWS default profile.

The local script was adapted to use environment
variables and the standard AWS credential provider chain.

Compatibility with the Spark environment remains
to be confirmed.

### Issue 3: Kubernetes upload authentication failure

The first ingestion attempt downloaded the CSV files
but failed during the S3 upload.

Credentials were renewed and the Kubernetes
ConfigMap and Secret were recreated.

The precise cause of credential invalidation
was not established.

## 5. Bronze ingestion

Configuration:
bash k8s/create-config.sh

Execution:
kubectl apply -f k8s/job-upload-bronze.yaml

Restart procedure:
kubectl delete job upload-bronze --ignore-not-found
kubectl apply -f k8s/job-upload-bronze.yaml

Execution monitoring:
kubectl get job upload-bronze -w

Kubernetes components:
- ConfigMap: s3-config
- Secret: s3-credentials
- Job: upload-bronze
- Download image: curlimages/curl:8.10.1
- Upload image: amazon/aws-cli:2.17.0
- Shared volume: emptyDir, 100 MiB

Successful execution:
- Date: 2026-11-26
- Duration: 61 seconds
- Job status: Complete
- Completions: 1/1
- Downloaded files: 132

Evidence:
evidence/02_dbt_kubernetes_bronze_execution.png

## 6. Bronze storage verification

S3 path:
s3://user-a-valony-ece/bronze/statcounter/

Verification command:
aws s3 ls s3://user-a-valony-ece/bronze/statcounter/ \
  --endpoint-url "https://${AWS_S3_ENDPOINT#https://}" \
  --recursive --summarize

Verification results:
- Timestamp: 2026-11-26T11:31:22+00:00
- Total objects: 132
- Total size: 3106089 bytes

Evidence:
evidence/03_dbt_s3_bronze_storage.png

## 7. Repository synchronization

Date: 2026-11-30

Retrieved Spark implementation from origin/main.
Reference commit: 21e8db2

Commands:
git fetch origin
git merge --ff-only origin/main

Data contract: src/CONTRACT.md

First personal contribution:
- Commit: 6694617
- Three execution evidence screenshots
- Successfully pushed to origin/main

## 8. DuckDB/dbt implementation

Pending.

## 9. Data quality results

Pending.

## 10. Gold analytical results

Pending.

## 11. Benchmark and independent verification

Pending.

## 12. DuckDB/dbt setup and first model

Environment validated: 2026-11-30
First dbt model executed: 2026-12-03

Versions:
- Python: 3.13.15
- dbt-core: 1.12.7
- dbt-duckdb: 1.11.1
- DuckDB: 2.0.1

Virtual environment:
~/.venvs/bigdata-dbt/

Dependencies:
src/dbt/requirements.txt

Project configuration:
- src/dbt/dbt_project.yml
- src/dbt/profiles.yml
- Threads: 4
- Staging materialization: view
- Silver and Gold materialization: table

Reproduction commands (from repository root):
source ~/.venvs/bigdata-dbt/bin/activate
cd src/dbt
dbt run --profiles-dir . --select stg_bronze_preview

First model results:
- Model: stg_bronze_preview
- Input: January 2015 local CSV
- Rows: 34
- Columns: 239
- Model execution time: 0.26 seconds
- Total model run time: 0.57 seconds
- PASS: 1
- ERROR: 0

Sample validation:
- Facebook France: 84.68%
- Facebook Senegal: 98.84%

Limitations:
This preliminary model validates dbt and DuckDB.
It reads one local CSV, not the full S3 dataset.
Execution times are not benchmark results.

Evidence:
evidence/04_dbt_duckdb_setup.png
evidence/05_dbt_first_model_execution.png
