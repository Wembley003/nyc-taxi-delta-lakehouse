# NYC Taxi Delta Lakehouse — PySpark + Delta Lake + Airflow + Terraform

> **Verified result (run 10 Dec 2026, local mode, 319 s):** 5,972,150 real
> NYC yellow-taxi trips (Jan–Feb 2024) → Bronze → Silver (5,771,799 rows
> after cleaning) → 4 Gold tables. Total revenue **$157,516,871.40**,
> reconciled Gold vs Silver to the cent (diff −$0.00). **5 pytest tests
> passing.** Streaming demo: 200/200 events ingested. Terraform
> `validate` + `fmt -check` clean.

A small, honest lakehouse: it takes the NYC Taxi & Limousine Commission
yellow-taxi trip records, lands them as Delta tables, cleans them with
typed rules, aggregates them into the tables a dashboard would read, and
gates everything with data-quality checks that fail the run when they
break. It runs in local mode with PySpark + Delta Lake — no cluster, no
cloud account — and the same code is written to move unchanged to
Databricks + AWS (see `docs/migration-databricks-aws.md`).

**Author:** Wembley Emmanuel Ibarra Tepato
([github.com/Wembley003](https://github.com/Wembley003))

## Why this project

A data-engineering interview is not about the prettiest dashboard; it is
about the boring parts done right: incremental loads that never
double-count a month, an upsert that makes re-runs safe, a cleaning step
whose rules are written down and counted, and aggregates that reconcile
with the raw totals. That is what this repo demonstrates, on real data,
with the stack the job asks for: **PySpark, Delta Lake, SQL, Airflow,
Terraform, AWS (as IaC), Kafka-style streaming** — and Python throughout.

## Architecture

```
data/raw/*.parquet ──► bronze_trips (Delta, append, per-file idempotent)
                        │
                        ▼  clean + dedup + MERGE on row_hash
                     silver_trips (Delta)
                        │
                        ├─► gold_daily_zone_revenue   (13,276 rows)
                        ├─► gold_hourly_demand        (1,446 rows)
                        ├─► gold_payment_mix          (5 rows)
                        └─► gold_distance_bands       (5 rows)
                        │
                        ▼  quality gates (fail the run on violation)
                     outputs/quality_report.json

data/stream_in/*.json ──► bronze_stream (Delta, Structured Streaming)
                          (in production the source is a Kafka topic)
```

Medallion layout, same as the Azure lakehouse in this portfolio, but the
lead tool here is **Delta Lake + PySpark** and the problem is different
(urban mobility, not credit risk).

## The data

NYC TLC yellow-taxi trip records, the canonical public dataset for data
engineering. Nothing here is synthetic.

| File | Rows | Size | SHA-256 |
|---|---|---|---|
| `yellow_tripdata_2024-01.parquet` | 2,964,624 | 49,961,641 B | `c4d59da7…2030510` |
| `yellow_tripdata_2024-02.parquet` | 3,007,526 | 50,349,284 B | `c76c43c1…9f9f20` |
| `taxi_zone_lookup.csv` | 265 zones | 12,331 B | `1a99e105…22c8ed` |

- **Source:** NYC TLC public S3 bucket
  (`https://d37ci6vzurychx.cloudfront.net/trip-data/`), downloaded
  10 Dec 2026. The raw files are **not** in the repo (100 MB); the
  pipeline downloads them, or you can drop them in `data/raw/` yourself.
- **Coverage:** trips picked up 2024-01-01 → 2024-02-29, all 5 boroughs
  plus airports. 19 columns: vendor, pickup/dropoff timestamps,
  passenger count, distance, rate code, pickup/dropoff zone ids,
  payment type, fare, tip, tolls, total.

## Results (real run, 10 Dec 2026)

### Pipeline

| Stage | Rows | Note |
|---|---|---|
| Bronze (Jan + Feb) | 5,972,150 | append; re-running skips files already ingested |
| Silver (after cleaning) | 5,771,799 | 200,351 rows removed (3.35%) |
| Gold daily zone revenue | 13,276 | 59 days × 265 zones (sparse) |
| Gold hourly demand | 1,446 | 59 days × 24 h (plus 2 partial) |
| Gold payment mix | 5 | one row per payment type |
| Gold distance bands | 5 | 0–1, 1–3, 3–5, 5–10, 10+ mi |

### What the cleaning removed (200,351 rows, 3.35%)

The quality report counts every removal reason implicitly: rows with
null timestamps, `trip_distance <= 0`, negative fares or totals,
dropoff before pickup, and exact duplicates (same content, same
`row_hash`). Two fills are documented assumptions, not silent fixes:
`passenger_count` null → 1, `payment_type` null → 5 (TLC code Unknown).

### Money

| Metric | Value |
|---|---|
| Total revenue (Silver `total_amount`) | **$157,516,871.40** |
| Gold revenue (sum of daily zone revenue) | **$157,516,871.40** (diff −$0.00) |
| Average fare | $18.46 |
| Average total per trip | $27.29 |
| Average tip % on card payments | 25.81% |

### Payment mix

| Payment type | Trips | Share |
|---|---|---|
| 1 — Credit card | 4,620,613 | 80.05% |
| 2 — Cash | 819,546 | 14.20% |
| 0 — (no TLC code in file) | 264,165 | 4.58% |
| 4 — Dispute | 46,313 | 0.80% |
| 3 — No charge | 21,162 | 0.37% |

### Top pickup zones by revenue (Jan–Feb 2024)

| Zone | Borough | Revenue |
|---|---|---|
| JFK Airport | Queens | $21,047,908.97 |
| LaGuardia Airport | Queens | $11,546,264.08 |
| Midtown Center | Manhattan | $6,850,423.82 |
| Upper East Side South | Manhattan | $5,553,407.10 |
| Times Sq/Theatre District | Manhattan | $5,448,359.22 |

### Trips by distance band

| Band | Trips | Avg fare | Avg speed |
|---|---|---|---|
| 0–1 mi | 1,325,177 | $7.76 | 8.31 mph |
| 1–3 mi | 2,900,093 | $13.03 | 9.51 mph |
| 3–5 mi | 637,659 | $22.23 | 12.47 mph |
| 5–10 mi | 469,964 | $34.01 | 19.84 mph |
| 10+ mi | 438,906 | $64.44 | 60.15 mph |

Speed is derived from the recorded distance and timestamps
(`distance / duration`); the 10+ mi band is dominated by airport
highway trips. No smoothing was applied to the source values.

### Streaming demo

`scripts/produce_stream_events.py` samples 200 real trips and drops them
as JSON in 4 batches (simulating a Kafka topic). Structured Streaming
consumes them into the Delta table `bronze_stream`: **200/200 events**,
0 null pickup timestamps. In production only the source line changes
(`format("kafka")`, see `src/taxi_lakehouse/streaming.py`).

### Tests

**5 pytest tests passing** (`make test`, ~2 min): 3 unit tests on the
pure transforms (filters, dedup, fills, derived columns, gold math on
hand-computed fixtures) and 2 end-to-end tests on a real 5,000-row sample
(full pipeline + DQ gates; idempotency of bronze re-ingest and silver
MERGE; streaming ingest of 20 events).

### Terraform

`terraform validate` and `terraform fmt -check` clean (Terraform 1.9.8).
The configuration creates 3 versioned S3 buckets (bronze/silver/gold),
a Glue catalog database and a least-privilege IAM role for the Spark
jobs. It is validated, not applied: applying it creates real AWS
resources and needs the organisation's credentials.

## How to run

```bash
make setup        # venv + PySpark 3.5.3 + Delta Lake 3.2.1 + Delta jars
make run          # Bronze -> Silver -> Gold + quality gates (~5 min local)
make stream-demo  # 200 JSON events -> bronze_stream via Structured Streaming
make test         # 5 pytest tests
make terraform-validate
```

Requirements: Python 3.12, Java 17 (the code prefers
`~/workspace/jdk17` when `JAVA_HOME` is unset). No Azure/AWS/Databricks
account needed. The raw parquet files download from the TLC bucket on
first run; `data/raw/` already contains the two months used for the
verified run above.

## Honest limits

- **Local mode, not a cluster:** the pipeline runs on `local[2]` with
  2 GB driver memory. The same transforms run on a Databricks cluster
  without code changes (see `docs/migration-databricks-aws.md`), but
  nobody has run them there yet.
- **No real Kafka, no real AWS:** the streaming source is a directory
  of JSON files and the Terraform is validated, not applied. Both are
  labelled as such in the code and docs; the migration note lists the
  exact lines that change.
- **No trip id in the source:** TLC files carry no trip identifier, so
  dedup uses a SHA-256 hash of the whole row. Two genuinely identical
  trips (same vendor, timestamps, distance, fare…) would collapse into
  one; on 5.97 M rows the dedup removed only exact duplicates, counted
  in the quality report.
- **Speed is a derived ratio, not a measurement:** see the distance-band
  table; the source records distance and timestamps, nothing else.
- **Sandbox quirk (documented, not hidden):** the tests build
  DataFrames from small parquet files instead of `createDataFrame`,
  because this sandbox cannot run Spark Python workers (the JVM↔Python
  daemon socket breaks with "Broken pipe"). The pipeline itself never
  needs a Python worker — it only reads files and applies SQL
  expressions — so production behaviour is unaffected.

## Layout

```
src/taxi_lakehouse/
  spark.py            Spark session factory (Delta extensions, local mode)
  transforms.py       pure Bronze -> Silver -> Gold transforms
  pipeline_stages.py  bronze load / silver MERGE / gold build / DQ gates
  streaming.py        Structured Streaming -> Delta (Kafka-ready)
  pipeline.py         CLI: python -m taxi_lakehouse.pipeline
dags/nyc_taxi_lakehouse.py   Airflow DAG (same tasks, same order)
scripts/
  run_dag.py               local DAG runner (no Airflow needed)
  produce_stream_events.py Kafka-topic simulator (JSON batches)
terraform/            S3 + Glue + IAM (validate clean, not applied)
tests/                5 pytest tests (unit + end-to-end + streaming)
docs/migration-databricks-aws.md
data/raw/             TLC parquet + zone lookup (downloaded 10 Dec 2026)
lakehouse/            Delta tables from the verified run (regenerable)
outputs/quality_report.json
```
