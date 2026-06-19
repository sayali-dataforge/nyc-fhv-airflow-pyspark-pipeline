# NYC FHV Batch Data Pipeline with PySpark and Airflow

## Project Overview

This project is an end-to-end batch data engineering pipeline built with PySpark and Apache Airflow.

The pipeline processes a large NYC For-Hire Vehicle trip dataset with more than 15 million records. It ingests the raw CSV, writes raw Parquet with metadata, transforms and validates records, quarantines invalid rows, removes exact duplicates, builds a reporting-ready daily analytics table, runs data quality checks, and orchestrates the workflow with Airflow.

## Key Skills Demonstrated

- Batch data ingestion from CSV
- PySpark processing on 15M+ records
- Raw, clean, quarantine, and analytics data layers
- Metadata and lineage tracking
- Duplicate detection using row hashing
- Data validation and quarantine logic
- Partitioned Parquet output
- Daily analytics aggregation
- Airflow DAG orchestration
- Audit JSON files for observability

## Architecture

```mermaid
flowchart LR
    A[Landing CSV] --> B[Raw Ingestion]
    B --> C[Raw Parquet with Metadata]
    C --> D[Transform]
    D --> E[Clean Parquet]
    D --> F[Quarantine Parquet]
    E --> G[Analytics Build]
    G --> H[Daily Metrics Parquet]
    H --> I[Data Quality Checks]
    I --> J[Airflow DAG Success]
```

## Pipeline Jobs

| Script | Purpose |
|---|---|
| `jobs/00_profile_source.py` | Profiles the source CSV before pipeline design |
| `jobs/01_raw_ingest.py` | Reads the CSV and writes raw Parquet with ingestion metadata |
| `jobs/02_transform.py` | Casts fields, validates records, quarantines bad rows, and removes duplicates |
| `jobs/03_build_analytics.py` | Builds the final daily analytics table |
| `jobs/04_data_quality_checks.py` | Runs data quality checks against the analytics output |

## Data Layers

| Layer | Path | Purpose |
|---|---|---|
| Landing | `data/landing/` | Original source CSV |
| Raw | `data/raw/fhv_trip_data/` | Source-preserving Parquet with ingestion metadata |
| Clean | `data/clean/fhv_trip_data_clean/` | Typed, validated, deduplicated records |
| Quarantine | `data/clean/fhv_trip_data_quarantine/` | Invalid records preserved for investigation |
| Analytics | `data/analytics/fhv_daily_metrics/` | Reporting-ready daily metrics |

## Transformation Results

| Metric | Count |
|---|---:|
| Raw input rows | 15,858,639 |
| Valid candidate rows before deduplication | 15,854,294 |
| Clean rows after deduplication | 15,842,807 |
| Quarantine rows | 4,345 |
| Duplicate records removed | 11,487 |
| Reconciled row count | 15,858,639 |

Reconciliation rule:

```text
clean rows + quarantine rows + duplicate records removed = raw input rows
```

This ensures that no records disappear silently during transformation.

## Final Analytics Table

The final analytics table has one row per pickup date.

| Metric | Count |
|---|---:|
| Clean input rows | 15,842,807 |
| Analytics output rows | 365 |
| Written analytics rows | 365 |
| Row count match | true |

Partition columns:

```text
pickup_year
pickup_month
```

## Analytics Schema

| Column | Description |
|---|---|
| `pickup_date` | Trip pickup date |
| `pickup_year` | Pickup year used for partitioning |
| `pickup_month` | Pickup month used for partitioning |
| `total_trips` | Total trips for the day |
| `active_dispatching_bases` | Distinct dispatching bases active that day |
| `active_affiliated_bases` | Distinct affiliated bases active that day |
| `avg_trip_duration_mins` | Average trip duration in minutes |
| `median_trip_duration_mins` | Approximate median trip duration in minutes |
| `min_trip_duration_mins` | Minimum trip duration in minutes |
| `max_trip_duration_mins` | Maximum trip duration in minutes |
| `trips_with_pickup_location` | Trips with populated pickup location |
| `trips_with_dropoff_location` | Trips with populated dropoff location |
| `pickup_location_coverage_pct` | Percent of trips with pickup location populated |
| `dropoff_location_coverage_pct` | Percent of trips with dropoff location populated |
| `rolling_7_day_avg_trips` | 7-day rolling average of daily trips |
| `rolling_7_day_avg_trip_duration` | 7-day rolling average of trip duration |
| `analytics_created_timestamp_utc` | Timestamp when analytics table was created |

## Data Quality Checks

The pipeline validates the final analytics table before treating it as reporting-ready.

Checks include:

- Analytics row count is greater than zero
- Expected columns exist
- Required columns are not null
- Metric values are within valid ranges
- Analytics table grain is one row per pickup date

If a critical check fails, the job raises an error so Airflow marks the task as failed.

## Airflow Orchestration

DAG file:

```text
dags/fhv_batch_pipeline_dag.py
```

DAG name:

```text
project1_fhv_batch_pipeline
```

Task order:

```text
raw_ingest >> transform >> build_analytics >> data_quality_checks
```

The Airflow DAG completed successfully with all four tasks green.

## Repository Structure

```text
Project_1/
├── dags/
│   └── fhv_batch_pipeline_dag.py
├── jobs/
│   ├── 00_profile_source.py
│   ├── 01_raw_ingest.py
│   ├── 02_transform.py
│   ├── 03_build_analytics.py
│   └── 04_data_quality_checks.py
├── docs/
├── screenshots/
├── .gitignore
├── requirements.txt
├── airflow-requirements.txt
└── README.md
```

## How to Run Locally

Create the PySpark environment:

```bash
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

Place the source CSV here:

```text
data/landing/2023_For_Hire_Vehicles_Trip_Data.csv
```

Run jobs manually:

```bash
python jobs/01_raw_ingest.py
python jobs/02_transform.py
python jobs/03_build_analytics.py
python jobs/04_data_quality_checks.py
```

Run with Airflow:

```bash
python3.11 -m venv .airflow-venv
source .airflow-venv/bin/activate
python -m pip install -r airflow-requirements.txt

export PROJECT_ROOT="$HOME/de-workspace/Project_1"
export AIRFLOW_HOME="$PROJECT_ROOT/airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$PROJECT_ROOT/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False

airflow standalone
```

Open Airflow at:

```text
http://localhost:8080
```

Then trigger:

```text
project1_fhv_batch_pipeline
```

## Screenshots

Recommended screenshots to include:

```text
screenshots/airflow_dag_success.png
screenshots/analytics_sample_output.png
screenshots/project_folder_structure.png
```

The most important screenshot is the Airflow DAG run showing all tasks green.

## Key Engineering Decisions

### Raw data is stored first

Raw data is preserved before transformation so the pipeline can be reprocessed, audited, and debugged.

### Invalid records are quarantined

Invalid records are not silently dropped. They are written to a quarantine dataset for investigation.

### Parquet is used

Parquet is columnar, compressed, and efficient for analytics workloads.

### Data is partitioned by year and month

Most reporting queries filter by time period, so year/month partitioning improves read efficiency.

### Airflow orchestrates the workflow

Airflow manages task order, retries, logs, run history, and failure visibility.

## Summary

I built an end-to-end batch data pipeline using PySpark and Airflow. The pipeline ingests a 15.8 million row CSV, writes raw Parquet with metadata, transforms and validates records, quarantines invalid rows, removes exact duplicates using a source row hash, creates a partitioned daily analytics table, and runs automated data quality checks. I orchestrated the workflow in Airflow so each stage runs in order with centralized logging, retries, and failure visibility.
