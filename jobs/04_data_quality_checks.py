# -------------------------------------------------------------------
# Purpose:
# 1. Read the final analytics Parquet table
# 2. Run data quality checks against reporting-ready metrics
# 3. Validate row count, required fields, metric ranges, and table grain
# 4. Write a data quality audit summary
# 5. Fail the job if any critical data quality check fails
# -------------------------------------------------------------------

import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# -------------------------------------------------------------------
# Local PySpark setup
# -------------------------------------------------------------------
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


# -------------------------------------------------------------------
# Project paths
# -------------------------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parents[1]

ANALYTICS_INPUT_PATH = PROJECT_ROOT / "data" / "analytics" / "fhv_daily_metrics"
AUDIT_DIR = PROJECT_ROOT / "data" / "quality" / "_audit"
SPARK_LOCAL_DIR = PROJECT_ROOT / "spark-tmp"

AUDIT_DIR.mkdir(parents=True, exist_ok=True)
SPARK_LOCAL_DIR.mkdir(parents=True, exist_ok=True)

os.environ["TMPDIR"] = str(SPARK_LOCAL_DIR)

if not ANALYTICS_INPUT_PATH.exists():
    raise FileNotFoundError(
        f"Analytics input path not found: {ANALYTICS_INPUT_PATH}"
    )

# -------------------------------------------------------------------
# Local PySpark setup
# -------------------------------------------------------------------
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


# -------------------------------------------------------------------
# Project paths
# -------------------------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parents[1]

ANALYTICS_INPUT_PATH = PROJECT_ROOT / "data" / "analytics" / "fhv_daily_metrics"
AUDIT_DIR = PROJECT_ROOT / "data" / "quality" / "_audit"
SPARK_LOCAL_DIR = PROJECT_ROOT / "spark-tmp"

AUDIT_DIR.mkdir(parents=True, exist_ok=True)
SPARK_LOCAL_DIR.mkdir(parents=True, exist_ok=True)

os.environ["TMPDIR"] = str(SPARK_LOCAL_DIR)

if not ANALYTICS_INPUT_PATH.exists():
    raise FileNotFoundError(
        f"Analytics input path not found: {ANALYTICS_INPUT_PATH}"
    )

# -------------------------------------------------------------------
# Start Spark session
# -------------------------------------------------------------------
spark = (
    SparkSession.builder
    .appName("project1_data_quality_checks")
    .master("local[2]")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .config("spark.python.worker.reuse", "false")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.local.dir", str(SPARK_LOCAL_DIR))
    .config("spark.sql.shuffle.partitions", "32")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# -------------------------------------------------------------------
# Read final analytics table
# -------------------------------------------------------------------
analytics_df = spark.read.parquet(str(ANALYTICS_INPUT_PATH))

print("\n==== Analytics Table Loaded ====")
print(f"Analytics input path: {ANALYTICS_INPUT_PATH}")
analytics_df.printSchema()

analytics_row_count = analytics_df.count()

print("\n==== Analytics Row Count ====")
print(f"Analytics rows available for quality checks: {analytics_row_count:,}")

# -------------------------------------------------------------------
# Helper function to store quality check results
# -------------------------------------------------------------------
quality_checks = []

def add_quality_check(check_name, passed, details):
    quality_checks.append({
        "check_name": check_name,
        "passed": passed,
        "details": details
    })


# -------------------------------------------------------------------
# Check 1: Analytics table must have rows
# -------------------------------------------------------------------
add_quality_check(
check_name="analytics_row_count_greater_than_zero",
passed=analytics_row_count > 0,
details={
"analytics_row_count": analytics_row_count,
"rule": "analytics_row_count must be greater than 0"
}
)

# -------------------------------------------------------------------
# Check 2: Expected analytics columns must exist
# -------------------------------------------------------------------
expected_columns = [
    "pickup_date",
    "pickup_year",
    "pickup_month",
    "total_trips",
    "active_dispatching_bases",
    "active_affiliated_bases",
    "avg_trip_duration_mins",
    "median_trip_duration_mins",
    "min_trip_duration_mins",
    "max_trip_duration_mins",
    "trips_with_pickup_location",
    "trips_with_dropoff_location",
    "pickup_location_coverage_pct",
    "dropoff_location_coverage_pct",
    "rolling_7_day_avg_trips",
    "rolling_7_day_avg_trip_duration",
    "analytics_created_timestamp_utc"
]

actual_columns = analytics_df.columns

missing_columns = sorted(
    list(set(expected_columns) - set(actual_columns))
)

add_quality_check(
    check_name="expected_columns_exist",
    passed=len(missing_columns) == 0,
    details={
        "expected_columns": expected_columns,
        "missing_columns": missing_columns
    }
)

if missing_columns:
    raise ValueError(f"Missing expected analytics columns: {missing_columns}")

# -------------------------------------------------------------------
# Check 3: Required columns must not contain nulls
# -------------------------------------------------------------------
required_not_null_columns = [
    "pickup_date",
    "pickup_year",
    "pickup_month",
    "total_trips",
    "active_dispatching_bases",
    "avg_trip_duration_mins",
    "rolling_7_day_avg_trips"
]

null_count_expressions = [
    F.sum(
        F.when(F.col(column_name).isNull(), 1).otherwise(0)
    ).alias(column_name)
    for column_name in required_not_null_columns
]

null_counts = analytics_df.select(null_count_expressions).collect()[0].asDict()

add_quality_check(
    check_name="required_columns_not_null",
    passed=all(count == 0 for count in null_counts.values()),
    details={
        "null_counts": null_counts,
        "rule": "required analytics columns must have zero null values"
    }
)


# -------------------------------------------------------------------
# Check 3: Required columns must not contain nulls
# -------------------------------------------------------------------
required_not_null_columns = [
    "pickup_date",
    "pickup_year",
    "pickup_month",
    "total_trips",
    "active_dispatching_bases",
    "avg_trip_duration_mins",
    "rolling_7_day_avg_trips"
]

null_count_expressions = [
    F.sum(
        F.when(F.col(column_name).isNull(), 1).otherwise(0)
    ).alias(column_name)
    for column_name in required_not_null_columns
]

null_counts = analytics_df.select(null_count_expressions).collect()[0].asDict()

add_quality_check(
    check_name="required_columns_not_null",
    passed=all(count == 0 for count in null_counts.values()),
    details={
        "null_counts": null_counts,
        "rule": "required analytics columns must have zero null values"
    }
)

# -------------------------------------------------------------------
# Check 4: Metric values must be in valid ranges
# -------------------------------------------------------------------
metric_range_counts = analytics_df.select(
    F.sum(
        F.when(F.col("total_trips") <= 0, 1).otherwise(0)
    ).alias("total_trips_not_positive"),

    F.sum(
        F.when(F.col("avg_trip_duration_mins") <= 0, 1).otherwise(0)
    ).alias("avg_trip_duration_not_positive"),

    F.sum(
        F.when(F.col("median_trip_duration_mins") <= 0, 1).otherwise(0)
    ).alias("median_trip_duration_not_positive"),

    F.sum(
        F.when(F.col("min_trip_duration_mins") <= 0, 1).otherwise(0)
    ).alias("min_trip_duration_not_positive"),

    F.sum(
        F.when(F.col("max_trip_duration_mins") > 1440, 1).otherwise(0)
    ).alias("max_trip_duration_over_24_hours"),

    F.sum(
        F.when(
            (F.col("pickup_location_coverage_pct") < 0)
            | (F.col("pickup_location_coverage_pct") > 1)
            | F.col("pickup_location_coverage_pct").isNull(),
            1
        ).otherwise(0)
    ).alias("invalid_pickup_location_coverage_pct"),

    F.sum(
        F.when(
            (F.col("dropoff_location_coverage_pct") < 0)
            | (F.col("dropoff_location_coverage_pct") > 1)
            | F.col("dropoff_location_coverage_pct").isNull(),
            1
        ).otherwise(0)
    ).alias("invalid_dropoff_location_coverage_pct")
).collect()[0].asDict()

add_quality_check(
    check_name="metric_ranges_valid",
    passed=all(count == 0 for count in metric_range_counts.values()),
    details={
        "metric_range_failure_counts": metric_range_counts,
        "rules": [
            "total_trips must be greater than 0",
            "average, median, and minimum trip duration must be greater than 0",
            "maximum trip duration must not exceed 1440 minutes",
            "location coverage percentages must be between 0 and 1"
        ]
    }
)

# -------------------------------------------------------------------
# Check 5: Analytics table grain must be one row per pickup_date
# -------------------------------------------------------------------
distinct_pickup_date_count = analytics_df.select("pickup_date").distinct().count()

duplicate_pickup_date_count = (
    analytics_df
    .groupBy("pickup_date")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

add_quality_check(
    check_name="one_row_per_pickup_date",
    passed=(
        analytics_row_count == distinct_pickup_date_count
        and duplicate_pickup_date_count == 0
    ),
    details={
        "analytics_row_count": analytics_row_count,
        "distinct_pickup_date_count": distinct_pickup_date_count,
        "duplicate_pickup_date_count": duplicate_pickup_date_count,
        "expected_grain": "one row per pickup_date"
    }
)

# -------------------------------------------------------------------
# Summarize quality check results
# -------------------------------------------------------------------
failed_checks = [
    check
    for check in quality_checks
    if not check["passed"]
]

all_quality_checks_passed = len(failed_checks) == 0

print("\n==== Data Quality Check Results ====")

for check in quality_checks:
    status = "PASSED" if check["passed"] else "FAILED"
    print(f"{status}: {check['check_name']}")


# -------------------------------------------------------------------
# Write data quality audit summary
# -------------------------------------------------------------------
quality_run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

audit_summary = {
    "quality_run_id": quality_run_id,
    "analytics_input_path": str(ANALYTICS_INPUT_PATH),
    "analytics_row_count": analytics_row_count,
    "quality_checks_passed": all_quality_checks_passed,
    "total_quality_checks": len(quality_checks),
    "failed_quality_checks": len(failed_checks),
    "failed_check_names": [
        check["check_name"]
        for check in failed_checks
    ],
    "quality_checks": quality_checks,
    "quality_completed_utc": datetime.now(timezone.utc).isoformat()
}

audit_file = AUDIT_DIR / f"quality_summary_{quality_run_id}.json"

with open(audit_file, "w", encoding="utf-8") as file:
    json.dump(audit_summary, file, indent=2)

print("\n==== Data Quality Audit Summary Written ====")
print(f"Audit file: {audit_file}")


# -------------------------------------------------------------------
# Finish job
# -------------------------------------------------------------------
if not all_quality_checks_passed:
    print("\n==== Data Quality Checks Failed ====")
    print(f"Failed checks: {[check['check_name'] for check in failed_checks]}")
    print(f"Audit File: {audit_file}")

    spark.stop()

    raise ValueError(
        f"Data quality checks failed. "
        f"Failed checks: {[check['check_name'] for check in failed_checks]}"
    )


print("\n==== Data Quality Checks Completed Successfully ====")
print(f"Quality Run ID: {quality_run_id}")
print(f"Analytics Input Path: {ANALYTICS_INPUT_PATH}")
print(f"Analytics Row Count: {analytics_row_count:,}")
print(f"Total Quality Checks: {len(quality_checks)}")
print(f"Audit File: {audit_file}")

spark.stop()