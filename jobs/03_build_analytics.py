# -------------------------------------------------------------------
# Purpose:
# 1. Read clean FHV trip data from the clean zone
# 2. Build business-ready daily trip metrics
# 3. Calculate daily trip counts, average duration, and location coverage
# 4. Add 7-day rolling trip average
# 5. Write analytics-ready Parquet partitioned by year/month
# 6. Write an analytics audit summary
# -------------------------------------------------------------------

import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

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

CLEAN_INPUT_PATH = PROJECT_ROOT / "data" / "clean" / "fhv_trip_data_clean"

ANALYTICS_OUTPUT_PATH = PROJECT_ROOT / "data" / "analytics" / "fhv_daily_metrics"
AUDIT_DIR = PROJECT_ROOT / "data" / "analytics" / "_audit"

SPARK_LOCAL_DIR = PROJECT_ROOT / "spark-tmp"

ANALYTICS_OUTPUT_PATH.mkdir(parents=True, exist_ok=True)
AUDIT_DIR.mkdir(parents=True, exist_ok=True)
SPARK_LOCAL_DIR.mkdir(parents=True, exist_ok=True)

os.environ["TMPDIR"] = str(SPARK_LOCAL_DIR)

if not CLEAN_INPUT_PATH.exists():
    raise FileNotFoundError(f"Clean input path not found: {CLEAN_INPUT_PATH}")

# -------------------------------------------------------------------
# Start Spark Session
# -------------------------------------------------------------------
spark = (
    SparkSession.builder
    .appName("project1_transform_fhv_trip_data")
    .master("local[2]")
    .config("spark.driver.host","127.0.0.1")
    .config("spark.driver.bindAddress","127.0.0.1")
    .config("spark.python.worker.reuse", "false")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.local.dir",str(SPARK_LOCAL_DIR))
    .config("spark.sql.shuffle.partitions", 32)
    .config("spark.sql.adaptive.enabled","true")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# -------------------------------------------------------------------
# Read clean trip level data
# -------------------------------------------------------------------
clean_df = spark.read.parquet(str(CLEAN_INPUT_PATH))

print("\n===== Clean Trip Data Loaded ====")
print(f"Clean input path: {CLEAN_INPUT_PATH}")
clean_df.printSchema()

clean_row_count = clean_df.count()

print("\n==== Clean Input Row Count ====")
print(f"Clean rows available for analytics: {clean_row_count:,}")

# -------------------------------------------------------------------
# Build daily trip metrics
# -------------------------------------------------------------------
daily_metrics_df = (
    clean_df
    .groupBy(
        "pickup_date",
        "pickup_year",
        "pickup_month"
    )
    .agg(
        F.count("*").alias("total_trips"),
        F.countDistinct("dispatching_base_num").alias("active_dispatching_bases"),
        F.countDistinct("affiliated_base_number").alias("active_affiliated_bases"),
        F.avg("trip_duration_minutes").alias("avg_trip_duration_mins"),
        F.expr("percentile_approx(trip_duration_minutes, 0.5)").alias("median_trip_duration_mins"),
        F.min("trip_duration_minutes").alias("min_trip_duration_mins"),
        F.max("trip_duration_minutes").alias("max_trip_duration_mins"),
        F.sum(
            F.when(F.col("pu_location_id").isNotNull(), 1).otherwise(0)
        ).alias("trips_with_pickup_location"),
        F.sum(
            F.when(F.col("do_location_id").isNotNull(), 1).otherwise(0)
        ).alias("trips_with_dropoff_location")
    )
    .withColumn(
        "pickup_location_coverage_pct",
        F.round(
            F.col("trips_with_pickup_location") / F.col("total_trips"),
            4
        )
    )
    .withColumn(
        "dropoff_location_coverage_pct",
        F.round(
            F.col("trips_with_dropoff_location") / F.col("total_trips"),
            4
        )
    )
)

# -------------------------------------------------------------------
# Add rolling 7-day metrics
# -------------------------------------------------------------------
rolling_window = (
    Window.partitionBy("pickup_year").orderBy("pickup_date").rowsBetween(-6, 0)
)

analytics_df = (
    daily_metrics_df
    .withColumn(
        "rolling_7_day_avg_trips",
        F.round(F.avg("total_trips").over(rolling_window), 2)
    )
    .withColumn(
        "rolling_7_day_avg_trip_duration",
        F.round(F.avg("avg_trip_duration_mins").over(rolling_window), 2)
    )
    .withColumn(
        "analytics_created_timestamp_utc",
        F.current_timestamp()
    )
    .orderBy("pickup_date")
)

# -------------------------------------------------------------------
# Count and preview analytics output
# -------------------------------------------------------------------
analytics_row_count = analytics_df.count()
print("\n==== Analytics Row Count ====")
print(f" Daily analytics rows : {analytics_row_count:,}")

print("\n==== Analytics Sample ====")
analytics_df.show(20, truncate=False)

# -------------------------------------------------------------------
# Write analytics output to Parquet
# -------------------------------------------------------------------
print("\n==== Writing Analytics Output to Parquet ====")
analytics_df.write.mode("overwrite").option("compression","snappy").partitionBy("pickup_year","pickup_month").parquet(str(ANALYTICS_OUTPUT_PATH))
print(f"Analytics data written to: {ANALYTICS_OUTPUT_PATH}")

# -------------------------------------------------------------------
# Validate analytics output
# -------------------------------------------------------------------
written_analytics_count = spark.read.parquet(str(ANALYTICS_OUTPUT_PATH)).count()
print("\n==== Written Analytics Row Count ====")
print(f" Written analytics rows : {written_analytics_count:,}")

if written_analytics_count != analytics_row_count:
    raise ValueError(
        f"Analytics row count mismatch."
        f"Before write = {analytics_row_count:,}"
        f", After write = {written_analytics_count:,}"
    )

# -------------------------------------------------------------------
# Write analytics audit summary
# -------------------------------------------------------------------
analytics_run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

audit_summary = {
    "analytics_run_id": analytics_run_id,
    "clean_input_path": str(CLEAN_INPUT_PATH),
    "analytics_output_path": str(ANALYTICS_OUTPUT_PATH),
    "clean_input_row_count": clean_row_count,
    "analytics_row_count": analytics_row_count,
    "written_analytics_count": written_analytics_count,
    "row_count_match": analytics_row_count == written_analytics_count,
    "analytics_grain": "one row per pickup_date",
    "partition_columns": ["pickup_year", "pickup_month"],
    "metrics_created": [
        "total_trips",
        "active_dispatching_bases",
        "active_affiliated_bases",
        "avg_trip_duration_minutes",
        "median_trip_duration_minutes",
        "min_trip_duration_minutes",
        "max_trip_duration_minutes",
        "pickup_location_coverage_pct",
        "dropoff_location_coverage_pct",
        "rolling_7_day_avg_trips",
        "rolling_7_day_avg_duration_minutes"
    ],
    "analytics_completed_utc": datetime.now(timezone.utc).isoformat()
}

audit_file = AUDIT_DIR / f"analytics_summary_{analytics_run_id}.json"

with open(audit_file, "w", encoding="utf-8") as file:
    json.dump(audit_summary, file, indent=2)

print("\n==== Analytics Audit Summary Written ====")
print(f"Audit file: {audit_file}")


# -------------------------------------------------------------------
# Finish job
# -------------------------------------------------------------------
print("\n==== Analytics Build Completed Successfully ====")
print(f"Analytics Run ID: {analytics_run_id}")
print(f"Clean Input Path: {CLEAN_INPUT_PATH}")
print(f"Analytics Output Path: {ANALYTICS_OUTPUT_PATH}")
print(f"Audit File: {audit_file}")

spark.stop()
