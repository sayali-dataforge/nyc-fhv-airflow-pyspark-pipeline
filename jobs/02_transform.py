#--------------------------------------------------------
# Purpose: Transform the data
# 1. Read raw Paquet created by 01_raw_ingest.py
# 2. Cast raw string columns to correct data types
# 3. Create derived trip fields such as duration and pickup date
# 4. Separate invalid records into quarantine dataset
# 5. Remove exact duplicate records using source_row_hash
# 6. Write clean Parquet partitioned by pickup year and pickup month
# 7. Write a transform audit summary
#--------------------------------------------------------

import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

#--------------------------------------------------------
# Local Pyspark setup for development
#--------------------------------------------------------
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

#--------------------------------------------------------
# Project paths
#--------------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[1]

RAW_BASE_PATH = PROJECT_ROOT / "data" / "raw" / "fhv_trip_data"

CLEAN_OUTPUT_PATH = PROJECT_ROOT / "data" / "clean" / "fhv_trip_data_clean"
QUARANTINE_OUTPUT_PATH = PROJECT_ROOT / "data" / "clean" / "fhv_trip_data_quarantine"
AUDIT_DIR = PROJECT_ROOT / "data" / "clean" / "_audit"

CLEAN_OUTPUT_PATH.mkdir(parents=True, exist_ok=True)
QUARANTINE_OUTPUT_PATH.mkdir(parents=True, exist_ok=True)
AUDIT_DIR.mkdir(parents=True, exist_ok=True)

#--------------------------------------------------------
# Find latest raw ingestion run
#--------------------------------------------------------

raw_run_paths = sorted( 
    [
        path
        for path in RAW_BASE_PATH.glob("run_id=*")
        if path.is_dir()
    ],
    key=lambda path: path.stat().st_mtime,
    reverse=True
)

if not raw_run_paths:
    raise FileNotFoundError(f"No raw run directories found in {RAW_BASE_PATH}")

RAW_INPUT_PATH = raw_run_paths[0]
RAW_PIPELINE_RUN_ID = RAW_INPUT_PATH.name.replace("run_id=", "")

print("\n==== Latest Raw Run Found ====")
print(f"Raw Input Path: {RAW_INPUT_PATH}")
print(f"Raw Pipeline Run ID: {RAW_PIPELINE_RUN_ID}")

SPARK_LOCAL_DIR = PROJECT_ROOT / 'spark_tmp'
SPARK_LOCAL_DIR.mkdir(parents=True, exist_ok=True)

os.environ["TMPDIR"] = str(SPARK_LOCAL_DIR)

#--------------------------------------------------------
# Spark session setup
#--------------------------------------------------------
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
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

#--------------------------------------------------------
# Read raw Parquet data 
#--------------------------------------------------------
raw_df = spark.read.parquet(str(RAW_INPUT_PATH))

print("\n==== Raw Parquet Loaded ====")
print(f"Raw input path:{RAW_INPUT_PATH}")
raw_df.printSchema()

#--------------------------------------------------------
# Capture raw input row count
#--------------------------------------------------------
raw_row_count = raw_df.count()

print("\n==== Raw Input Row Count ====")
print(f"Raw rows available for transform:{raw_row_count:,}")

# Cast raw string columns into typed columns

typed_df = (
    raw_df
    .withColumn(
        "pickup_timestamp",
        F.to_timestamp(F.col("pickup_datetime"), "MM/dd/yyyy hh:mm:ss a")
    )
    .withColumn(
        "dropoff_timestamp",
        F.to_timestamp(F.col("dropoff_datetime"), "MM/dd/yyyy hh:mm:ss a")
    )
    .withColumn(
        "pu_location_id",
        F.col("PUlocationID").cast("int")
    )
    .withColumn(
        "do_location_id",
        F.col("DOlocationID").cast("int")
    )

)

#--------------------------------------------------------
# Create derived trip fields
#--------------------------------------------------------
transformed_df = (
    typed_df
    .withColumn(
        "trip_duration_minutes",
        (
            F.unix_timestamp("dropoff_timestamp")
            - F.unix_timestamp("pickup_timestamp")
        ) / 60
    )
    .withColumn("pickup_date", F.to_date("pickup_timestamp"))
    .withColumn("pickup_year", F.year("pickup_timestamp"))
    .withColumn("pickup_month", F.month("pickup_timestamp"))
)

#
# Add validation rules
#
validated_df = (
    transformed_df
    .withColumn(
        "validation_errors_raw",
        F.array(
            F.when(
                F.col("dispatching_base_num").isNull()
                | (F.trim(F.col("dispatching_base_num")) == ""),
                F.lit("missing_dispatching_base_num")
            ),

            F.when(
                F.col("pickup_timestamp").isNull(),
                F.lit("invalid_pickup_timestamp")
            ),

            F.when(
                F.col("dropoff_timestamp").isNull(),
                F.lit("invalid_dropoff_timestamp")
            ),

            F.when(
                F.col("trip_duration_minutes").isNull(),
                F.lit("missing_duration")
            ),

            F.when(
                F.col("trip_duration_minutes") <= 0,
                F.lit("non_positive_duration")
            ),

            F.when(
                F.col("trip_duration_minutes") > 1440,
                F.lit("trip_duration_over_24_hours")
            ),

            F.when(
                (F.col("pickup_date") < F.to_date(F.lit("2023-01-01")))
                | (F.col("pickup_date") > F.to_date(F.lit("2023-12-31"))),
                F.lit("pickup_date_outside_2023")
            )
        )
    )

    .withColumn(
        "validation_errors",
        F.expr("filter(validation_errors_raw, x -> x is not null)")
    )

    .withColumn(
        "is_valid_record",
        F.size(F.col("validation_errors")) == 0
    )

    .drop("validation_errors_raw")
)

#
# Split valida records and quarantine records
# 
valid_candidate_df = validated_df.filter(F.col("is_valid_record") == True)

quarantine_df = (
    validated_df
    .filter(F.col("is_valid_record") == False)
    .withColumn("quaratine_timestamp_utc", F.current_timestamp())
)

# 
# deduplicate valid records using source row hash
# 
clean_df = (
    valid_candidate_df
    .dropDuplicates(["source_row_hash"])
    .withColumn("transform_timestamp_utc", F.current_timestamp())
    .select(
        F.col("dispatching_base_num"),
        F.col("Affiliated_base_number").alias("affiliated_base_number"),
        F.col("pickup_timestamp"),
        F.col("dropoff_timestamp"),
        F.col("pickup_date"),
        F.col("pickup_year"),
        F.col("pickup_month"),
        F.col("pu_location_id"),
        F.col("do_location_id"),
        F.col("trip_duration_minutes"),
        F.col("source_file"),
        F.col("source_file_path"),
        F.col("source_file_size_bytes"),
        F.col("source_system"),
        F.col("source_dataset"),
        F.col("pipeline_run_id").alias("raw_pipeline_run_id"),
        F.col("source_row_hash"),
        F.col("ingestion_timestamp_utc"),
        F.col("transform_timestamp_utc")
    )
)

# -------------------------------------------------------------------
# Count records for transform reconciliation
# -------------------------------------------------------------------
valid_candidate_count = valid_candidate_df.count()
quarantine_count = quarantine_df.count()
clean_count = clean_df.count()

duplicate_records_removed = valid_candidate_count - clean_count

reconciled_row_count = (
    clean_count
    + quarantine_count
    + duplicate_records_removed
)

print("\n==== Transform Row Counts ====")
print(f"Raw input rows: {raw_row_count:,}")
print(f"Valid candidate rows before deduplication: {valid_candidate_count:,}")
print(f"Clean rows after deduplication: {clean_count:,}")
print(f"Quarantine rows: {quarantine_count:,}")
print(f"Duplicate records removed: {duplicate_records_removed:,}")
print(f"Reconciled row count: {reconciled_row_count:,}")

if reconciled_row_count != raw_row_count:
    raise ValueError(
        f"Transform reconciliation failed. "
        f"Raw={raw_row_count:,}, "
        f"Clean={clean_count:,}, "
        f"Quarantine={quarantine_count:,}, "
        f"Duplicates Removed={duplicate_records_removed:,}, "
        f"Reconciled={reconciled_row_count:,}"
    )


# -------------------------------------------------------------------
# Write clean and quarantine outputs
# -------------------------------------------------------------------
print("\n==== Writing Clean Data to Parquet ====")

clean_df.write \
    .mode("overwrite") \
    .option("compression", "snappy") \
    .partitionBy("pickup_year", "pickup_month") \
    .parquet(str(CLEAN_OUTPUT_PATH))

print(f"Clean data written to: {CLEAN_OUTPUT_PATH}")


print("\n==== Writing Quarantine Data to Parquet ====")

quarantine_df.write \
    .mode("overwrite") \
    .option("compression", "snappy") \
    .parquet(str(QUARANTINE_OUTPUT_PATH))

print(f"Quarantine data written to: {QUARANTINE_OUTPUT_PATH}")

# -------------------------------------------------------------------
# Write transform audit summary
# -------------------------------------------------------------------
transform_run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

audit_summary = {
    "transform_run_id": transform_run_id,
    "raw_pipeline_run_id": RAW_PIPELINE_RUN_ID,
    "raw_input_path": str(RAW_INPUT_PATH),
    "clean_output_path": str(CLEAN_OUTPUT_PATH),
    "quarantine_output_path": str(QUARANTINE_OUTPUT_PATH),
    "raw_row_count": raw_row_count,
    "valid_candidate_count": valid_candidate_count,
    "clean_count": clean_count,
    "quarantine_count": quarantine_count,
    "duplicate_records_removed": duplicate_records_removed,
    "reconciled_row_count": reconciled_row_count,
    "reconciliation_passed": reconciled_row_count == raw_row_count,
    "transform_completed_utc": datetime.now(timezone.utc).isoformat()
}

audit_file = AUDIT_DIR / f"transform_summary_{transform_run_id}.json"

with open(audit_file, "w", encoding="utf-8") as file:
    json.dump(audit_summary, file, indent=2)

print("\n==== Transform Audit Summary Written ====")
print(f"Audit file: {audit_file}")

# -------------------------------------------------------------------
# Finish job
# -------------------------------------------------------------------
print("\n==== Transform Completed Successfully ====")
print(f"Transform Run ID: {transform_run_id}")
print(f"Raw Pipeline Run ID: {RAW_PIPELINE_RUN_ID}")
print(f"Clean Output Path: {CLEAN_OUTPUT_PATH}")
print(f"Quarantine Output Path: {QUARANTINE_OUTPUT_PATH}")
print(f"Audit File: {audit_file}")

spark.stop()