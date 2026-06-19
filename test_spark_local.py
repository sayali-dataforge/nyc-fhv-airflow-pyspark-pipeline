import os
import sys
from pyspark.sql import SparkSession

os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

spark = (
    SparkSession.builder
    .appName("project1_pyspark_local_test")
    .master("local[1]")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .config("spark.python.worker.reuse", "false")
    .getOrCreate()
)

df = spark.createDataFrame(
    [
        ("raw_ingest", 1),
        ("transform", 2),
        ("quality_check", 3),
    ],
    ["pipeline_step", "step_number"]
)

df.show()

print("Spark version:", spark.version)
print("Python executable:", sys.executable)

spark.stop()