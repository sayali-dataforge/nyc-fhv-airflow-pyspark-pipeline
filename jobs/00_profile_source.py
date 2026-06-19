import os 
import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

os.environ["SPARK_LOCAL_IP"]='127.0.0.1' #sets the local IP address for Spark to use when running in local mode. This is necessary to avoid issues with network communication when running Spark on a single machine.
os.environ["PYSPARK_PYTHON"]=sys.executable #sets the Python executable to be used by PySpark. This ensures that PySpark uses the same Python environment as the one in which the script is running, which can help to avoid issues with package compatibility and other problems that can arise when using different Python environments.
os.environ["PYSPARK_DRIVER_PYTHON"]=sys.executable #sets the Python executable to be used by the PySpark driver. This ensures that the driver uses the same Python environment as the one in which the script is running, which can help to avoid issues with package compatibility and other problems that can arise when using different Python environments.

INPUT_FILE = "data/landing/2023_For_Hire_Vehicles_Trip_Data.csv"

spark = (
    SparkSession.builder
    .appName("project1_profile_source_csv") #names the spark job
    .master("local[2]") #runs the spark job locally with 2 cores. Adjust the number of cores as needed.
    .config("spark.driver.host", "127.0.0.1") #configures the Spark driver to bind to the local IP address. This is necessary when running Spark in local mode to avoid issues with network communication.
    .config("spark.driver.bindAddress", "127.0.0.1") #configures the Spark driver to bind to the local IP address. This is necessary when running Spark in local mode to avoid issues with network communication.
    .config("spark.python.worker.reuse", "false") #disables the reuse of Python worker processes. This can help to avoid issues with memory leaks and other problems that can arise when worker processes are reused.
    .getOrCreate() #creates the SparkSession object, which is the entry point for using Spark.
)

df = (
    spark.read
    .option("header", "true") #specifies that the first row of the CSV file contains the column names.
    .option("inferSchema", "false") #disables automatic inference of the data types of the columns in the CSV file.
    .option("delimiter", ",") #specifies that the delimiter used in the CSV file is a comma.
    .option("mode","PERMISSIVE") 
    .csv(INPUT_FILE) #reads the CSV file specified by the INPUT_FILE variable and creates a DataFrame.
)

print("\n====Column Names====\n")
for column_name in df.columns:
    print(column_name) 

print("\n====Schema====\n")
df.printSchema() #this prints the dataframe structure.

print("\n====Data Sample====\n")
df.show(10, truncate=False) #displays the first 10 rows of the DataFrame without truncating the values. This can help to get a sense of the data and identify any issues with formatting or missing values.

print("\n====Row Count====\n")
row_count = df.count()
print(f"Row Count: {row_count:,}") #counts the number of rows in the DataFrame and prints the result. This can help to understand the size of the dataset and identify any issues with missing or duplicate data.

print("\n===Blank / Null Counts by Column====\n")
null_count_exprs=[]

for column_name in df.columns:
    safe_col = F.col(f"`{column_name}`") #creates a column expression that safely handles column names with special characters or spaces.

    null_count_expr = F.sum(
        F.when (
            safe_col.isNull() | (F.trim(safe_col) == ""), 
            1
        ).otherwise(0)   
    ).alias(column_name)
    
    null_count_exprs.append(null_count_expr) #creates an expression that counts the number of null or blank values in the column. The F.when function checks if the value is null or if it is a blank string (after trimming whitespace), and assigns a value of 1 if either condition is true, and 0 otherwise. The F.sum function then sums up these values to get the total count of null or blank values for the column, and the alias method gives this expression a name corresponding to the column name.
    
df.select(null_count_exprs).show(truncate=False) #selects the expressions that count null or blank values for each column and displays the results. This can help to identify columns with a high number of missing or blank values, which may require further cleaning or analysis.

spark.stop() #stops the SparkSession, which is important to free up resources and avoid issues with memory leaks or other problems that can arise when Spark sessions are left running.

