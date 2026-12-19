from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, LongType, IntegerType, DoubleType, StringType


def get_spark(app_name="GoogleClusterAnalysis"):
    # Start a local Spark session using all available CPU cores
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


# Schemas taken from data/schema.csv
# Using LongType for IDs and timestamps since they exceed 32-bit int.
# Using IntegerType for boolean flags because they are stored as 0/1 in the CSV.

machine_events_schema = StructType([
    StructField("time", LongType(), True),
    StructField("machine_id", LongType(), True),
    StructField("event_type", IntegerType(), True),
    StructField("platform_id", StringType(), True),
    StructField("cpus", DoubleType(), True),
    StructField("memory", DoubleType(), True),
])

job_events_schema = StructType([
    StructField("time", LongType(), True),
    StructField("missing_info", IntegerType(), True),
    StructField("job_id", LongType(), True),
    StructField("event_type", IntegerType(), True),
    StructField("user", StringType(), True),
    StructField("scheduling_class", IntegerType(), True),
    StructField("job_name", StringType(), True),
    StructField("logical_job_name", StringType(), True),
])

task_events_schema = StructType([
    StructField("time", LongType(), True),
    StructField("missing_info", IntegerType(), True),
    StructField("job_id", LongType(), True),
    StructField("task_index", IntegerType(), True),
    StructField("machine_id", LongType(), True),
    StructField("event_type", IntegerType(), True),
    StructField("user", StringType(), True),
    StructField("scheduling_class", IntegerType(), True),
    StructField("priority", IntegerType(), True),
    StructField("cpu_request", DoubleType(), True),
    StructField("memory_request", DoubleType(), True),
    StructField("disk_space_request", DoubleType(), True),
    StructField("different_machines_restriction", IntegerType(), True),
])

task_usage_schema = StructType([
    StructField("start_time", LongType(), True),
    StructField("end_time", LongType(), True),
    StructField("job_id", LongType(), True),
    StructField("task_index", IntegerType(), True),
    StructField("machine_id", LongType(), True),
    StructField("cpu_rate", DoubleType(), True),
    StructField("canonical_memory_usage", DoubleType(), True),
    StructField("assigned_memory_usage", DoubleType(), True),
    StructField("unmapped_page_cache", DoubleType(), True),
    StructField("total_page_cache", DoubleType(), True),
    StructField("maximum_memory_usage", DoubleType(), True),
    StructField("disk_io_time", DoubleType(), True),
    StructField("local_disk_space_usage", DoubleType(), True),
    StructField("maximum_cpu_rate", DoubleType(), True),
    StructField("maximum_disk_io_time", DoubleType(), True),
    StructField("cycles_per_instruction", DoubleType(), True),
    StructField("memory_accesses_per_instruction", DoubleType(), True),
    StructField("sample_portion", DoubleType(), True),
    StructField("aggregation_type", IntegerType(), True),
    StructField("sampled_cpu_usage", DoubleType(), True),
])


def load_table(spark, table_name):
    schemas = {
        "machine_events": machine_events_schema,
        "job_events": job_events_schema,
        "task_events": task_events_schema,
        "task_usage": task_usage_schema,
    }
    path = f"data/{table_name}/*.csv.gz"
    return spark.read.csv(path, header=False, schema=schemas[table_name])