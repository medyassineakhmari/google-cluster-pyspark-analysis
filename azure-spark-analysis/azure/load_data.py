from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType


VM_TABLE_SCHEMA = StructType([
    StructField("vm_id", StringType(), True),
    StructField("subscription_id", StringType(), True),
    StructField("deployment_id", StringType(), True),
    StructField("timestamp_vm_created", IntegerType(), True),
    StructField("timestamp_vm_deleted", IntegerType(), True),
    StructField("max_cpu", DoubleType(), True),
    StructField("avg_cpu", DoubleType(), True),
    StructField("p95_max_cpu", DoubleType(), True),
    StructField("vm_category", StringType(), True),
    StructField("vm_core_count", IntegerType(), True),
    StructField("vm_memory_gb", DoubleType(), True),
])

CPU_SCHEMA = StructType([
    StructField("timestamp", IntegerType(), True),
    StructField("vm_id", StringType(), True),
    StructField("min_cpu", DoubleType(), True),
    StructField("max_cpu", DoubleType(), True),
    StructField("avg_cpu", DoubleType(), True),
])


def get_spark(app_name="AzureV1Analysis", master="local[*]", shuffle_partitions=32):
    """Create the session. The master must be set here: it cannot change once the session exists."""
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master(master)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.driver.memory", "4g")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


# One row per VM, for all VMs of the full 30-day trace.
def load_vm_table(spark, path="azure_data/vm_metadata/vmtable.csv.gz"):
    return spark.read.csv(path, header=False, schema=VM_TABLE_SCHEMA)


# One row per VM and 5-minute interval. Shards are ordered by time, so the first
# five shards are the first ~29 hours of the trace, not a random sample.
def load_cpu_readings(spark, fmt="csv"):
    if fmt == "parquet":
        return spark.read.schema(CPU_SCHEMA).parquet("azure_data/vm_cpu_parquet")
    return spark.read.csv("azure_data/vm_cpu/*.csv.gz", header=False, schema=CPU_SCHEMA)
