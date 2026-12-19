import csv
import os
import sys
import time
from pyspark.sql import SparkSession, functions as F
from load_data import load_table

master = sys.argv[1] if len(sys.argv) > 1 else "local[*]"
shuffle_parts = int(sys.argv[2]) if len(sys.argv) > 2 else 200
use_cache = (sys.argv[3] if len(sys.argv) > 3 else "1") == "1"

spark = (
    SparkSession.builder
    .appName("Ext1_Perf")
    .master(master)
    .config("spark.driver.memory", "4g")
    .config("spark.sql.shuffle.partitions", str(shuffle_parts))
    .config("spark.sql.adaptive.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
n_cores = spark.sparkContext.defaultParallelism

t0 = time.time()

tasks = load_table(spark, "task_events").select(
    "job_id", "task_index", "event_type", "cpu_request", "memory_request"
)
usage = load_table(spark, "task_usage").select(
    "job_id", "task_index", "cpu_rate", "canonical_memory_usage"
)

req = (
    tasks.filter(F.col("event_type") == 1)
    .dropna(subset=["cpu_request", "memory_request"])
    .groupBy("job_id", "task_index")
    .agg(F.avg("cpu_request").alias("cpu_req"), F.avg("memory_request").alias("mem_req"))
)
used = (
    usage.dropna(subset=["cpu_rate", "canonical_memory_usage"])
    .groupBy("job_id", "task_index")
    .agg(F.avg("cpu_rate").alias("cpu_used"), F.avg("canonical_memory_usage").alias("mem_used"))
)

joined = req.join(used, ["job_id", "task_index"])
if use_cache:
    joined = joined.cache()

# 3 actions so caching has a visible impact
n_rows = joined.count()
corr_cpu = joined.stat.corr("cpu_req", "cpu_used")
corr_mem = joined.stat.corr("mem_req", "mem_used")

elapsed = round(time.time() - t0, 2)
print(f"{master} | cores={n_cores} | shuffle={shuffle_parts} | cache={use_cache} | rows={n_rows} | corr=({corr_cpu:.4f}, {corr_mem:.4f}) | {elapsed}s")

os.makedirs("results", exist_ok=True)
out = "results/ext1_perf.csv"
write_header = not os.path.exists(out)
with open(out, "a", newline="") as f:
    w = csv.writer(f)
    if write_header:
        w.writerow(["master", "cores", "shuffle_partitions", "cache", "rows", "time_s"])
    w.writerow([master, n_cores, shuffle_parts, int(use_cache), n_rows, elapsed])

spark.stop()