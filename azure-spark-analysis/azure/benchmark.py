import csv
import os
import sys
import time
from pyspark.sql import functions as F
from load_data import get_spark, load_vm_table, load_cpu_readings


master = sys.argv[1] if len(sys.argv) > 1 else "local[*]"
shuffle_parts = int(sys.argv[2]) if len(sys.argv) > 2 else 32
use_cache = (sys.argv[3] if len(sys.argv) > 3 else "1") == "1"

fmt = sys.argv[4] if len(sys.argv) > 4 else "csv"

spark = get_spark("AzureV1_Performance", master, shuffle_parts)

start = time.time()
vms = load_vm_table(spark).select("vm_id", "vm_core_count", "vm_memory_gb")
usage = load_cpu_readings(spark, fmt).select("vm_id", "timestamp", "min_cpu", "max_cpu", "avg_cpu")

vm_usage = (
    usage.groupBy("vm_id")
    .agg(
        F.avg("avg_cpu").alias("avg_cpu_pct"),
        F.max("max_cpu").alias("peak_cpu_pct"),
        F.count("*").alias("n_readings"),
    )
    .join(vms, "vm_id")
)
if use_cache:
    vm_usage = vm_usage.cache()

# Four actions on the same result: without cache(), each one recomputes the whole pipeline.
n_rows = vm_usage.count()
core_corr = vm_usage.stat.corr("vm_core_count", "avg_cpu_pct")
memory_corr = vm_usage.stat.corr("vm_memory_gb", "avg_cpu_pct")
peak_avg_corr = vm_usage.stat.corr("peak_cpu_pct", "avg_cpu_pct")
elapsed = round(time.time() - start, 2)

if core_corr is None:
    core_corr = 0.0
if memory_corr is None:
    memory_corr = 0.0
if peak_avg_corr is None:
    peak_avg_corr = 0.0

print(
    f"{master} | cores={spark.sparkContext.defaultParallelism} | shuffle={shuffle_parts} "
    f"| cache={use_cache} | {fmt} | rows={n_rows} | corr(core,avg)= {core_corr:.4f} "
    f"| corr(memory,avg)= {memory_corr:.4f} | corr(peak,avg)= {peak_avg_corr:.4f} "
    f"| {elapsed}s"
)

os.makedirs("azure_results", exist_ok=True)
out = "azure_results/benchmark.csv"
header = not os.path.exists(out)
with open(out, "a", newline="") as handle:
    writer = csv.writer(handle)
    if header:
        writer.writerow(["format", "master", "cores", "shuffle_partitions", "cache", "rows", "time_s"])
    writer.writerow([fmt, master, spark.sparkContext.defaultParallelism, shuffle_parts, int(use_cache), n_rows, elapsed])

spark.stop()
