import os
import time
import pandas as pd
from pyspark.sql import functions as F
from load_data import get_spark, load_table

os.makedirs("results", exist_ok=True)
t0 = time.time()
spark = get_spark("Q8_Request_Vs_Usage")

# Load only needed columns (task_usage has ~20M rows)
tasks = load_table(spark, "task_events").select(
    "job_id", "task_index", "event_type", "cpu_request", "memory_request"
)
usage = load_table(spark, "task_usage").select(
    "start_time", "end_time", "job_id", "task_index",
    "cpu_rate", "maximum_cpu_rate", "canonical_memory_usage", "maximum_memory_usage"
)

# Quick sanity check on task_usage
u = usage.agg(
    F.count("*").alias("rows"),
    F.min("start_time").alias("min_t"),
    F.max("end_time").alias("max_t"),
    F.min("cpu_rate").alias("min_cpu"),
    F.max("cpu_rate").alias("max_cpu"),
    F.max("maximum_cpu_rate").alias("max_peak_cpu"),
    F.max("canonical_memory_usage").alias("max_mem"),
).collect()[0]
print(f"task_usage: {u['rows']} rows | day {u['min_t']/1e6/86400:.3f} -> {u['max_t']/1e6/86400:.3f}")
print(f"cpu_rate: [{u['min_cpu']}, {u['max_cpu']}] | max peak cpu: {u['max_peak_cpu']} | max mem: {u['max_mem']}")

# Requests from SCHEDULE events (event_type == 1) and actual usage per task
req_per_task = (
    tasks.filter(F.col("event_type") == 1)
    .dropna(subset=["cpu_request", "memory_request"])
    .groupBy("job_id", "task_index")
    .agg(
        F.avg("cpu_request").alias("cpu_req"),
        F.avg("memory_request").alias("mem_req"),
        F.countDistinct("cpu_request").alias("n_cpu_req_vals"),
    )
)
usage_per_task = (
    usage.dropna(subset=["cpu_rate", "canonical_memory_usage"])
    .groupBy("job_id", "task_index")
    .agg(
        F.avg("cpu_rate").alias("avg_cpu_used"),
        F.max("maximum_cpu_rate").alias("max_cpu_used"),
        F.avg("canonical_memory_usage").alias("avg_mem_used"),
        F.max("maximum_memory_usage").alias("max_mem_used"),
    )
)

joined = req_per_task.join(usage_per_task, ["job_id", "task_index"], "inner").cache()
n_joined = joined.count()
n_changed_req = joined.filter(F.col("n_cpu_req_vals") > 1).count()
print(f"\nMatched tasks: {n_joined} | cpu_request changed between schedules: {n_changed_req}")

# Q8: Pearson correlations, overall averages and over-use in a single pass
s = joined.agg(
    F.corr("cpu_req", "avg_cpu_used").alias("corr_cpu_avg"),
    F.corr("cpu_req", "max_cpu_used").alias("corr_cpu_max"),
    F.corr("mem_req", "avg_mem_used").alias("corr_mem_avg"),
    F.corr("mem_req", "max_mem_used").alias("corr_mem_max"),
    F.round(F.avg("cpu_req"), 5).alias("avg_cpu_req"),
    F.round(F.avg("avg_cpu_used"), 5).alias("avg_cpu_used"),
    F.round(F.avg("mem_req"), 5).alias("avg_mem_req"),
    F.round(F.avg("avg_mem_used"), 5).alias("avg_mem_used"),
    F.round(F.avg((F.col("avg_cpu_used") > F.col("cpu_req")).cast("double")) * 100.0, 2).alias("pct_avg_cpu_over_req"),
    F.round(F.avg((F.col("avg_mem_used") > F.col("mem_req")).cast("double")) * 100.0, 2).alias("pct_avg_mem_over_req"),
).collect()[0]

print("\n=== Q8: Pearson correlations (requested vs used) ===")
print(f"CPU req vs avg/max CPU used: {s['corr_cpu_avg']:.4f} / {s['corr_cpu_max']:.4f}")
print(f"Mem req vs avg/max Mem used: {s['corr_mem_avg']:.4f} / {s['corr_mem_max']:.4f}")

print("\n=== Q8: Overall averages and over-use ===")
summary = s.asDict()
summary["n_tasks"] = n_joined
summary["n_changed_req"] = n_changed_req
pd.DataFrame([summary]).to_csv("results/q8_summary.csv", index=False)
for k in ["avg_cpu_req", "avg_cpu_used", "avg_mem_req", "avg_mem_used", "pct_avg_cpu_over_req", "pct_avg_mem_over_req"]:
    print(f"  {k:22s}: {summary[k]}")

# Save a 50k sample for the log-log scatter/hexbin plots
cols = ["cpu_req", "avg_cpu_used", "max_cpu_used", "mem_req", "avg_mem_used", "max_mem_used"]
(
    joined.select(*cols)
    .sample(False, min(1.0, 50_000 / max(n_joined, 1)), seed=42)
    .toPandas()
    .to_csv("results/q8_sample.csv", index=False)
)

# Usage grouped by request size buckets (CPU and memory)
for name, req_c, avg_c, max_c in [
    ("cpu", "cpu_req", "avg_cpu_used", "max_cpu_used"),
    ("mem", "mem_req", "avg_mem_used", "max_mem_used"),
]:
    bucket = (
        F.when(F.col(req_c) == 0, "0) == 0")
        .when(F.col(req_c) <= 0.01, "1) (0, 0.01]")
        .when(F.col(req_c) <= 0.02, "2) (0.01, 0.02]")
        .when(F.col(req_c) <= 0.05, "3) (0.02, 0.05]")
        .when(F.col(req_c) <= 0.1, "4) (0.05, 0.10]")
        .otherwise("5) > 0.10")
    )
    ratio = F.when(F.col(req_c) > 0, F.col(avg_c) / F.col(req_c))
    out = (
        joined.withColumn("bucket", bucket).withColumn("ratio", ratio)
        .groupBy("bucket")
        .agg(
            F.count("*").alias("n_tasks"),
            F.round(F.avg(req_c), 4).alias("avg_req"),
            F.round(F.avg(avg_c), 4).alias("avg_used"),
            F.round(F.percentile_approx(avg_c, 0.5), 4).alias("median_used"),
            F.round(F.avg(max_c), 4).alias("avg_peak"),
            F.round(F.avg("ratio"), 3).alias("avg_used_over_req"),
        )
        .orderBy("bucket")
    )
    print(f"\n=== Q8: Usage by {name} request bucket ===")
    out.show(truncate=False)
    out.toPandas().to_csv(f"results/q8_{name}_buckets.csv", index=False)

print(f"Done in {time.time() - t0:.1f} s")
spark.stop()