import os
import pandas as pd
from pyspark.sql import functions as F
from load_data import get_spark, load_vm_table, load_cpu_readings


os.makedirs("azure_results", exist_ok=True)
spark = get_spark("AzureV1_Analysis")

vms = load_vm_table(spark)
usage = load_cpu_readings(spark)

# --- Provisioned capacity (full trace) ---
n_vms = vms.select("vm_id").distinct().count()
print("Distinct Azure VMs:", n_vms)

vm_capacity = (
    vms.filter(F.col("vm_core_count").isNotNull() & F.col("vm_memory_gb").isNotNull())
    .dropDuplicates(["vm_id"])
)
total_capacity = vm_capacity.count()

core_distribution = (
    vm_capacity.groupBy("vm_core_count")
    .agg(F.count("*").alias("n_vms"), F.round(F.avg("vm_memory_gb"), 2).alias("avg_memory_gb"))
    .withColumn("pct_vms", F.round(F.col("n_vms") * 100.0 / total_capacity, 2))
    .orderBy("vm_core_count")
)
core_distribution.show(truncate=False)
core_distribution.toPandas().to_csv("azure_results/vm_core_distribution.csv", index=False)

category_distribution = (
    vm_capacity.groupBy("vm_category")
    .agg(F.count("*").alias("n_vms"), F.round(F.avg("vm_core_count"), 2).alias("avg_cores"))
    .withColumn("pct_vms", F.round(F.col("n_vms") * 100.0 / total_capacity, 2))
    .orderBy(F.desc("n_vms"))
)
category_distribution.show(truncate=False)
category_distribution.toPandas().to_csv("azure_results/vm_category_distribution.csv", index=False)

# --- Per-VM utilization inside the window. Cached because five actions reuse it ---
vm_usage = (
    usage.groupBy("vm_id")
    .agg(
        F.avg("avg_cpu").alias("avg_cpu_pct"),
        F.avg("min_cpu").alias("avg_min_cpu_pct"),
        F.max("max_cpu").alias("peak_cpu_pct"),
        F.count("*").alias("n_readings"),
    )
    .join(vm_capacity.select("vm_id", "vm_core_count", "vm_memory_gb", "subscription_id", "deployment_id"), "vm_id")
).cache()

corr_cpu = vm_usage.stat.corr("vm_core_count", "avg_cpu_pct")
corr_memory = vm_usage.stat.corr("vm_memory_gb", "avg_cpu_pct")
print(f"Core count vs average utilization correlation: {corr_cpu:.4f}")
print(f"Memory vs average utilization correlation: {corr_memory:.4f}")

usage_summary = vm_usage.agg(
    F.count("*").alias("n_matched_vms"),
    F.avg("avg_cpu_pct").alias("avg_cpu_pct"),
    F.avg("peak_cpu_pct").alias("avg_peak_cpu_pct"),
    F.avg("n_readings").alias("avg_readings_per_vm"),
).collect()[0]

summary = pd.DataFrame([{
    "n_distinct_vms": n_vms,
    "n_matched_vms": usage_summary["n_matched_vms"],
    "avg_cpu_pct": round(usage_summary["avg_cpu_pct"], 4),
    "avg_peak_cpu_pct": round(usage_summary["avg_peak_cpu_pct"], 4),
    "avg_readings_per_vm": round(usage_summary["avg_readings_per_vm"], 2),
    "corr_core_avg_cpu": round(corr_cpu, 4),
    "corr_memory_avg_cpu": round(corr_memory, 4),
}])
summary.to_csv("azure_results/azure_summary.csv", index=False)

# --- Concentration of the window's VMs across subscriptions ---
subscription = (
    vm_usage.groupBy("subscription_id")
    .agg(
        F.countDistinct("vm_id").alias("n_vms"),
        F.avg("avg_cpu_pct").alias("avg_cpu_pct"),
        F.avg("peak_cpu_pct").alias("avg_peak_cpu_pct"),
    )
    .orderBy(F.desc("n_vms"))
)
subscription_pd = subscription.toPandas()
subscription_pd.to_csv("azure_results/subscription_concentration.csv", index=False)

n_subscriptions = len(subscription_pd)
if n_subscriptions:
    top10_count = max(1, round(n_subscriptions * 0.10))
    top10_vms = subscription_pd.nlargest(top10_count, "n_vms")["n_vms"].sum()
    total_vms = subscription_pd["n_vms"].sum()
    pareto_pct = top10_vms * 100.0 / total_vms
else:
    top10_count = 0
    pareto_pct = 0.0
pd.DataFrame([{"n_subscriptions": n_subscriptions, "top10_count": top10_count, "top10_vm_pct": round(pareto_pct, 2)}]).to_csv("azure_results/subscription_pareto.csv", index=False)

# --- VMs per average-utilization bucket ---
cpu_bucket = (
    F.when(F.col("avg_cpu_pct") < 10, "1) <10%")
    .when(F.col("avg_cpu_pct") < 30, "2) 10-29%")
    .when(F.col("avg_cpu_pct") < 50, "3) 30-49%")
    .when(F.col("avg_cpu_pct") < 70, "4) 50-69%")
    .otherwise("5) >=70%")
)
load_distribution = (
    vm_usage.withColumn("load_bucket", cpu_bucket)
    .groupBy("load_bucket")
    .agg(
        F.count("*").alias("n_vms"),
        F.round(F.avg("avg_cpu_pct"), 2).alias("avg_cpu_pct"),
        F.round(F.avg("peak_cpu_pct"), 2).alias("avg_peak_cpu_pct"),
    )
    .orderBy("load_bucket")
)
load_distribution.show(truncate=False)
load_distribution.toPandas().to_csv("azure_results/vm_load_distribution.csv", index=False)

# --- Allocated versus used cores at each 5-minute step (Azure counterpart of over-commitment) ---
# Only VMs created before the window ends can appear in it, so the VM side is small enough to broadcast.
window_end = usage.agg(F.max("timestamp")).first()[0]
window_vms = vm_capacity.filter(F.col("timestamp_vm_created") <= window_end).select("vm_id", "vm_core_count")
timeline = (
    # The last timestamp is cut by the shard boundary (only some VMs are present), so drop it.
    usage.filter(F.col("timestamp") < window_end).join(F.broadcast(window_vms), "vm_id")
    .groupBy("timestamp")
    .agg(
        F.count("*").alias("n_vms"),
        F.sum("vm_core_count").alias("allocated_cores"),
        F.sum(F.col("vm_core_count") * F.col("avg_cpu") / 100).alias("used_cores_avg"),
        # Upper bound: assumes that every VM hits its 5-minute maximum at the same instant.
        F.sum(F.col("vm_core_count") * F.col("max_cpu") / 100).alias("used_cores_max"),
    )
    .orderBy("timestamp")
)
timeline.toPandas().round(1).to_csv("azure_results/window_timeline.csv", index=False)

spark.stop()
