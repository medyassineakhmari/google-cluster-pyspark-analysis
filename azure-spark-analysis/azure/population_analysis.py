import os
import pandas as pd
from pyspark.sql import functions as F
from load_data import get_spark, load_vm_table

OUT = "azure_results"
TRACE_END = 2591700  # last timestamp of the trace, in seconds

os.makedirs(OUT, exist_ok=True)
spark = get_spark("AzureV1_Population")

vms = (
    load_vm_table(spark)
    .withColumn("lifetime_h", (F.col("timestamp_vm_deleted") - F.col("timestamp_vm_created")) / 3600)
    .withColumn("core_h", F.col("vm_core_count") * F.col("lifetime_h"))
    .withColumn("used_core_h", F.col("core_h") * F.col("avg_cpu") / 100)
    .withColumn("used_cores", F.col("vm_core_count") * F.col("avg_cpu") / 100)
    # Lifetimes touching either edge of the trace are only lower bounds.
    .withColumn("censored", (F.col("timestamp_vm_created") == 0) | (F.col("timestamp_vm_deleted") >= TRACE_END))
    .cache()
)


def save(df, name):
    pdf = df.toPandas()
    pdf.to_csv(f"{OUT}/{name}.csv", index=False)
    print(f"\n{name}\n{pdf.to_string(index=False)}")
    return pdf


# --- 1. Headline figures ---
totals = save(vms.agg(
    F.count("*").alias("n_vms"),
    F.countDistinct("subscription_id").alias("n_subscriptions"),
    F.countDistinct("deployment_id").alias("n_deployments"),
    F.sum("core_h").alias("core_h"),
    F.sum("used_core_h").alias("used_core_h"),
    (F.sum("used_core_h") / F.sum("core_h") * 100).alias("weighted_cpu_pct"),
    F.avg("avg_cpu").alias("mean_vm_cpu_pct"),
    F.percentile_approx("avg_cpu", 0.5, 10000).alias("median_vm_cpu_pct"),
    F.percentile_approx("lifetime_h", 0.5, 10000).alias("median_lifetime_h"),
    F.min("lifetime_h").alias("min_lifetime_h"),
    (F.avg(F.col("censored").cast("int")) * 100).alias("censored_pct"),
    F.corr("vm_core_count", "used_cores").alias("corr_cores_used_cores"),
    F.corr("vm_core_count", "avg_cpu").alias("corr_cores_cpu_pct"),
), "population_summary").iloc[0]


def shares(key):
    """Compare each group's share of VMs with its share of allocated core-hours."""
    return vms.groupBy(key).agg(
        F.count("*").alias("n_vms"),
        (F.count("*") * 100 / float(totals["n_vms"])).alias("pct_vms"),
        (F.sum("core_h") * 100 / float(totals["core_h"])).alias("pct_core_h"),
        (F.sum("used_core_h") / F.sum("core_h") * 100).alias("weighted_cpu_pct"),
        F.percentile_approx("lifetime_h", 0.5, 10000).alias("median_lifetime_h"),
        F.min("lifetime_h").alias("min_lifetime_h"),
        F.percentile_approx("p95_max_cpu", 0.5, 10000).alias("median_p95_cpu_pct"),
    ).orderBy(key)


# --- 2. Which VMs hold the capacity: by size, lifetime and workload category ---
vms = vms.withColumn(
    "lifetime",
    F.when(F.col("lifetime_h") < 0.25, "1) <15 min").when(F.col("lifetime_h") < 1, "2) 15-60 min")
    .when(F.col("lifetime_h") < 24, "3) 1-24 h").when(F.col("lifetime_h") < 168, "4) 1-7 days")
    .otherwise("5) >=7 days"),
)
save(shares("vm_core_count"), "population_by_cores")
save(shares("lifetime"), "population_by_lifetime")
save(shares("vm_category"), "population_by_category")

# --- 3. Cumulative distribution of average and P95 CPU, by 1-point bins ---
cdf = None
for col in ["avg_cpu", "p95_max_cpu"]:
    counts = (
        vms.groupBy(F.least(F.ceil(col), F.lit(100)).cast("int").alias("cpu_pct"))
        .agg(F.count("*").alias(col)).toPandas().set_index("cpu_pct")
    )
    part = counts.reindex(range(101), fill_value=0).cumsum() * 100 / float(totals["n_vms"])
    cdf = part if cdf is None else cdf.join(part)
cdf.round(3).to_csv(f"{OUT}/population_cpu_cdf.csv")
print(cdf.loc[[5, 10, 20, 30, 50, 80, 90]])

# --- 4. What predicts a VM's average CPU? Share of variance explained by each grouping ---
# Adjusted for the number of groups: thousands of tiny groups would otherwise look predictive.
n = float(totals["n_vms"])
total_var = vms.agg(F.var_samp("avg_cpu")).first()[0]
rows = []
for label, keys in [
    ("VM size", ["vm_core_count", "vm_memory_gb"]),
    ("Workload category", ["vm_category"]),
    ("Subscription", ["subscription_id"]),
    ("Subscription + size", ["subscription_id", "vm_core_count", "vm_memory_gb"]),
    ("Deployment", ["deployment_id"]),
]:
    within, groups = (
        vms.groupBy(*keys).agg((F.count("*") * F.var_pop("avg_cpu")).alias("ss"))
        .agg(F.sum("ss"), F.count("*")).first()
    )
    rows.append({"grouping": label, "n_groups": groups,
                 "variance_explained_pct": round((1 - within / (n - groups) / total_var) * 100, 2)})
predictors = pd.DataFrame(rows)
predictors.to_csv(f"{OUT}/population_predictors.csv", index=False)
print(predictors)

# --- 5. Per-subscription totals, used for the concentration curves ---
subs = vms.groupBy("subscription_id").agg(
    F.count("*").alias("n_vms"), F.sum("core_h").alias("core_h"), F.sum("used_core_h").alias("used_core_h"),
).orderBy(F.desc("n_vms")).toPandas()
subs.round(3).to_csv(f"{OUT}/population_subscriptions.csv", index=False)

spark.stop()
