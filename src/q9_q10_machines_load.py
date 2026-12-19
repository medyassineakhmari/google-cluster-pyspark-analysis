import os
import time
import pandas as pd
from pyspark.sql import functions as F, Window
from load_data import get_spark, load_table

os.makedirs("results", exist_ok=True)
t0 = time.time()
spark = get_spark("Q9_Q10_Machine_Load")

BIN_US = 300_000_000  # 5 minutes in microseconds

machines_raw = load_table(spark, "machine_events").select("machine_id", "cpus", "memory")
tasks = load_table(spark, "task_events").select(
    "time", "job_id", "task_index", "machine_id", "event_type", "cpu_request", "memory_request"
)
usage = load_table(spark, "task_usage").select(
    "start_time", "end_time", "job_id", "task_index", "machine_id",
    "cpu_rate", "canonical_memory_usage", "maximum_cpu_rate"
)

# Check if any machine changes memory capacity
mem_changes = (
    machines_raw.filter(F.col("memory").isNotNull())
    .groupBy("machine_id").agg(F.countDistinct("memory").alias("n"))
    .filter(F.col("n") > 1).count()
)
print("Machines that changed memory capacity:", mem_changes)

machine_cap = (
    machines_raw.dropna(subset=["cpus", "memory"])
    .dropDuplicates(["machine_id"])
    .select("machine_id", "cpus", "memory")
)

# Filter out zero-duration rows and edge bins (partial at start/end of parts 90-99)
usage_d = (
    usage.withColumn("dur_us", F.col("end_time") - F.col("start_time"))
    .filter(F.col("dur_us") > 0)
    .withColumn("weight", F.col("dur_us") / float(BIN_US))
    .withColumn("time_bin", F.floor(F.col("start_time") / BIN_US).cast("long"))
)
ds = usage_d.agg(
    F.min("dur_us").alias("min_d"), F.max("dur_us").alias("max_d"),
    F.min("time_bin").alias("min_bin"), F.max("time_bin").alias("max_bin"),
).collect()[0]
min_bin, max_bin = ds["min_bin"], ds["max_bin"]
print(f"task_usage duration (s): [{ds['min_d']/1e6:.1f}, {ds['max_d']/1e6:.1f}]")
print(f"time_bin range: {min_bin} -> {max_bin} ({max_bin - min_bin + 1} bins)")

usage_d = usage_d.filter((F.col("time_bin") > min_bin) & (F.col("time_bin") < max_bin))

# Requests per task from SCHEDULE events (event_type == 1)
req_per_task = (
    tasks.filter(F.col("event_type") == 1)
    .dropna(subset=["cpu_request", "memory_request"])
    .groupBy("job_id", "task_index")
    .agg(F.avg("cpu_request").alias("cpu_req"), F.avg("memory_request").alias("mem_req"))
)

# Aggregate usage and requests per (machine_id, time_bin)
machine_bin = (
    usage_d.join(req_per_task, ["job_id", "task_index"], "left")
    .groupBy("machine_id", "time_bin")
    .agg(
        F.count("*").alias("n_records"),
        F.sum(F.col("cpu_req").isNotNull().cast("int")).alias("n_known_req"),
        F.sum(F.col("cpu_rate") * F.col("weight")).alias("cpu_used"),
        F.sum(F.col("canonical_memory_usage") * F.col("weight")).alias("mem_used"),
        F.max("maximum_cpu_rate").alias("max_task_cpu_peak"),
        F.sum(F.col("cpu_req") * F.col("weight")).alias("cpu_req_weighted"),
        F.sum(F.col("mem_req") * F.col("weight")).alias("mem_req_weighted"),
        F.sum("cpu_req").alias("cpu_req_raw"),
        F.sum("mem_req").alias("mem_req_raw"),
    )
    .join(F.broadcast(machine_cap), "machine_id", "inner")
    .withColumn("cpu_util", F.col("cpu_used") / F.col("cpus"))
    .withColumn("mem_util", F.col("mem_used") / F.col("memory"))
    .withColumn("req_coverage", F.col("n_known_req") / F.col("n_records"))
)

# EVICT events (event_type == 2) per (machine_id, time_bin)
evicts = (
    tasks.filter((F.col("event_type") == 2) & F.col("machine_id").isNotNull())
    .withColumn("time_bin", F.floor(F.col("time") / BIN_US).cast("long"))
    .filter((F.col("time_bin") > min_bin) & (F.col("time_bin") < max_bin))
    .groupBy("machine_id", "time_bin").agg(F.count("*").alias("n_evicts"))
)

full_bin = (
    machine_bin.join(evicts, ["machine_id", "time_bin"], "left")
    .fillna({"n_evicts": 0})
    .withColumn("has_evict", (F.col("n_evicts") > 0).cast("int"))
    .cache()
)

cov = full_bin.agg(
    F.count("*").alias("n_bins"),
    F.sum("n_records").alias("tot_rec"),
    F.sum("n_known_req").alias("tot_known"),
    F.sum("n_evicts").alias("tot_evicts"),
    F.sum("has_evict").alias("bins_with_evict"),
    F.sum(F.when(F.col("cpu_util") > 1.0, 1).otherwise(0)).alias("cpu_act"),
    F.sum(F.when(F.col("mem_util") > 1.0, 1).otherwise(0)).alias("mem_act"),
).collect()[0]
n_bins = cov["n_bins"]

print("\n=== Combined table stats (excluding edge bins) ===")
print(f"(machine, 5-min bin) rows: {n_bins}")
print(f"Bins with >=1 EVICT: {cov['bins_with_evict']} ({cov['bins_with_evict']*100.0/n_bins:.3f}%) | Total evicts: {cov['tot_evicts']}")
print(f"Records with known request: {cov['tot_known']} / {cov['tot_rec']} ({cov['tot_known']*100.0/cov['tot_rec']:.2f}%)")

# Q9: Pearson correlations (same bin and previous bin t-1)
c_same = full_bin.agg(
    F.corr("cpu_util", "n_evicts").alias("cpu_util_vs_n_evicts"),
    F.corr("mem_util", "n_evicts").alias("mem_util_vs_n_evicts"),
    F.corr("cpu_util", "has_evict").alias("cpu_util_vs_has_evict"),
    F.corr("mem_util", "has_evict").alias("mem_util_vs_has_evict"),
    F.corr("max_task_cpu_peak", "has_evict").alias("max_task_cpu_vs_has_evict"),
).collect()[0].asDict()

w_m = Window.partitionBy("machine_id").orderBy("time_bin")
lag_df = (
    full_bin.withColumn("prev_bin", F.lag("time_bin").over(w_m))
    .withColumn("prev_cpu_util", F.lag("cpu_util").over(w_m))
    .withColumn("prev_mem_util", F.lag("mem_util").over(w_m))
    .filter(F.col("prev_bin") == F.col("time_bin") - 1)
)
c_lag = lag_df.agg(
    F.corr("prev_cpu_util", "has_evict").alias("prev_cpu_util_vs_has_evict"),
    F.corr("prev_mem_util", "has_evict").alias("prev_mem_util_vs_has_evict"),
).collect()[0].asDict()

print("\n=== Q9: Pearson correlations (same bin & lag t-1) ===")
corr_rows = []
for lag_label, d in [("t", c_same), ("t-1", c_lag)]:
    for k, v in d.items():
        print(f"  [{lag_label}] {k:28s}: {v:.4f}")
        corr_rows.append({"lag": lag_label, "pair": k, "pearson_r": round(v, 4)})
pd.DataFrame(corr_rows).to_csv("results/q9_correlations.csv", index=False)

print("\n=== Q9: Average utilization with vs without eviction ===")
evict_cmp = (
    full_bin.groupBy("has_evict")
    .agg(
        F.count("*").alias("n_bins"),
        F.round(F.avg("cpu_util"), 4).alias("avg_cpu_util"),
        F.round(F.percentile_approx("cpu_util", 0.5), 4).alias("med_cpu_util"),
        F.round(F.avg("mem_util"), 4).alias("avg_mem_util"),
        F.round(F.percentile_approx("mem_util", 0.5), 4).alias("med_mem_util"),
        F.round(F.avg("max_task_cpu_peak"), 4).alias("avg_max_task_cpu"),
    )
    .orderBy("has_evict")
)
evict_cmp.show(truncate=False)
evict_cmp.toPandas().to_csv("results/q9_evict_compare.csv", index=False)

for name, col_u in [("cpu", "cpu_util"), ("mem", "mem_util")]:
    bucket = (
        F.when(F.col(col_u) < 0.2, "1) [0, 0.2)")
        .when(F.col(col_u) < 0.4, "2) [0.2, 0.4)")
        .when(F.col(col_u) < 0.6, "3) [0.4, 0.6)")
        .when(F.col(col_u) < 0.8, "4) [0.6, 0.8)")
        .when(F.col(col_u) < 1.0, "5) [0.8, 1.0)")
        .otherwise("6) >= 1.0")
    )
    out = (
        full_bin.withColumn("util_bucket", bucket)
        .groupBy("util_bucket")
        .agg(
            F.count("*").alias("n_bins"),
            F.sum("has_evict").alias("bins_with_evict"),
            F.round(F.avg("has_evict") * 100.0, 3).alias("pct_bins_evict"),
            F.round(F.avg("n_evicts"), 4).alias("avg_evicts"),
        )
        .orderBy("util_bucket")
    )
    print(f"=== Q9: Eviction rate by {name.upper()} utilization bucket ===")
    out.show(truncate=False)
    out.toPandas().to_csv(f"results/q9_{name}_buckets.csv", index=False)

# Q10: Over-commitment frequency
def overcommit_stats(df, label):
    r = df.agg(
        F.count("*").alias("tot"),
        F.sum(F.when(F.col("cpu_req_weighted") > F.col("cpus"), 1).otherwise(0)).alias("cpu_w"),
        F.sum(F.when(F.col("mem_req_weighted") > F.col("memory"), 1).otherwise(0)).alias("mem_w"),
        F.sum(F.when((F.col("cpu_req_weighted") > F.col("cpus")) | (F.col("mem_req_weighted") > F.col("memory")), 1).otherwise(0)).alias("any_w"),
        F.sum(F.when(F.col("cpu_req_raw") > F.col("cpus"), 1).otherwise(0)).alias("cpu_raw"),
        F.sum(F.when(F.col("mem_req_raw") > F.col("memory"), 1).otherwise(0)).alias("mem_raw"),
        F.sum(F.when((F.col("cpu_req_raw") > F.col("cpus")) | (F.col("mem_req_raw") > F.col("memory")), 1).otherwise(0)).alias("any_raw"),
        F.round(F.avg(F.col("cpu_req_weighted") / F.col("cpus")), 3).alias("avg_cpu_ratio"),
        F.round(F.avg(F.col("mem_req_weighted") / F.col("memory")), 3).alias("avg_mem_ratio"),
        F.sum(F.when(F.col("cpu_util") > 1.0, 1).otherwise(0)).alias("cpu_act"),
        F.sum(F.when(F.col("mem_util") > 1.0, 1).otherwise(0)).alias("mem_act"),
    ).collect()[0]
    tot = r["tot"]
    if tot == 0:
        print(f"{label}: 0 bins")
        return None
    row = {
        "subset": label, "n_bins": tot,
        "cpu_over_w_pct": round(r["cpu_w"] * 100.0 / tot, 2),
        "mem_over_w_pct": round(r["mem_w"] * 100.0 / tot, 2),
        "any_over_w_pct": round(r["any_w"] * 100.0 / tot, 2),
        "cpu_over_raw_pct": round(r["cpu_raw"] * 100.0 / tot, 2),
        "mem_over_raw_pct": round(r["mem_raw"] * 100.0 / tot, 2),
        "any_over_raw_pct": round(r["any_raw"] * 100.0 / tot, 2),
        "avg_cpu_req_ratio": r["avg_cpu_ratio"],
        "avg_mem_req_ratio": r["avg_mem_ratio"],
        "cpu_actual_gt_cap_pct": round(r["cpu_act"] * 100.0 / tot, 3),
        "mem_actual_gt_cap_pct": round(r["mem_act"] * 100.0 / tot, 3),
    }
    print(f"\n--- {label} (n={tot} bins) ---")
    print(f"  Duration-weighted | CPU: {row['cpu_over_w_pct']:.2f}% | Mem: {row['mem_over_w_pct']:.2f}% | Either: {row['any_over_w_pct']:.2f}%")
    print(f"  Raw sum in bin    | CPU: {row['cpu_over_raw_pct']:.2f}% | Mem: {row['mem_over_raw_pct']:.2f}% | Either: {row['any_over_raw_pct']:.2f}%")
    print(f"  Avg weighted ratio| CPU req/cap: {row['avg_cpu_req_ratio']} | Mem req/cap: {row['avg_mem_req_ratio']}")
    return row

print("\n=== Q10: Over-commitment frequency ===")
known_bin = full_bin.filter(F.col("req_coverage") == 1.0)
q10_rows = [
    r for r in [
        overcommit_stats(full_bin, "All bins (lower bound - missing pre-existing tasks)"),
        overcommit_stats(known_bin, "100% known task requests"),
    ] if r is not None
]
pd.DataFrame(q10_rows).to_csv("results/q10_overcommit.csv", index=False)

# Save up to 50k fully-known bins for Q10 ratio distribution plots
if len(q10_rows) == 2 and q10_rows[1]["n_bins"] > 0:
    n_full = q10_rows[1]["n_bins"]
    (
        known_bin.select(
            (F.col("cpu_req_weighted") / F.col("cpus")).alias("cpu_req_util"),
            F.col("cpu_util").alias("cpu_used_util"),
            (F.col("mem_req_weighted") / F.col("memory")).alias("mem_req_util"),
            F.col("mem_util").alias("mem_used_util"),
            "has_evict",
        )
        .sample(False, min(1.0, 50_000 / n_full), seed=42)
        .toPandas()
        .to_csv("results/q10_sample.csv", index=False)
    )

print(f"\nActual weighted usage > machine capacity (all bins): CPU {cov['cpu_act']*100.0/n_bins:.3f}% | Mem {cov['mem_act']*100.0/n_bins:.3f}%")
print(f"Done in {time.time() - t0:.1f} s")
spark.stop()