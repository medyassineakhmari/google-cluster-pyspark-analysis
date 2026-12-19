import os
import pandas as pd
from pyspark.sql import functions as F, Window
from load_data import get_spark, load_table

os.makedirs("results", exist_ok=True)
spark = get_spark("Q11_Noisy_Neighbor")
BIN_US = 300_000_000  # 5 min

machines = (
    load_table(spark, "machine_events")
    .select("machine_id", "cpus", "memory")
    .dropna()
    .dropDuplicates(["machine_id"])
)

usage = (
    load_table(spark, "task_usage")
    .select("start_time", "end_time", "job_id", "task_index",
            "machine_id", "cpu_rate", "cycles_per_instruction")
    .withColumn("dur_us", F.col("end_time") - F.col("start_time"))
    .filter(F.col("dur_us") > 0)
    .withColumn("time_bin", F.floor(F.col("start_time") / BIN_US).cast("long"))
    .withColumn("w", F.col("dur_us") / float(BIN_US))
)

# Remove partial edge bins and extreme CPI outliers (> p99)
min_bin, max_bin, p99_cpi = usage.agg(
    F.min("time_bin"),
    F.max("time_bin"),
    F.percentile_approx(
        F.when(F.col("cycles_per_instruction") > 0, F.col("cycles_per_instruction")),
        0.99,
    ),
).collect()[0]
print(f"p99 CPI cutoff: {p99_cpi:.3f}")

usage = usage.filter((F.col("time_bin") > min_bin) & (F.col("time_bin") < max_bin))
valid_cpi = (F.col("cycles_per_instruction") > 0) & (F.col("cycles_per_instruction") <= float(p99_cpi))

# 1) Machine-level load vs weighted average CPI
m_load = (
    usage.groupBy("machine_id", "time_bin")
    .agg(
        F.sum("w").alias("n_tasks"),
        F.sum(F.col("cpu_rate") * F.col("w")).alias("cpu_used"),
        (
            F.sum(F.when(valid_cpi, F.col("cycles_per_instruction") * F.col("w")))
            / F.sum(F.when(valid_cpi, F.col("w")))
        ).alias("avg_cpi"),
    )
    .join(F.broadcast(machines), "machine_id")
    .withColumn("cpu_util", F.col("cpu_used") / F.col("cpus"))
    .cache()
)

# 2) Within-task check: compare each task to its own average CPI
w_task = Window.partitionBy("job_id", "task_index")
task_cpi = (
    usage.filter((F.col("dur_us") >= 290_000_000) & valid_cpi)
    .join(m_load.select("machine_id", "time_bin", "cpu_util", "n_tasks"),
          ["machine_id", "time_bin"])
    .withColumn("n_obs", F.count("*").over(w_task))
    .withColumn("cpu_spread", F.max("cpu_util").over(w_task) - F.min("cpu_util").over(w_task))
    .withColumn("mean_cpi", F.avg("cycles_per_instruction").over(w_task))
    .filter((F.col("n_obs") >= 10) & (F.col("cpu_spread") >= 0.20))
    .withColumn("rel_cpi_pct", (F.col("cycles_per_instruction") - F.col("mean_cpi")) / F.col("mean_cpi") * 100)
    .cache()
)

# Save correlations for both levels
m_corr = m_load.agg(
    F.count("*").alias("n_rows"),
    F.round(F.corr("cpu_util", "avg_cpi"), 4).alias("corr_cpu_util"),
    F.round(F.corr("n_tasks", "avg_cpi"), 4).alias("corr_n_tasks"),
).collect()[0].asDict()

t_corr = task_cpi.agg(
    F.count("*").alias("n_rows"),
    F.round(F.corr("cpu_util", "rel_cpi_pct"), 4).alias("corr_cpu_util"),
    F.round(F.corr("n_tasks", "rel_cpi_pct"), 4).alias("corr_n_tasks"),
).collect()[0].asDict()

corrs = pd.DataFrame([
    {"level": "machine", **m_corr, "p99_cpi": round(float(p99_cpi), 3)},
    {"level": "within_task", **t_corr, "p99_cpi": round(float(p99_cpi), 3)},
])
print("\n=== Q11: Correlations ===")
print(corrs.to_string(index=False))
corrs.to_csv("results/q11_correlations.csv", index=False)

# Shared buckets for both plots
tasks_bin = (
    F.when(F.col("n_tasks") < 10, "1) <10")
    .when(F.col("n_tasks") < 25, "2) 10-24")
    .otherwise("3) >=25")
)
cpu_bin = (
    F.when(F.col("cpu_util") < 0.2, "1) [0, 0.2)")
    .when(F.col("cpu_util") < 0.4, "2) [0.2, 0.4)")
    .when(F.col("cpu_util") < 0.6, "3) [0.4, 0.6)")
    .when(F.col("cpu_util") < 0.8, "4) [0.6, 0.8)")
    .when(F.col("cpu_util") < 1.0, "5) [0.8, 1.0)")
    .otherwise("6) >=1.0")
)

for name, col_expr in [("tasks", tasks_bin), ("cpu", cpu_bin)]:
    b_col = f"{name}_bin"
    m_b = m_load.withColumn(b_col, col_expr).groupBy(b_col).agg(
        F.count("*").alias("n_bins"),
        F.round(F.avg("cpu_util"), 3).alias("avg_cpu_util"),
        F.round(F.avg("avg_cpi"), 3).alias("avg_cpi"),
    )
    t_b = task_cpi.withColumn(b_col, col_expr).groupBy(b_col).agg(
        F.count("*").alias("n_task_obs"),
        F.round(F.avg("rel_cpi_pct"), 2).alias("rel_cpi_pct"),
    )
    out = m_b.join(t_b, b_col, "outer").orderBy(b_col)
    print(f"\n=== Q11: Breakdown by {b_col} ===")
    out.show(truncate=False)
    out.toPandas().to_csv(f"results/q11_by_{name}.csv", index=False)

spark.stop()