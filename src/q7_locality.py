import os
from pyspark.sql import functions as F, Window
from load_data import get_spark, load_table

os.makedirs("results", exist_ok=True)
spark = get_spark("Q7_Locality")
tasks = load_table(spark, "task_events")

# Keep only the first SCHEDULE event per task to ignore reschedules
w_first = Window.partitionBy("job_id", "task_index").orderBy("time")
first_sched = (
    tasks.filter((F.col("event_type") == 1) & F.col("machine_id").isNotNull())
    .withColumn("rn", F.row_number().over(w_first))
    .filter(F.col("rn") == 1)
    .cache()
)

print("=== Q7: Scheduled tasks ===")
print("Distinct scheduled tasks:", first_sched.count())
print("With different_machines_restriction=1:", first_sched.filter(F.col("different_machines_restriction") == 1).count())

job_loc = (
    first_sched.groupBy("job_id")
    .agg(
        F.count("*").alias("n_tasks"),
        F.countDistinct("machine_id").alias("n_machines"),
        F.max("different_machines_restriction").alias("has_diff_restriction"),
    )
    .withColumn("machine_task_ratio", F.col("n_machines") / F.col("n_tasks"))
    .cache()
)

counts = job_loc.agg(
    F.count("*").alias("total"),
    F.sum((F.col("n_tasks") == 1).cast("int")).alias("single"),
).collect()[0]
total_jobs, single_jobs = counts["total"], counts["single"]
multi = job_loc.filter(F.col("n_tasks") >= 2).cache()
n_multi = total_jobs - single_jobs

print(f"\nTotal jobs: {total_jobs}")
print(f"Single-task jobs (excluded): {single_jobs} ({single_jobs * 100.0 / total_jobs:.2f}%)")
print(f"Multi-task jobs (n_tasks >= 2): {n_multi} ({n_multi * 100.0 / total_jobs:.2f}%)")

is_same = (F.col("n_machines") == 1).cast("int")
is_partial = ((F.col("n_machines") > 1) & (F.col("n_machines") < F.col("n_tasks"))).cast("int")
is_diff = (F.col("n_machines") == F.col("n_tasks")).cast("int")

print("\n=== Q7: Locality breakdown (multi-task jobs) ===")
q7_summary = (
    multi.agg(
        F.sum(is_same).alias("all_same_machine"),
        F.sum(is_partial).alias("partial_spread"),
        F.sum(is_diff).alias("all_diff_machines"),
        F.round(F.avg("machine_task_ratio"), 3).alias("avg_ratio"),
        F.round(F.percentile_approx("machine_task_ratio", 0.5), 3).alias("median_ratio"),
    )
    .withColumn("pct_all_same", F.round(F.col("all_same_machine") * 100.0 / n_multi, 2))
    .withColumn("pct_partial", F.round(F.col("partial_spread") * 100.0 / n_multi, 2))
    .withColumn("pct_all_diff", F.round(F.col("all_diff_machines") * 100.0 / n_multi, 2))
)
q7_summary.show(truncate=False)
q7_summary.toPandas().to_csv("results/q7_locality_summary.csv", index=False)

print("=== Q7: Locality by job size ===")
size_bucket = (
    F.when(F.col("n_tasks") <= 5, "1) 2-5 tasks")
    .when(F.col("n_tasks") <= 20, "2) 6-20 tasks")
    .when(F.col("n_tasks") <= 100, "3) 21-100 tasks")
    .otherwise("4) >100 tasks")
)
q7_by_size = (
    multi.withColumn("size_bucket", size_bucket)
    .groupBy("size_bucket")
    .agg(
        F.count("*").alias("num_jobs"),
        F.round(F.avg("n_tasks"), 1).alias("avg_tasks"),
        F.round(F.avg("n_machines"), 1).alias("avg_machines"),
        F.round(F.avg("machine_task_ratio"), 3).alias("avg_ratio"),
        F.round(F.sum(is_same) * 100.0 / F.count("*"), 2).alias("pct_all_same"),
        F.round(F.sum(is_diff) * 100.0 / F.count("*"), 2).alias("pct_all_diff"),
    )
    .orderBy("size_bucket")
)
q7_by_size.show(truncate=False)
q7_by_size.toPandas().to_csv("results/q7_locality_by_size.csv", index=False)

print("=== Q7: Effect of different_machines_restriction ===")
q7_restr = (
    multi.groupBy("has_diff_restriction")
    .agg(
        F.count("*").alias("num_jobs"),
        F.round(F.avg("machine_task_ratio"), 3).alias("avg_ratio"),
        F.round(F.sum(is_diff) * 100.0 / F.count("*"), 2).alias("pct_all_diff"),
    )
    .orderBy("has_diff_restriction")
)
q7_restr.show()
q7_restr.toPandas().to_csv("results/q7_locality_restriction.csv", index=False)

spark.stop()