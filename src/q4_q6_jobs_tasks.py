import os
import pandas as pd
from pyspark.sql import functions as F, Window
from load_data import get_spark, load_table

os.makedirs("results", exist_ok=True)
spark = get_spark("Q4_Q6_Jobs_Tasks")

jobs = load_table(spark, "job_events").cache()
tasks = load_table(spark, "task_events").cache()

def flag(code):
    return F.when(F.col("event_type") == code, 1).otherwise(0)

# Time window & event_type checks (0=SUBMIT, 1=SCHED, 2=EVICT, 3=FAIL, 4=FINISH, 5=KILL, 6=LOST, 7/8=UPD)
print("=== Time windows & event_type counts (parts 90-99) ===")
for name, df in [("job_events", jobs), ("task_events", tasks)]:
    r = df.agg(F.count("*").alias("n"), F.min("time").alias("t0"), F.max("time").alias("t1")).collect()[0]
    d0, d1 = r["t0"] / 1e6 / 86400, r["t1"] / 1e6 / 86400
    print(f"{name}: {r['n']} rows | day {d0:.3f} -> {d1:.3f} ({(d1 - d0) * 24:.2f} h)")
    df.groupBy("event_type").count().orderBy("event_type").show()

print("=== scheduling_class checks ===")
for name, df, keys in [("jobs", jobs, ["job_id"]), ("tasks", tasks, ["job_id", "task_index"])]:
    n_null = df.filter(F.col("scheduling_class").isNull()).count()
    n_chg = df.groupBy(*keys).agg(F.countDistinct("scheduling_class").alias("n")).filter(F.col("n") > 1).count()
    print(f"{name}: null={n_null} | changed={n_chg}")

# Q4: Distribution of jobs and tasks per scheduling class
job_summary = jobs.groupBy("job_id").agg(
    F.max("scheduling_class").alias("scheduling_class"),
    F.max(flag(2)).alias("ever_evicted"),
    F.max(flag(5)).alias("ever_killed"),
    F.max(flag(3)).alias("ever_failed"),
    F.max(flag(4)).alias("ever_finished"),
    F.max(flag(6)).alias("ever_lost"),
).cache()

task_summary = tasks.groupBy("job_id", "task_index").agg(
    F.max("scheduling_class").alias("scheduling_class"),
    F.max("priority").alias("max_priority"),
    F.sum(flag(1)).alias("n_sched"),
    F.sum(flag(2)).alias("n_evict"),
    F.max(flag(2)).alias("ever_evicted"),
    F.max(flag(5)).alias("ever_killed"),
    F.max(flag(3)).alias("ever_failed"),
    F.max(flag(4)).alias("ever_finished"),
    F.max(flag(6)).alias("ever_lost"),
).cache()

total_jobs = job_summary.count()
total_tasks = task_summary.count()
print(f"\n=== Q4: Distinct jobs={total_jobs} | tasks={total_tasks} ===")

j_sc = job_summary.groupBy("scheduling_class").count().withColumnRenamed("count", "n_jobs")
t_sc = task_summary.groupBy("scheduling_class").count().withColumnRenamed("count", "n_tasks")
q4 = (
    j_sc.join(t_sc, "scheduling_class", "outer").fillna(0)
    .withColumn("job_pct", F.round(F.col("n_jobs") * 100.0 / total_jobs, 2))
    .withColumn("task_pct", F.round(F.col("n_tasks") * 100.0 / total_tasks, 2))
    .orderBy("scheduling_class")
)
q4.show()
q4.toPandas().to_csv("results/q4_sched_class.csv", index=False)

# Q5: Jobs and tasks killed/evicted (at least once + last observed event)
ever_rows = []
for name, df, total in [("jobs", job_summary, total_jobs), ("tasks", task_summary, total_tasks)]:
    s = df.agg(
        F.sum("ever_evicted").alias("evicted"),
        F.sum("ever_killed").alias("killed"),
        F.sum(F.when((F.col("ever_evicted") == 1) | (F.col("ever_killed") == 1), 1).otherwise(0)).alias("evicted_or_killed"),
        F.sum("ever_failed").alias("failed"),
        F.sum("ever_finished").alias("finished"),
        F.sum("ever_lost").alias("lost"),
    ).collect()[0]
    print(f"\n=== Q5: {name} (at least once in sample) ===")
    for k in ["evicted", "killed", "evicted_or_killed", "failed", "finished", "lost"]:
        pct = s[k] * 100.0 / total
        print(f"  {k:18s}: {s[k]:7d} ({pct:.2f}%)")
        ever_rows.append({"entity": name, "outcome": k, "count": s[k], "pct": round(pct, 2)})

pd.DataFrame(ever_rows).to_csv("results/q5_ever_outcomes.csv", index=False)

for name, df, keys, total in [("jobs", jobs, ["job_id"], total_jobs), ("tasks", tasks, ["job_id", "task_index"], total_tasks)]:
    w = Window.partitionBy(*keys).orderBy(F.col("time").desc(), F.col("event_type").desc())
    last_ev = (
        df.withColumn("rn", F.row_number().over(w))
        .filter(F.col("rn") == 1)
        .groupBy("event_type").count()
        .withColumn("pct", F.round(F.col("count") * 100.0 / total, 2))
        .orderBy("event_type")
    )
    print(f"\n=== Q5: Last observed event ({name}) ===")
    last_ev.show()
    last_ev.toPandas().to_csv(f"results/q5_{name}_last_event.csv", index=False)

# Q6: Eviction probability by scheduling class (includes pct_finished)
print("=== Q6: Task eviction probability by scheduling class ===")
q6 = (
    task_summary.groupBy("scheduling_class")
    .agg(
        F.count("*").alias("total_tasks"),
        F.sum("ever_evicted").alias("evicted_tasks"),
        F.sum("n_evict").alias("total_evict_events"),
        F.sum("n_sched").alias("total_sched_events"),
        F.round(F.avg("max_priority"), 2).alias("avg_priority"),
        F.round(F.sum("ever_finished") * 100.0 / F.count("*"), 2).alias("pct_finished"),
    )
    .withColumn("evict_prob_pct", F.round(F.col("evicted_tasks") * 100.0 / F.col("total_tasks"), 2))
    .withColumn("evicts_per_task", F.round(F.col("total_evict_events") / F.col("total_tasks"), 3))
    .withColumn(
        "evicts_per_sched_pct",
        F.when(F.col("total_sched_events") > 0, F.round(F.col("total_evict_events") * 100.0 / F.col("total_sched_events"), 2)),
    )
    .orderBy("scheduling_class")
)
q6.show(truncate=False)
q6.toPandas().to_csv("results/q6_evict_class.csv", index=False)

print("=== Q6 extra: Eviction rate by priority ===")
q6_prio = (
    task_summary.groupBy("max_priority")
    .agg(
        F.count("*").alias("total_tasks"),
        F.sum("ever_evicted").alias("evicted_tasks"),
        F.round(F.sum("ever_evicted") * 100.0 / F.count("*"), 2).alias("evict_prob_pct"),
    )
    .orderBy("max_priority")
)
q6_prio.show()
q6_prio.toPandas().to_csv("results/q6_evict_priority.csv", index=False)

print("=== Q6 extra: Top 15 jobs in class 3 by evicted tasks ===")
q6_c3 = (
    task_summary.filter(F.col("scheduling_class") == 3)
    .groupBy("job_id", "max_priority")
    .agg(
        F.count("*").alias("total_tasks"),
        F.sum("ever_evicted").alias("evicted_tasks"),
        F.sum("n_evict").alias("evict_events"),
        F.round(F.sum("ever_finished") * 100.0 / F.count("*"), 2).alias("pct_finished"),
    )
    .orderBy(F.desc("evicted_tasks"))
    .limit(15)
)
q6_c3.show()
q6_c3.toPandas().to_csv("results/q6_class3_top_jobs.csv", index=False)

spark.stop()