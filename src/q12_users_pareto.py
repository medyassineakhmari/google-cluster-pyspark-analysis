import os
import pandas as pd
from pyspark.sql import functions as F
from load_data import get_spark, load_table

os.makedirs("results", exist_ok=True)
spark = get_spark("Q12_Users_Pareto")

tasks = load_table(spark, "task_events").select(
    "job_id", "task_index", "user", "event_type", "cpu_request", "memory_request"
)
usage = load_table(spark, "task_usage").select(
    "start_time", "end_time", "job_id", "task_index", "cpu_rate", "canonical_memory_usage"
)

user_events = tasks.groupBy("user").agg(
    F.countDistinct("job_id").alias("n_jobs"),
    F.countDistinct(F.struct("job_id", "task_index")).alias("n_tasks"),
    F.sum((F.col("event_type") == 2).cast("int")).alias("n_evicts"),
    F.sum((F.col("event_type") == 5).cast("int")).alias("n_kills"),
)

# Requests from SCHEDULE events joined with actual usage (parts 90-99)
req = (
    tasks.filter(F.col("event_type") == 1)
    .dropna(subset=["cpu_request", "memory_request"])
    .groupBy("job_id", "task_index")
    .agg(
        F.max("user").alias("user"),
        F.avg("cpu_request").alias("cpu_req"),
        F.avg("memory_request").alias("mem_req"),
    )
)

user_waste = (
    usage.withColumn("dur_h", (F.col("end_time") - F.col("start_time")) / 3600e6)
    .filter(F.col("dur_h") > 0)
    .dropna(subset=["cpu_rate", "canonical_memory_usage"])
    .join(req, ["job_id", "task_index"])
    .groupBy("user")
    .agg(
        F.sum(F.col("cpu_req") * F.col("dur_h")).alias("cpu_req_h"),
        F.sum(F.col("cpu_rate") * F.col("dur_h")).alias("cpu_used_h"),
        F.sum(F.greatest(F.col("cpu_req") - F.col("cpu_rate"), F.lit(0.0)) * F.col("dur_h")).alias("cpu_waste_h"),
        F.sum(F.greatest(F.col("mem_req") - F.col("canonical_memory_usage"), F.lit(0.0)) * F.col("dur_h")).alias("mem_waste_h"),
    )
)

users_pd = user_events.join(user_waste, "user", "left").fillna(0).toPandas()
users_pd.to_csv("results/q12_users.csv", index=False)

n_users = len(users_pd)
top10 = max(1, round(n_users * 0.10))
print("Distinct users:", n_users)

summary = []
for col in ["n_jobs", "n_tasks", "n_evicts", "n_kills", "cpu_waste_h", "mem_waste_h"]:
    total = float(users_pd[col].sum())
    top_sum = float(users_pd[col].nlargest(top10).sum())
    pct = top_sum * 100 / total
    print(f"{col:12s}: total={total:.1f} | top10% ({top10}u)={pct:.1f}%")
    summary.append({"metric": col, "total": round(total, 1), "top10_users": top10, "top10_pct": round(pct, 1)})
pd.DataFrame(summary).to_csv("results/q12_summary.csv", index=False)

for col, label in [("n_tasks", "tasks"), ("cpu_waste_h", "CPU waste")]:
    print(f"\nTop 10 by {label}:")
    print(users_pd.sort_values(col, ascending=False).head(10).to_string(index=False))

spark.stop()