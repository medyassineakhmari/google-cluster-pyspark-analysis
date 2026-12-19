import os
import pandas as pd
from pyspark.sql import functions as F, Window
from load_data import get_spark, load_table

os.makedirs("results", exist_ok=True)
spark = get_spark("Q1_Q3_Machines")
machines = load_table(spark, "machine_events").cache()

# Quick sanity checks
print("Rows:", machines.count(), "| Distinct machines:", machines.select("machine_id").distinct().count())
print("Event types (0=ADD, 1=REMOVE, 2=UPDATE):")
machines.groupBy("event_type").count().orderBy("event_type").show()

min_time, max_time = machines.agg(F.min("time"), F.max("time")).collect()[0]
print(f"Time range (us): [{min_time}, {max_time}] ({max_time / 1e6 / 86400:.3f} days)")

print("Rows with null CPU or memory:")
machines.filter(F.col("cpus").isNull() | F.col("memory").isNull()).groupBy("event_type").count().show()

cpu_changes = (
    machines.filter(F.col("cpus").isNotNull())
    .groupBy("machine_id").agg(F.countDistinct("cpus").alias("n"))
    .filter(F.col("n") > 1).count()
)
print("Machines that changed CPU:", cpu_changes)

# Q1: Distribution of machines by CPU capacity
machine_cpu = (
    machines.filter(F.col("cpus").isNotNull())
    .select("machine_id", "cpus", "memory", "platform_id")
    .dropDuplicates(["machine_id"])
)
total_machines = machine_cpu.count()
print("\n=== Q1: Machines with known CPU:", total_machines, "===")

(
    machine_cpu.groupBy("cpus").count()
    .withColumn("percentage", F.round(F.col("count") * 100.0 / total_machines, 2))
    .orderBy("cpus").show()
)

q1_detail = (
    machine_cpu.groupBy("cpus", "memory", "platform_id")
    .count().orderBy(F.desc("count"))
)
q1_detail.show(truncate=False)
q1_detail.toPandas().to_csv("results/q1_machines.csv", index=False)

# Q2: Percentage of CPU power lost due to maintenance (REMOVE -> ADD)
print("=== Q2: Maintenance power loss ===")
events_ar = (
    machines.filter(F.col("event_type").isin(0, 1))
    .select("time", "machine_id", "event_type")
    .join(machine_cpu.select("machine_id", "cpus"), "machine_id", "left")
)

same_ts = events_ar.groupBy("machine_id", "time").count().filter(F.col("count") > 1).count()
first_seen = events_ar.groupBy("machine_id", "cpus").agg(F.min("time").alias("first_time"))
added_late = first_seen.filter(F.col("first_time") > 0).count()
print("Same-timestamp ADD/REMOVE pairs:", same_ts, "| First event after t=0:", added_late)

w = Window.partitionBy("machine_id").orderBy("time", "event_type")
transitions = (
    events_ar
    .withColumn("next_event", F.lead("event_type").over(w))
    .withColumn("next_time", F.lead("time").over(w))
)
transitions.groupBy("event_type", "next_event").count().orderBy("event_type", "next_event").show()

maint = (
    transitions.filter((F.col("event_type") == 1) & (F.col("next_event") == 0))
    .withColumn("downtime", F.col("next_time") - F.col("time"))
    .withColumn("lost_cpu_time", F.col("cpus") * F.col("downtime"))
)

lost = maint.agg(
    F.count("*").alias("n_maint"),
    F.countDistinct("machine_id").alias("n_machines"),
    F.sum("lost_cpu_time").alias("lost_cpu"),
).collect()[0]

unclosed = (
    transitions.filter((F.col("event_type") == 1) & F.col("next_event").isNull())
    .agg(F.count("*").alias("n"), F.sum(F.col("cpus") * (max_time - F.col("time"))).alias("cpu_t"))
    .collect()[0]
)

total_cpu = machine_cpu.agg(F.sum("cpus")).collect()[0][0]
total_cpu_full = total_cpu * max_time
total_cpu_active = first_seen.agg(F.sum(F.col("cpus") * (max_time - F.col("first_time")))).collect()[0][0]

print(f"Maintenance intervals: {lost['n_maint']} | Affected machines: {lost['n_machines']} | Unclosed REMOVE: {unclosed['n']}")
print(f"Lost CPU power (full trace):      {lost['lost_cpu'] * 100.0 / total_cpu_full:.4f}%")
print(f"Lost CPU power (since first ADD): {lost['lost_cpu'] * 100.0 / total_cpu_active:.4f}%")
print(f"If unclosed REMOVE included:      {(lost['lost_cpu'] + unclosed['cpu_t']) * 100.0 / total_cpu_full:.4f}%")

# Save daily % of CPU power lost for the Q2 plot
day_us = 86400 * 10**6
maint_pd = maint.select("time", "next_time", "cpus").toPandas()
daily = []
for d in range(int(max_time // day_us) + 1):
    d0, d1 = d * day_us, min((d + 1) * day_us, max_time)
    if d1 <= d0:
        continue
    overlap = (maint_pd["next_time"].clip(upper=d1) - maint_pd["time"].clip(lower=d0)).clip(lower=0)
    daily.append({"day": d, "pct_power_lost": (overlap * maint_pd["cpus"]).sum() * 100.0 / (total_cpu * (d1 - d0))})
pd.DataFrame(daily).to_csv("results/q2_power_loss.csv", index=False)

# Q3: Maintenance rate by CPU class
print("\n=== Q3: Maintenance rate by CPU class ===")
class_totals = first_seen.groupBy("cpus").agg(
    F.count("*").alias("total_machines"),
    F.sum(F.col("cpus") * (max_time - F.col("first_time"))).alias("cpu_time_active"),
    (F.sum("cpus") * max_time).alias("cpu_time_full"),
)
class_maint = maint.groupBy("cpus").agg(
    F.count("*").alias("num_maint"),
    F.countDistinct("machine_id").alias("machines_with_maint"),
    F.sum("lost_cpu_time").alias("lost_cpu_time"),
    F.avg("downtime").alias("avg_downtime_us"),
)

q3 = (
    class_totals.join(class_maint, "cpus", "left")
    .withColumn("pct_machines_affected", F.round(F.col("machines_with_maint") * 100.0 / F.col("total_machines"), 2))
    .withColumn("maint_per_machine", F.round(F.col("num_maint") / F.col("total_machines"), 3))
    .withColumn("avg_downtime_hours", F.round(F.col("avg_downtime_us") / 3.6e9, 2))
    .withColumn("pct_cpu_lost_full", F.round(F.col("lost_cpu_time") * 100.0 / F.col("cpu_time_full"), 3))
    .withColumn("pct_cpu_lost_active", F.round(F.col("lost_cpu_time") * 100.0 / F.col("cpu_time_active"), 3))
    .select(
        "cpus", "total_machines", "machines_with_maint", "pct_machines_affected",
        "num_maint", "maint_per_machine", "avg_downtime_hours",
        "pct_cpu_lost_full", "pct_cpu_lost_active",
    )
    .orderBy("cpus")
)
q3.show(truncate=False)
q3.toPandas().to_csv("results/q3_maint_class.csv", index=False)

spark.stop()