import time
from pyspark.sql import functions as F
from load_data import get_spark, load_table

spark = get_spark("Ext2_DF_vs_RDD")

# 1) DataFrame API (Q6: eviction rate by scheduling class)
t0 = time.time()
tasks_df = load_table(spark, "task_events").select(
    "job_id", "task_index", "scheduling_class", "event_type"
)

res_df = (
    tasks_df.groupBy("job_id", "task_index")
    .agg(
        F.max("scheduling_class").alias("scheduling_class"),
        F.max((F.col("event_type") == 2).cast("int")).alias("ever_evicted"),
        F.sum((F.col("event_type") == 2).cast("int")).alias("n_evict"),
    )
    .groupBy("scheduling_class")
    .agg(
        F.count("*").alias("total_tasks"),
        F.sum("ever_evicted").alias("evicted_tasks"),
        F.sum("n_evict").alias("n_evict"),
    )
    .withColumn("evict_pct", F.round(F.col("evicted_tasks") * 100.0 / F.col("total_tasks"), 2))
    .orderBy("scheduling_class")
    .collect()
)
t_df = time.time() - t0

# 2) RDD API (same calculation)
def merge_task(a, b):
    return (max(a[0], b[0]), max(a[1], b[1]), a[2] + b[2])

def merge_class(a, b):
    return (a[0] + b[0], a[1] + b[1], a[2] + b[2])

t1 = time.time()
tasks_rdd = load_table(spark, "task_events").select(
    "job_id", "task_index", "scheduling_class", "event_type"
).rdd

res_rdd = (
    tasks_rdd.map(lambda r: ((r[0], r[1]), (r[2], 1 if r[3] == 2 else 0, 1 if r[3] == 2 else 0)))
    .reduceByKey(merge_task)
    .map(lambda kv: (kv[1][0], (1, kv[1][1], kv[1][2])))
    .reduceByKey(merge_class)
    .sortByKey()
    .collect()
)
t_rdd = time.time() - t1

print("=== DataFrame ===")
for r in res_df:
    print(f"class {r['scheduling_class']}: tasks={r['total_tasks']} | evicted={r['evicted_tasks']} | events={r['n_evict']} | pct={r['evict_pct']}%")

print("\n=== RDD ===")
for sc, (tot, ev, nev) in res_rdd:
    print(f"class {sc}: tasks={tot} | evicted={ev} | events={nev} | pct={ev * 100.0 / tot:.2f}%")

print(f"\nDataFrame: {t_df:.2f} s | RDD: {t_rdd:.2f} s | Speedup (RDD/DF): {t_rdd / t_df:.2f}x")
spark.stop()