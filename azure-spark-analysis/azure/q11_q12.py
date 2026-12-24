import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from load_data import get_spark, load_vm_table

SPLIT = 15 * 24 * 3600  # middle of the 30-day trace, in seconds

spark = get_spark("AzureV1_Q11_Q12")
vms = (
    load_vm_table(spark)
    .withColumn("core_h", F.col("vm_core_count") * (F.col("timestamp_vm_deleted") - F.col("timestamp_vm_created")) / 3600)
    .withColumn("wasted_core_h", F.col("core_h") * (1 - F.col("avg_cpu") / 100))
    .cache()
)

# --- Q11: can the past predict the CPU use of a new VM? ---
# Learn only from VMs that ended before the split, so no information from the future is used.
past = vms.filter(F.col("timestamp_vm_deleted") <= SPLIT)
new = vms.filter(F.col("timestamp_vm_created") > SPLIT)
global_mean = past.agg(F.avg("avg_cpu")).first()[0]

rows = []
for label, keys in [
    ("Same guess for all", []),
    ("VM size", ["vm_core_count", "vm_memory_gb"]),
    ("Customer", ["subscription_id"]),
    ("Customer + size", ["subscription_id", "vm_core_count", "vm_memory_gb"]),
]:
    if keys:
        guess = past.groupBy(*keys).agg(F.avg("avg_cpu").alias("guess"))
        test = new.join(F.broadcast(guess), keys, "left")
    else:
        test = new.withColumn("guess", F.lit(global_mean))
    # Groups never seen in the past get the general average.
    error = F.abs(F.coalesce("guess", F.lit(global_mean)) - F.col("avg_cpu"))
    r = test.agg(
        F.count("*").alias("n_new_vms"),
        (F.avg(F.col("guess").isNotNull().cast("int")) * 100).alias("pct_group_seen_before"),
        F.avg(error).alias("mean_error_points"),
        (F.avg((error <= 10).cast("int")) * 100).alias("pct_within_10_points"),
    ).first()
    rows.append({"guess_based_on": label, **r.asDict()})
q11 = pd.DataFrame(rows).round(2)
q11.to_csv("azure_results/q11_prediction_test.csv", index=False)
print("Past VMs:", past.count(), "\n", q11.to_string(index=False))

# --- Q12: which customers waste the most reserved CPU? ---
# Rank the customers by reserved core-hours, then compare groups of customers.
customers = vms.groupBy("subscription_id").agg(
    F.count("*").alias("n_vms"), F.sum("core_h").alias("core_h"), F.sum("wasted_core_h").alias("wasted_core_h"),
)
n_customers = customers.count()
total = customers.agg(F.sum("core_h").alias("core_h"), F.sum("wasted_core_h").alias("wasted")).first()
rank_pct = F.row_number().over(Window.orderBy(F.desc("core_h"), "subscription_id")) * 100 / n_customers
q12 = (
    customers.withColumn("rank_pct", rank_pct)
    .withColumn("customer_group", F.when(F.col("rank_pct") <= 1, "1) Top 1%")
                .when(F.col("rank_pct") <= 10, "2) Next 9%").otherwise("3) Other 90%"))
    .groupBy("customer_group")
    .agg(
        F.count("*").alias("n_customers"),
        (F.sum("core_h") * 100 / total["core_h"]).alias("pct_reserved"),
        (F.sum("wasted_core_h") * 100 / total["wasted"]).alias("pct_wasted"),
        ((1 - F.sum("wasted_core_h") / F.sum("core_h")) * 100).alias("cpu_used_pct"),
    )
    .orderBy("customer_group").toPandas().round(2)
)
q12.to_csv("azure_results/q12_waste_by_customer_group.csv", index=False)
print(q12.to_string(index=False))

# Two single numbers: the waste of the 10% biggest wasters, and the customers using under 5% of their CPU.
waste_rank = F.row_number().over(Window.orderBy(F.desc("wasted_core_h"), "subscription_id"))
q12_summary = customers.withColumn("r", waste_rank).agg(
    (F.sum(F.when(F.col("r") <= round(n_customers * 0.10), F.col("wasted_core_h"))) * 100 / total["wasted"]).alias("top10_pct_of_waste"),
    # Customers with zero core-hours have no ratio, so avg() ignores them.
    (F.avg((F.col("wasted_core_h") / F.nullif("core_h", F.lit(0)) > 0.95).cast("int")) * 100).alias("pct_customers_using_under_5_pct"),
).toPandas().round(2)
q12_summary.to_csv("azure_results/q12_waste_summary.csv", index=False)
print(q12_summary.to_string(index=False))

spark.stop()
