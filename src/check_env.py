from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("CheckEnv")
    .master("local[*]")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

print("=== schema.csv ===")
schema_df = spark.read.csv("data/schema.csv", header=True)
schema_df.show(20, truncate=False)

for table in ["machine_events", "job_events", "task_events", "task_usage"]:
    df = spark.read.csv(f"data/{table}/*.csv.gz", header=False)
    print(f"{table}: {len(df.columns)} colonnes | {df.count()} lignes")

spark.stop()