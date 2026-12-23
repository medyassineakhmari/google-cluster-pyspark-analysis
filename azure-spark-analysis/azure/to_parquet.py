from load_data import get_spark, load_cpu_readings

spark = get_spark("AzureV1_ToParquet")
load_cpu_readings(spark).write.mode("overwrite").parquet("azure_data/vm_cpu_parquet")
spark.stop()
