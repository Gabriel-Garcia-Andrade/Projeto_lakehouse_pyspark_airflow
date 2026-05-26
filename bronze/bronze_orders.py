from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("Bronze Orders").getOrCreate()

input_path = "/home/gabriel/lakehouse//landing/orders.json"
output_path = "/home/gabriel/lakehouse/bronze/orders"

df = spark.read.json(input_path)

df.write.mode("overwrite").parquet(output_path)

spark.stop()

