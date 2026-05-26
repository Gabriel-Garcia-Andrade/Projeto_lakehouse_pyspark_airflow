from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("Bronze Order Item").getOrCreate()

input_path = "/home/gabriel/lakehouse//landing/order_item.json"
output_path = "/home/gabriel/lakehouse/bronze/order_item"

df = spark.read.json(input_path)

df.write.mode("overwrite").parquet(output_path)

spark.stop()