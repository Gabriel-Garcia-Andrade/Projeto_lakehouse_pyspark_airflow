from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("Bronze Customers").getOrCreate()

input_path = "/home/gabriel/lakehouse/landing/customers.json"
output_path = "/home/gabriel/lakehouse/bronze/customers"

df = spark.read.json(input_path)

df.write.mode("overwrite").parquet(output_path)

spark.stop()
