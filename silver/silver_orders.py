from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("Silver Orders").getOrCreate()

input_path = "/home/gabriel/lakehouse/bronze/orders"
output_path = "/home/gabriel/lakehouse/silver/orders"

df = spark.read.parquet(input_path)

for coluna in df.columns:
    nova_coluna = coluna.replace("order_", "")
    df = df.withColumnRenamed(coluna, nova_coluna)

df.write.mode("overwrite").parquet(output_path)

spark.stop()