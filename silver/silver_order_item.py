from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("Silver Order Item").getOrCreate()

input_path = "/home/gabriel/lakehouse/bronze/order_item"
output_path = "/home/gabriel/lakehouse/silver/order_item"

df = spark.read.parquet(input_path)

for coluna in df.columns:
    nova_coluna = coluna.replace("order_item_", "")
    df = df.withColumnRenamed(coluna, nova_coluna)

df.write.mode("overwrite").parquet(output_path)

spark.stop()







