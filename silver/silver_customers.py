from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("Silver Customers").getOrCreate()

input_path = "/home/gabriel/lakehouse/bronze/customers"
output_path = "/home/gabriel/lakehouse/silver/customers"

df = spark.read.parquet(input_path)

for coluna in df.columns:
    nova_coluna = coluna.replace("customer_", "")
    df = df.withColumnRenamed(coluna, nova_coluna)

df.write.mode("overwrite").parquet(output_path)

spark.stop()