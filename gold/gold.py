from pyspark.sql import SparkSession
from pyspark.sql.functions import countDistinct, sum, round

spark = SparkSession.builder.appName("Gold Vendas por Localidade").getOrCreate()

customers = spark.read.parquet("/home/gabriel/lakehouse/silver/customers")
orders = spark.read.parquet("/home/gabriel/lakehouse/silver/orders")
order_item = spark.read.parquet("/home/gabriel/lakehouse/silver/order_item")

output_path = "/home/gabriel/lakehouse/gold/vendas_por_localidade"



customers_orders = customers.join(
    orders,
    customers.id == orders.customer_id,
    "inner"
).select(
    customers.city,
    customers.state,
    orders.id.alias("id_pedido")
)

vendas_completas = customers_orders.join(
    order_item,
    customers_orders.id_pedido == order_item.order_id,
    "inner"
).select(
    customers_orders.city,
    customers_orders.state,
    customers_orders.id_pedido,
    order_item.subtotal
)

df_gold = vendas_completas.groupBy(
    "city",
    "state"
).agg(
    countDistinct("id_pedido").alias("quantidade_pedidos"),
    round(sum(order_item.subtotal), 2).alias("valor_total_pedidos")
)

df_gold.write.mode("overwrite").parquet(output_path)

spark.stop()