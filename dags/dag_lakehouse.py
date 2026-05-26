from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime 

default_args = {
    "owner": "gabriel",
    "start_date": datetime(2026, 5, 20),
}

with DAG(
    dag_id = "dag_lakehouse",
    default_args = default_args,
    schedule = None,
    catchup = False,
    description = "DAG para executar as camadas Bronze, Silver e Gold do Lakehouse",
) as dag:
    
    #bronze
    bronze_customers = BashOperator(
        task_id = "bronze_customers",
        bash_command = "spark-submit /home/gabriel/projeto_lakehouse/bronze/bronze_customers.py"
    )

    bronze_orders = BashOperator(
        task_id = "bronze_orders",
        bash_command = "spark-submit /home/gabriel/projeto_lakehouse/bronze/bronze_orders.py"
    )

    bronze_order_item = BashOperator(
        task_id = "bronze_order_item",
        bash_command = "spark-submit /home/gabriel/projeto_lakehouse/bronze/bronze_order_item.py"
    )

    #silver
    silver_customers = BashOperator(
        task_id = "silver_customers",
        bash_command = "spark-submit /home/gabriel/projeto_lakehouse/silver/silver_customers.py"
    )

    silver_orders = BashOperator(
        task_id = "silver_orders",
        bash_command = "spark-submit /home/gabriel/projeto_lakehouse/silver/silver_orders.py"
    )

    silver_order_item = BashOperator(
        task_id = "silver_order_item",
        bash_command = "spark-submit /home/gabriel/projeto_lakehouse/silver/silver_order_item.py"
    )

    #gold
    gold = BashOperator(
        task_id = "gold_vendas_por_localidade",
        bash_command = "spark-submit /home/gabriel/projeto_lakehouse/gold/gold.py"
    )

    bronze_customers >> silver_customers
    bronze_orders >> silver_orders
    bronze_order_item >> silver_order_item

    [silver_customers, silver_orders, silver_order_item] >> gold