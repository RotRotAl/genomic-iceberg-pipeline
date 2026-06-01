from datetime import datetime

from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

basic_dag = DAG(
    dag_id="basic-spark-dag",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
)

spark_job = SparkSubmitOperator(
    task_id="spark_job",
    conn_id="spark",
    name="spark",
    application="/opt/spark/main.py",
    dag=basic_dag,
    conf={

    },
)
