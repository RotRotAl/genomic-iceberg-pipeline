from airflow.utils.dates import days_ago

from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

basic_dag = DAG(
    dag_id="basic-spark-dag",
    schedule=None,
    start_date=days_ago(1),
    catchup=False,
)

spark_job = SparkSubmitOperator(
    task_id="spark_job",
    conn_id="spark",
    name="spark",
    application="/opt/spark/main.py",
    dag=basic_dag,
)
