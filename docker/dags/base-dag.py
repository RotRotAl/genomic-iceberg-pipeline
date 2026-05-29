import datetime

from airflow.sdk import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

basic_dag = DAG(
     dag_id="basic-spark-dag",
     start_date=datetime.datetime(2021, 1, 1),
     schedule="@daily",
 )

spark_job = SparkSubmitOperator(
    task_id="spark_job",
    conn_id="spark",
    application="local:///opt/spark/main.py",
    dag=basic_dag,
)
