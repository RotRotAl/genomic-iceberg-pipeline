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
    conf={
        "spark.driver.extraClassPath": "/opt/spark/jars/hadoop-aws-3.5.0.jar:/opt/spark/jars/analyticsaccelerator-s3-1.3.1.jar:/opt/spark/jars/bundle-2.46.5.jar",
        "spark.executor.extraClassPath": "/opt/spark/jars/hadoop-aws-3.5.0.jar:/opt/spark/jars/analyticsaccelerator-s3-1.3.1.jar:/opt/spark/jars/bundle-2.46.5.jar",
    },
    dag=basic_dag,
)
