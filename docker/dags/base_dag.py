from datetime import timedelta

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.utils.dates import days_ago

basic_dag = DAG(
    dag_id="basic-spark-dag",
    schedule=None,
    start_date=days_ago(1),
    catchup=False,
)

with basic_dag:
    bronze_job = DockerOperator(
        task_id="bronze_job",
        image="genomic-spark:local",
        entrypoint=["/opt/spark/bin/spark-submit"],
        command=[
            "--master",
            "spark://spark-master:7077",
            "--deploy-mode",
            "client",
            "--driver-memory",
            "768m",
            "--conf",
            "spark.driver.memoryOverhead=384m",
            "--conf",
            "spark.driver.maxResultSize=512m",
            "--executor-memory",
            "512m",
            "--conf",
            "spark.executor.instances=1",
            "--conf",
            "spark.executor.cores=1",
            "--jars",
            "/opt/spark/jars/hadoop-aws-3.5.0.jar,/opt/spark/jars/analyticsaccelerator-s3-1.3.1.jar,/opt/spark/jars/bundle-2.46.5.jar,/opt/spark/jars/iceberg-spark.jar,/opt/spark/jars/iceberg-aws-bundle-1.11.0.jar",
            "/opt/spark/bronze.py",
        ],
        docker_url="unix://var/run/docker.sock",
        network_mode="genomic-net",
        mem_limit="1536m",
        auto_remove="success",
        mount_tmp_dir=False,
        environment={
            "AWS_REGION": "us-east-1",
            "AWS_DEFAULT_REGION": "us-east-1",
            "AWS_ACCESS_KEY_ID": "minio",
            "AWS_SECRET_ACCESS_KEY": "minio123",
        },
        execution_timeout=timedelta(hours=2),
    )
    silver_job = DockerOperator(
            task_id="silver_job",
            image="genomic-spark:local",
            entrypoint=["/opt/spark/bin/spark-submit"],
            command=[
                "--master",
                "spark://spark-master:7077",
                "--deploy-mode",
                "client",
                "--driver-memory",
                "768m",
                "--conf",
                "spark.driver.memoryOverhead=384m",
                "--conf",
                "spark.driver.maxResultSize=512m",
                "--executor-memory",
                "512m",
                "--conf",
                "spark.executor.instances=1",
                "--conf",
                "spark.executor.cores=1",
                "--jars",
                "/opt/spark/jars/hadoop-aws-3.5.0.jar,/opt/spark/jars/analyticsaccelerator-s3-1.3.1.jar,/opt/spark/jars/bundle-2.46.5.jar,/opt/spark/jars/iceberg-spark.jar,/opt/spark/jars/iceberg-aws-bundle-1.11.0.jar",
                "/opt/spark/silver.py",
            ],
            docker_url="unix://var/run/docker.sock",
            network_mode="genomic-net",
            mem_limit="1536m",
            auto_remove="success",
            mount_tmp_dir=False,
            environment={
                "AWS_REGION": "us-east-1",
                "AWS_DEFAULT_REGION": "us-east-1",
                "AWS_ACCESS_KEY_ID": "minio",
                "AWS_SECRET_ACCESS_KEY": "minio123",
            },
            execution_timeout=timedelta(hours=2),
        )

bronze_job >> silver_job    
    
