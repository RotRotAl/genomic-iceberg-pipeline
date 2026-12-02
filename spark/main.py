from pyspark.sql import DataFrame, SparkSession
from vcf_io.vcf_read import read_vcf
from vcf_io.vcf_write import vcf_write


def get_spark_session() -> SparkSession:
    return (
        SparkSession.builder.config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config(
            "spark.jars",
            "/opt/spark/jars/hadoop-aws-3.5.0.jar,/opt/spark/jars/bundle-2.46.5.jar,/opt/spark/jars/analyticsaccelerator-s3-1.3.1.jar,/opt/spark/jars/iceberg-spark.jar,/opt/spark/jars/iceberg-aws-bundle-1.11.0.jar",
        )
        .config("spark.hadoop.fs.s3a.access.key", "minio")
        .config("spark.hadoop.fs.s3a.secret.key", "minio123")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.iceberg.catalog-impl", "org.apache.iceberg.rest.RESTCatalog")
        .config("spark.sql.catalog.iceberg.uri", "http://iceberg-rest-catalog:8181")
        .config("spark.sql.catalog.iceberg.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.iceberg.warehouse", "s3a://genomics-data")
        .config("spark.sql.catalog.iceberg.s3.endpoint", "http://minio:9000")
        .config("spark.sql.catalog.iceberg.s3.region", "us-east-1")
        .config("spark.sql.catalog.iceberg.s3.access-key-id", "minio")
        .config("spark.sql.catalog.iceberg.s3.secret-access-key", "minio123")
        .config("spark.sql.catalog.iceberg.s3.path-style-access", "true")
        .config("spark.executorEnv.AWS_REGION", "us-east-1")
        .config("spark.executorEnv.AWS_DEFAULT_REGION", "us-east-1")
        .config("spark.executorEnv.AWS_ACCESS_KEY_ID", "minio")
        .config("spark.executorEnv.AWS_SECRET_ACCESS_KEY", "minio123")
        .config("spark.hadoop.aws.region", "us-east-1")
        .config("spark.file.transferTo", "false")
        .config("spark.executor.memory", "512m")
        .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
        .config("spark.executor.instances", "1")
        .master("spark://spark-master:7077")
        .getOrCreate()
    )


def main() -> None:
    spark: SparkSession = get_spark_session()
    vcf_df: DataFrame = read_vcf(
        spark,
        "s3a://genomics-data/raw",
    )
    vcf_df.show(5)
    vcf_write(table="iceberg.bronze.vcf_bronze", vcf_df=vcf_df, partition_key="chrom")


if __name__ == "__main__":
    main()
