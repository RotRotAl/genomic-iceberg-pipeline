from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, split

COLS: list[str] = ["chrom", "pos", "id", "ref", "alt", "qual", "filter", "info", "format"]
SEP: str = "\t"
COMMENT_CHAR: str = "#"


def get_spark_session() -> SparkSession:
    return (
        SparkSession.builder.config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config(
            "spark.jars",
            "/opt/spark/jars/hadoop-aws-3.5.0.jar, /opt/spark/jars/bundle-2.46.5.jar, /opt/spark/jars/analyticsaccelerator-s3-1.3.1.jar",
        )
        .config("spark.hadoop.fs.s3a.access.key", "minio")
        .config("spark.hadoop.fs.s3a.secret.key", "minio123")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate()
    )


def read_vcf(spark: SparkSession, vcf_path: str) -> DataFrame:
    return prepare_data(spark.read.text(vcf_path))


def prepare_data(vcf_df: DataFrame) -> DataFrame:
    vcf_df = vcf_df.filter(~col("value").startswith(COMMENT_CHAR))
    vcf_split = vcf_df.select(split(col("value"), SEP).alias("cols"))

    return vcf_split.select([col("cols").getItem(i).alias(COLS[i]) for i in range(len(COLS))])


def main() -> None:
    spark: SparkSession = get_spark_session()
    vcf_df: DataFrame = read_vcf(
        spark,
        "s3a://genomics-data/raw/ALL.chr22.phase3_shapeit2_mvncall_integrated_v5b.20130502.genotypes.vcf",
    )
    vcf_df.show(5)


if __name__ == "__main__":
    main()
