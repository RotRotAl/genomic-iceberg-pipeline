from config.vars import COLS, COMMENT_CHAR, SEP
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, input_file_name, split


def read_vcf(spark: SparkSession, vcf_path: str) -> DataFrame:
    return prepare_data(spark.read.text(vcf_path).withColumn("file_path", input_file_name()))


def read_iceberg(spark: SparkSession, table_name: str, partition_key: str) -> DataFrame:
    return (
        prepare_data(spark.read.format("iceberg")(table_name))
        .partitionedBy(col=partition_key)
        .tableProperty("format-version", "2")
        .tableProperty("write.format.default", "parquet")
        .tableProperty("write.parquet.compression-codec", "zstd")
    )


def prepare_data(vcf_df: DataFrame) -> DataFrame:
    vcf_df = vcf_df.filter(~col("value").startswith(COMMENT_CHAR))
    vcf_split = vcf_df.withColumn("cols", split(col("value"), SEP))

    vcf_cols = [col("cols").getItem(i).alias(COLS[i]) for i in range(len(COLS))]

    return vcf_split.select("file_path", *vcf_cols)
