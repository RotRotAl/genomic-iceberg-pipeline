from pyspark.sql import DataFrame


def vcf_write(vcf_df: DataFrame, table: str, partition_key: str) -> None:
    vcf_df.writeTo(table).partitionedBy(col=partition_key).tableProperty(
        "format-version", "2"
    ).tableProperty("write.format.default", "parquet").tableProperty(
        "write.parquet.compression-codec", "zstd"
    ).createOrReplace()
