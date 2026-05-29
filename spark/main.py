from pyspark.sql import SparkSession

spark = SparkSession.builder.config(
    "spark.jars.packages",
    """./spark/jars/hadoop-aws-3.5.0.jar,
    ./spark/jars/iceberg-spark-runtime-3.5_2.12-1.11.0.jar,
    ./spark/jars/glow-spark3_2.12-2.0.0.jar"""
).getOrCreate()


vcf_df = spark.read.format("vcf").load("./data-raw/ALL.chr22.phase3_shapeit2_mvncall_integrated_v5b.20130502.genotypes.vcf")
vcf_df.show(5)
