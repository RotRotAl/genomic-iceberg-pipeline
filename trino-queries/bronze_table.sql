CREATE TABLE iceberg.bronze.vcf_bronze (
    file_path VARCHAR,
    chrom VARCHAR,
    pos BIGINT,
    id VARCHAR,
    ref VARCHAR,
    alt VARCHAR,
    qual DOUBLE,
    filter VARCHAR,
    info VARCHAR,
    format VARCHAR
)
WITH (
    format = 'PARQUET',
    partitioning = ARRAY['chrom'],
    location = 's3://genomics-data/bronze'
);
