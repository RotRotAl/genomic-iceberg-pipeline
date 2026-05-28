# Data Engineering Pipeline

This project implements a modern Data Lakehouse architecture, leveraging Apache Airflow for orchestration, Apache Spark for distributed data processing, and Trino for high-performance SQL analytics on genomic-scale datasets.

## Biological & Technical Context

### Human Genetic Variation

Human genetic variation is primarily driven by **Single Nucleotide Polymorphisms (SNPs)**, which are single-base changes in the DNA sequence. Each human chromosome pair contains these variations, and understanding how they differ between individuals is the foundation of precision medicine. Aggregating this data across populations allows researchers to identify markers associated with specific traits or susceptibility to diseases.

### What is a VCF (Variant Call Format)?

The **Variant Call Format (VCF)** is the standard text-based file format used in bioinformatics to store gene sequence variations. It contains:

- **Metadata:** Information about the reference genome and the calling pipeline.
- **Header:** Definitions of the variant fields (e.g., CHROM, POS, ID, REF, ALT, QUAL).
- **Data Rows:** Detailed descriptions of every mutation (variant) found in a sample relative to a reference sequence.

Processing VCF files at scale is computationally intensive, which is why this pipeline utilizes Spark to transform raw, semi-structured VCF data into structured, queryable Iceberg tables.

## System Architecture

```text
+----------------------------------------------------------------------------------+
|                                    ORCHESTRATION (Airflow)                       |
|  +--------------------------+    +--------------------------+    +------------+  |
|  |       BRONZE DAG         |    |        SILVER DAG        |    | CATCHUP DAG|  |
|  |  [SparkSubmitOperator]   | -> |  [SparkSubmitOperator]   | -> |  [Sensor]  |  |
|  |      |         |         |    |      |         |         |    |     |      |  |
|  +------+---------+---------+    +------+---------+---------+    +-----+------+  |
|         |         |                     |         |                      |       |
+---------+---------+---------------------+---------+----------------------+-------+
          |         |                     |         |                      |
    [S3 VCF Bronze] [S3 VCF DLQ]    [S3 VCF Silver] [S3 VCF DLQ] <---------+
          |         |                     |         |
    [Iceberg Maint] |               [Iceberg Maint] |
          |                               |
          v                               v
+----------------------------------------------------------------------------------+
|                                  QUERY & ANALYSIS LAYER                          |
|  [TabulrIO] ----> [ Trino (SQL Engine) ] <---- [VariantDb (PostgreSQL Metadata)] |
|                          |                                                       |
|                  [ Trino Query UI ]                                              |
+----------------------------------------------------------------------------------+

```

[for more detiles click here](genomic-iceberg-pipeline/assets/full-pipline.png)

## Professional Background

This architecture follows the **Data Lakehouse** paradigm, bridging the gap between Data Lakes and Data Warehouses. It ensures transactional consistency for large-scale genomic datasets while maintaining the flexibility of open file formats:

- **Airflow:** Handles workflow scheduling, dependency management, and monitoring.
- **Spark:** Acts as the compute engine, transforming raw VCF files through Bronze (Raw), Silver (Filtered/Normalized), and Gold (Analytics-ready) layers.
- **Trino:** Provides a distributed SQL engine to query genomic variants directly from the Lakehouse.

## Getting Started

To spin up the entire environment, use Docker Compose:

```bash
docker compose up -d

```

## Data Layers

1. **Bronze:** Raw VCF data ingestion from sequencing pipelines.
2. **Silver:** Cleaned, filtered, and normalized variant data (Spark transformations removing low-quality calls).
3. **Gold:** Aggregated, business-ready metrics for clinical or population-scale analytics.

---

## Disclaimer

**This project is for educational and demonstration purposes only.**

The system and its outputs do not constitute medical, clinical, or professional advice. The author is not liable for any direct or indirect damages resulting from the use of this project. Any clinical data processing or references to medical databases (e.g., VariantDb) are for technical demonstration only and should not be used for diagnosis, treatment, or clinical decision-making.

---

Would you like to add specific details regarding how the Spark transformation handles the VCF headers, or is this documentation ready for your repository?
