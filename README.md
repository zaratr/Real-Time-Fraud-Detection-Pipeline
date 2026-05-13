# Real-Time Fraud Detection Pipeline

Streaming fraud detection pipeline on Apache Spark, refactored in 2026 to the **Apache Iceberg zero-ETL** standard — a single write to object storage is queried directly by Spark, Snowflake, Athena, DuckDB, and Flink without any data movement or pipeline duplication.

**Skills demonstrated:** Apache Spark · Apache Iceberg (zero-ETL, time-travel, schema evolution, MERGE INTO) · Scala · streaming pipelines · cloud object storage · multi-engine data architecture

## Architecture

```
[CSV drop zone / Kafka]
         │
         ▼
  Spark Structured Streaming
         │  enrichment + fraud scoring
         ▼
  Apache Iceberg table (object storage: S3 / GCS / ADLS)
         │
         ├──▶ Spark (re-query, batch analytics)
         ├──▶ Snowflake (external table, zero-copy)
         ├──▶ AWS Athena (serverless SQL)
         ├──▶ DuckDB (local ad-hoc analysis)
         └──▶ Apache Flink (low-latency streaming reads)
```

### Zero-ETL Principle
The original pipeline wrote fraud alerts to a dedicated PostgreSQL table — a classic ETL pattern that duplicates data and creates pipeline dependencies. The 2026 refactor writes once to an **Iceberg table in object storage**. Any compute engine with an Iceberg connector queries the same underlying Parquet files without moving data. The open table format is the contract, not the pipeline.

## Key Iceberg Features

| Feature | Benefit |
|---|---|
| Hidden partitioning (`days(event_time)`) | Consumers filter by event_time; Iceberg handles partition pruning |
| Schema evolution | Add `model_version` column without rewriting historical data |
| Partition evolution | Switch from day to hour partitioning with `ALTER TABLE SET PARTITION SPEC` |
| `MERGE INTO` (upsert) | Idempotent micro-batch writes — reprocessing never duplicates rows |
| Time-travel | Point-in-time audit via `TIMESTAMP AS OF` or `VERSION AS OF` |
| Snapshot expiry | Configurable retention (default 7 days) keeps storage costs bounded |

## Detectors

| Class | Strategy |
|---|---|
| `FraudDetector` | Original: amount threshold → PostgreSQL (legacy reference) |
| `IcebergFraudDetector` | 2026: fraud score → Iceberg MERGE INTO via object storage |

## Local Development

### Prerequisites
- Docker + Docker Compose
- SBT 1.9+

### Start the stack (Spark + MinIO as local S3)
```bash
docker-compose up -d
```
MinIO console: `http://localhost:9001` (minioadmin / minioadmin)
Iceberg warehouse bucket: `iceberg-warehouse`

### Build and run
```bash
sbt assembly
docker-compose exec app spark-submit \
  --class com.fraud.IcebergFraudDetector \
  target/scala-2.12/RealTimeFraudDetection-assembly-0.2.jar \
  s3a://iceberg-warehouse/
```

### Time-travel audit query
```scala
spark.read
  .format("iceberg")
  .option("as-of-timestamp", "2026-01-01 00:00:00")
  .load("glue_catalog.fraud.fraud_alerts")
  .show()
```

### Cross-engine query (DuckDB example)
```sql
-- DuckDB reads the same Parquet files — no ETL copy needed
INSTALL iceberg; LOAD iceberg;
SELECT transaction_id, amount, fraud_score
FROM iceberg_scan('s3://iceberg-warehouse/fraud/fraud_alerts')
WHERE fraud_score > 0.9
ORDER BY detected_at DESC;
```

## Tech Stack
- Apache Spark 3.5 + Structured Streaming
- Apache Iceberg 1.5 (Spark runtime, AWS/GCP/Azure connectors)
- MinIO (local S3-compatible object storage)
- Scala 2.12 / SBT
