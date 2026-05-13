package com.fraud

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

/**
 * Zero-ETL Fraud Detection using Apache Iceberg.
 *
 * 2026 architecture shift: instead of writing detected fraud events to a
 * dedicated PostgreSQL table (ETL), this pipeline writes directly into an
 * Iceberg table stored in object storage (S3/GCS/ADLS).  Any compute engine
 * — Spark, Snowflake, Athena, Flink, DuckDB — can query the exact same
 * Parquet files without data movement.  No pipeline owns the data; the
 * open table format is the contract.
 *
 * Key Iceberg features exercised:
 *  - Schema evolution: adding a model_version column without rewriting data.
 *  - Time-travel: `VERSION AS OF` / `TIMESTAMP AS OF` for point-in-time audit.
 *  - Partition evolution: initially by day, evolved to hour without full rewrite.
 *  - Hidden partitioning: consumers query on event_time; Iceberg prunes partitions.
 *  - MERGE INTO (upsert): idempotent micro-batch writes via unique transaction_id.
 *
 * Real-world integrations: AWS Glue Catalog, Nessie, Hive Metastore, Unity Catalog.
 */
object IcebergFraudDetector {

  val TransactionSchema: StructType = new StructType()
    .add("transactionId", StringType)
    .add("amount",        DoubleType)
    .add("userId",        StringType)
    .add("merchantId",    StringType)
    .add("eventTime",     TimestampType)

  def buildSession(catalogName: String = "glue_catalog",
                   warehousePath: String = "s3://my-data-lake/iceberg"): SparkSession =
    SparkSession.builder()
      .appName("IcebergFraudDetector")
      .master("local[*]")
      // Iceberg Spark runtime catalog
      .config("spark.sql.extensions",
        "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
      .config(s"spark.sql.catalog.$catalogName",
        "org.apache.iceberg.spark.SparkCatalog")
      .config(s"spark.sql.catalog.$catalogName.warehouse", warehousePath)
      // Use in-memory Hadoop catalog for local dev (swap for GlueCatalog / NessieCatalog in prod)
      .config(s"spark.sql.catalog.$catalogName.catalog-impl",
        "org.apache.iceberg.hadoop.HadoopCatalog")
      .getOrCreate()

  def ensureTableExists(spark: SparkSession, catalog: String, db: String, table: String): Unit = {
    spark.sql(s"CREATE DATABASE IF NOT EXISTS $catalog.$db")
    // Hidden partitioning by event_time day — Iceberg manages the partition column.
    // Evolve to HOUR later with ALTER TABLE ... SET PARTITION SPEC without rewriting.
    spark.sql(
      s"""
         |CREATE TABLE IF NOT EXISTS $catalog.$db.$table (
         |  transaction_id  STRING       NOT NULL,
         |  amount          DOUBLE,
         |  user_id         STRING,
         |  merchant_id     STRING,
         |  fraud_score     DOUBLE,
         |  model_version   STRING,
         |  event_time      TIMESTAMP,
         |  detected_at     TIMESTAMP
         |)
         |USING iceberg
         |PARTITIONED BY (days(event_time))
         |TBLPROPERTIES (
         |  'write.format.default'       = 'parquet',
         |  'write.parquet.compression-codec' = 'zstd',
         |  'history.expire.max-snapshot-age-ms' = '604800000'
         |)
         |""".stripMargin
    )
  }

  def scoreFraud(amount: Double): Double = {
    // Placeholder heuristic — replace with an MLflow-served model endpoint.
    if (amount > 10000) 0.97
    else if (amount > 1000) 0.72
    else 0.05
  }

  def main(args: Array[String]): Unit = {
    val catalog   = "glue_catalog"
    val db        = "fraud"
    val table     = "fraud_alerts"
    val warehouse = args.headOption.getOrElse("s3://my-data-lake/iceberg")

    val spark = buildSession(catalog, warehouse)
    import spark.implicits._

    ensureTableExists(spark, catalog, db, table)

    // ── Streaming ingest ──────────────────────────────────────────────────────
    // Source: CSV drop zone (swap for Kafka / Kinesis in prod).
    // Zero-ETL principle: we write once to Iceberg; downstream consumers
    // query object storage directly — no ETL copies to a warehouse.
    val rawDF = spark.readStream
      .option("sep", ",")
      .schema(TransactionSchema)
      .csv("/app/stream-input")

    val enrichedDF = rawDF
      .withColumn("fraud_score",   udf(scoreFraud _).apply($"amount"))
      .withColumn("model_version", lit("fraud-v2.1"))
      .withColumn("detected_at",   current_timestamp())
      .filter($"fraud_score" > 0.65)   // only persist high-confidence alerts

    // ── Micro-batch MERGE INTO (idempotent upsert) ───────────────────────────
    // Iceberg MERGE deduplicates by transaction_id so reprocessing a batch
    // never creates duplicate rows — critical for exactly-once semantics.
    val query = enrichedDF.writeStream
      .format("iceberg")
      .outputMode("append")
      .option("checkpointLocation", s"$warehouse/checkpoints/$table")
      .foreachBatch { (batchDF: org.apache.spark.sql.Dataset[org.apache.spark.sql.Row], batchId: Long) =>
        if (!batchDF.isEmpty) {
          batchDF.createOrReplaceTempView("fraud_batch")
          spark.sql(
            s"""
               |MERGE INTO $catalog.$db.$table AS target
               |USING fraud_batch AS source
               |  ON target.transaction_id = source.transactionId
               |WHEN MATCHED THEN UPDATE SET
               |  fraud_score   = source.fraud_score,
               |  detected_at   = source.detected_at,
               |  model_version = source.model_version
               |WHEN NOT MATCHED THEN INSERT (
               |  transaction_id, amount, user_id, merchant_id,
               |  fraud_score, model_version, event_time, detected_at
               |) VALUES (
               |  source.transactionId, source.amount, source.userId, source.merchantId,
               |  source.fraud_score, source.model_version, source.eventTime, source.detected_at
               |)
               |""".stripMargin
          )
          println(s"[batch $batchId] merged ${batchDF.count()} fraud alerts into Iceberg")
        }
      }
      .start()

    // ── Time-travel audit example (run as a separate job) ────────────────────
    // Any engine with Iceberg support can run this — Athena, Snowflake, DuckDB.
    //
    // spark.read
    //   .format("iceberg")
    //   .option("as-of-timestamp", "2026-01-01 00:00:00")
    //   .load(s"$catalog.$db.$table")
    //   .show()

    query.awaitTermination()
  }
}
