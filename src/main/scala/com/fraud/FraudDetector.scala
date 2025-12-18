package com.fraud

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions._
import java.util.Properties
import java.sql.DriverManager

object FraudDetector {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("FraudDetector")
      .master("local[*]") // Run locally for simplicity in this setup, or spark://spark-master:7077
      .getOrCreate()

    import spark.implicits._

    // Define schema for input data (transactionId, amount)
    val schema = new StructType()
      .add("transactionId", StringType)
      .add("amount", DoubleType)

    // Read streaming data from input directory
    val rawDF = spark.readStream
      .option("sep", ",")
      .schema(schema)
      .csv("/app/stream-input")

    // Simple Anomaly Detection: Amount > 1000
    // In a real scenario, this would be a loaded model or statistical calculation
    val fraudDF = rawDF.filter($"amount" > 1000)

    val query = fraudDF.writeStream
      .outputMode("append")
      .foreachBatch { (batchDF: org.apache.spark.sql.Dataset[org.apache.spark.sql.Row], batchId: Long) =>
        batchDF.collect().foreach { row =>
          val transactionId = row.getString(0)
          val amount = row.getDouble(1)
          
          println(s"FRAUD DETECTED: $transactionId, Amount: $amount")
          
          saveToPostgres(transactionId, amount)
        }
      }
      .start()

    query.awaitTermination()
  }

  def saveToPostgres(transactionId: String, amount: Double): Unit = {
    val url = "jdbc:postgresql://postgres:5432/fraud_detection"
    val props = new Properties()
    props.setProperty("user", "admin")
    props.setProperty("password", "password")
    props.setProperty("driver", "org.postgresql.Driver")

    try {
      val conn = DriverManager.getConnection(url, props)
      val stmt = conn.prepareStatement("INSERT INTO fraud_alerts (transaction_id, amount, score) VALUES (?, ?, ?)")
      stmt.setString(1, transactionId)
      stmt.setDouble(2, amount)
      stmt.setDouble(3, 100.0) // Dummy score
      stmt.executeUpdate()
      conn.close()
    } catch {
      case e: Exception => e.printStackTrace()
    }
  }
}
