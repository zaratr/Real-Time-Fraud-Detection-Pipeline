package com.fraud

import java.io.{File, PrintWriter}
import scala.util.Random

object TransactionSimulator {
  def main(args: Array[String]): Unit = {
    val outputDir = "/app/stream-input"
    val directory = new File(outputDir)
    if (!directory.exists()) {
      directory.mkdirs()
    }

    println(s"Starting transaction simulator. Writing to $outputDir")

    while (true) {
      val filename = s"$outputDir/batch_${System.currentTimeMillis()}.csv"
      val writer = new PrintWriter(new File(filename))
      val r = new Random()

      // Generate a batch of 100 transactions
      for (_ <- 1 to 100) {
        val amount = if (r.nextDouble() > 0.95) {
          // Anomaly: High amount
          10000 + r.nextDouble() * 50000
        } else {
          // Normal: Low amount
          10 + r.nextDouble() * 100
        }
        val transactionId = java.util.UUID.randomUUID().toString
        writer.write(s"$transactionId,$amount\n")
      }
      writer.close()
      println(s"Written batch: $filename")
      Thread.sleep(2000) // Sleep for 2 seconds
    }
  }
}
