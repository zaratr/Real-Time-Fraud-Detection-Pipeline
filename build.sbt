name := "RealTimeFraudDetection"

version := "0.2"

scalaVersion := "2.12.18"

val sparkVersion   = "3.5.0"
val icebergVersion = "1.5.0"

libraryDependencies ++= Seq(
  "org.apache.spark"  %% "spark-core"      % sparkVersion,
  "org.apache.spark"  %% "spark-sql"       % sparkVersion,
  "org.apache.spark"  %% "spark-streaming" % sparkVersion,
  "org.postgresql"     % "postgresql"      % "42.6.0",

  // Apache Iceberg — Zero-ETL open table format
  // Single JAR includes Spark extensions + catalog integrations.
  // Swap iceberg-aws/gcp/azure for your target object store.
  "org.apache.iceberg" % "iceberg-spark-runtime-3.5_2.12" % icebergVersion,
  "org.apache.iceberg" % "iceberg-aws"                    % icebergVersion,
  "org.apache.iceberg" % "iceberg-gcp"                    % icebergVersion,
  "org.apache.iceberg" % "iceberg-azure"                  % icebergVersion
)

