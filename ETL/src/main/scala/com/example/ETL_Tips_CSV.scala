package com.example

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

object ETL_Tips_CSV {
  def main(args: Array[String]): Unit = {
    // === Initialisation Spark ===
    val spark = SparkSession.builder()
      .appName("ETL CSV Tips to Oracle")
      .master("local[*]")
      .getOrCreate()

    println("=== ETL CSV STARTED ===")

    // === Lecture CSV avec gestion des virgules et retours à la ligne ===
    val df = spark.read
      .option("header", "true")
      .option("inferSchema", "false")
      .option("multiLine", "false")
      .option("delimiter", ",")
      .csv("/Users/clothildestrainchamps/Documents/UB/Semestre_10/InfoDecisionnelle/Projet/ETL/output/finalDf/part-00000-a0bef118-637d-45a8-af50-c3d244460fe6-c000.csv")
      .toDF("business_id", "compliments", "date_event", "text", "user_id")

    println(s"CSV read completed. Total rows: ${df.count()}")

    // === Filtrer les lignes malformées ===
    val maxLength = 22
    val df_valid = df.filter(
      col("business_id").isNotNull &&
      col("compliments").isNotNull &&
      col("date_event").isNotNull &&
      col("text").isNotNull &&
      col("user_id").isNotNull&&
      length(col("business_id")) === maxLength &&
      length(col("user_id")) === maxLength
    )

    println(s"Transformation completed. Total rows after filtering: ${df_valid.count()}")

        // ===== TRANSFORM =====
    println("Transformation des données ...")
    val df_final = df_valid
      .select(
        col("business_id"),
        col("user_id"),
        to_date(col("date_event")).alias("date_event")
      )
      .withColumn("source", lit("tip"))
      .withColumn("stars_given", lit(null).cast(DoubleType))
      .filter(col("business_id").isNotNull && col("user_id").isNotNull && col("date_event").isNotNull)
    df_final.show(5, truncate = false)

    // === Connexion Oracle ===
    val jdbcUrl = "jdbc:oracle:thin:@//stendhal.iem:1521/enss2025"
    val connectionProperties = new java.util.Properties()
    connectionProperties.setProperty("user", "jb208860")
    connectionProperties.setProperty("password", "jb208860")
    connectionProperties.setProperty("driver", "oracle.jdbc.driver.OracleDriver")

    // === Écriture dans Oracle ===
    try {
      df_final.write
        .mode("append")
        .jdbc(jdbcUrl, "TMP", connectionProperties)
      println("Data written to Oracle successfully.")
    } catch {
      case e: Exception =>
        println("Error writing to Oracle: " + e.getMessage)
        e.printStackTrace()
    }
    spark.stop()
  }
}