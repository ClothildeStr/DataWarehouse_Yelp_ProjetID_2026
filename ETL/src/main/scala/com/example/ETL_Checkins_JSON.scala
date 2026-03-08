package com.example

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

object ETL_Checkins_JSON {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("ETL JSON Checkin MultiDates")
      .master("local[*]")
      .getOrCreate()

    import spark.implicits._

    println("=== ETL JSON STARTED ===")

    // === Lecture JSON ===
    val df_raw = spark.read
      .option("multiLine", false)
      .json("/Users/clothildestrainchamps/Documents/UB/Semestre_10/InfoDecisionnelle/Projet/DonneesBrut/yelp_academic_dataset_checkin.json")

    println("=== Lecture JSON ===")
    df_raw.show(5, truncate=false)
    df_raw.printSchema()

    // Supposons que le champ des dates s'appelle "checkin_dates" et soit une Map ou une liste
    // Exemple Map[String, Int] -> { "2013-11-12": 2, "2013-11-13": 1 }
    // On convertit d’abord en array de dates

      val df_exploded = df_raw
      .withColumn("date_array", split(col("date"), ",\\s*"))
      .withColumn("date_event", explode(col("date_array")))

    val requiredLength = 22
    val df_valid = df_exploded.filter(
      col("business_id").isNotNull &&
      length(col("business_id")) === requiredLength
    )

    val df_insert = df_valid.select(
      col("business_id"),
      to_date(col("date_event")).alias("date_event")
    )
    .withColumn("user_id", lit(null).cast(StringType))
    .withColumn("source", lit("checkin"))
    .withColumn("stars_given", lit(null).cast(DoubleType))

    df_insert.show(10, truncate=false)

    println("=== APERCU DE DF_INSERT ===")
    df_insert.show(10, truncate=false)

    // === Connexion Oracle ===
    val jdbcUrl = "jdbc:oracle:thin:@//stendhal.iem:1521/enss2025"
    val connectionProperties = new java.util.Properties()
    connectionProperties.setProperty("user", "jb208860")
    connectionProperties.setProperty("password", "jb208860")
    connectionProperties.setProperty("driver", "oracle.jdbc.driver.OracleDriver")

    // === Écriture Oracle ===
    try {
      df_insert.write.mode("append").jdbc(jdbcUrl, "TMP", connectionProperties)
      println("✅ Données écrites dans Oracle avec succès.")
    } catch {
      case e: Exception =>
        println("❌ Erreur lors de l'écriture dans Oracle : " + e.getMessage)
        e.printStackTrace()
    }

    spark.stop()
  }
}
