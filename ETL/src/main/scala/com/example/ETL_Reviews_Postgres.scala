package com.example

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object ETL_Reviews_Postgres {

  def main(args: Array[String]): Unit = {

    println("==== Début du programme ETL ====")

    val spark = SparkSession.builder()
      .appName("ETL Reviews PostgreSQL to Oracle TMP_FACTS")
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    println("SparkSession démarrée")

    // ===== PostgreSQL SOURCE =====
    val pgUrl = "jdbc:postgresql://stendhal.iem:5432/tpid2020"
    val pgProps = new java.util.Properties()
    pgProps.setProperty("user", "tpid")
    pgProps.setProperty("password", "tpid")
    pgProps.setProperty("driver", "org.postgresql.Driver")

    println("Connexion à PostgreSQL configurée")

    // ===== Oracle TARGET =====
    val oracleUrl = "jdbc:oracle:thin:@//stendhal.iem:1521/enss2025"
    val oracleProps = new java.util.Properties()
    oracleProps.setProperty("user", "jb208860")
    oracleProps.setProperty("password", "jb208860")
    oracleProps.setProperty("driver", "oracle.jdbc.driver.OracleDriver")

    println("Connexion à Oracle configurée")

    // ===== READ REVIEWS =====
    println("Lecture de la table yelp.review depuis PostgreSQL ...")
    val reviewsDF = spark.read
      .jdbc(pgUrl, "yelp.review", pgProps)
    println(s"Nombre de lignes lues depuis PostgreSQL : ${reviewsDF.count()}")

    // ===== TRANSFORM =====
    println("Transformation des données ...")
    val tmpFactsDF = reviewsDF
      .filter(col("business_id").isNotNull && col("user_id").isNotNull && col("date").isNotNull && col("stars").isNotNull)
      .select(
        col("business_id"),
        col("user_id"),
        to_date(col("date")).alias("date_event"),
        col("stars").alias("stars_given")
      )
      .withColumn("source", lit("review"))
    println(s"Nombre de lignes après transformation : ${tmpFactsDF.count()}")

    // ===== LOAD =====
    println("Écriture dans la table TMP sur Oracle ...")
    tmpFactsDF.write
      .mode("append")
      .jdbc(oracleUrl, "TMP", oracleProps)
    println("Écriture terminée !")

    spark.stop()
    println("SparkSession arrêtée, fin du programme ETL")
  }
}
