package com.example

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._


object CleanCsvJob {

  def main(args: Array[String]): Unit = {

    // === Initialisation Spark ===
    val spark = SparkSession.builder()
      .appName("ETL CSV Tips to Oracle - Corrected")
      .master("local[*]")
      .getOrCreate()

    import spark.implicits._

    println("=== ETL CSV STARTED ===")

    // === ÉTAPE 1 : Lecture CSV correctement ===
    val df_raw = spark.read
      .option("header", "true")       // Si le CSV a une ligne d’en-têtes
      .option("multiLine", false)      // Pour gérer les champs sur plusieurs lignes
      .option("quote", "\"")          // Spark gère les champs encadrés par "
      .option("escape", "\"")         // échappe les " internes
      .option("inferSchema", "false") // ou true si tu veux déduire types automatiquement
      .csv("/Users/clothildestrainchamps/Documents/UB/Semestre_10/InfoDecisionnelle/Projet/DonneesBrut/yelp_academic_dataset_tip.csv")

    println("=== ÉTAPE 1 : Lecture CSV ===")
    df_raw.show(5, truncate = false)

    // === ÉTAPE 2 : Filtrer les lignes valides ===
    val df_valid = df_raw.filter(
      col("business_id").isNotNull &&
      col("user_id").isNotNull &&
      col("date").isNotNull &&
      col("text").isNotNull
    )

    println("=== ÉTAPE 2 : Lignes valides ===")
    df_valid.show(5, truncate = false)

    // === BONUS : lignes rejetées ===
    val df_rejected = df_raw.except(df_valid)
    println("=== BONUS : Lignes rejetées ===")
    df_rejected.show(5, truncate = false)

    // === EXPORT CSV pour inspection ===
    println("=== EXPORT CSV ===")
    df_valid.coalesce(1)
      .write.option("header", "true").mode("overwrite")
      .csv("/Users/clothildestrainchamps/Documents/UB/Semestre_10/InfoDecisionnelle/Projet/ETL/output/finalDf")

    df_rejected.coalesce(1)
      .write.option("header", "true").mode("overwrite")
      .csv("/Users/clothildestrainchamps/Documents/UB/Semestre_10/InfoDecisionnelle/Projet/ETL/output/rejected")

    println("✅ CSV exportés : finalDf.csv et rejected.csv")

    
    spark.stop()
  }
}
