package com.example

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object ETL_Business_JSON {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("Yelp Business ETL")
      .master("local[*]")
      .getOrCreate()

    // =============================
    // 1️⃣ Lecture du JSON
    // =============================
    val df = spark.read
      .option("multiLine", false)
      .json("/Users/clothildestrainchamps/Documents/UB/Semestre_10/InfoDecisionnelle/Projet/DonneesBrut/yelp_academic_dataset_business.json")

    // =============================
    // 2️⃣ Transformation DIM_BUSINESS
    // =============================
    val dimBusiness = df
        .select(
        col("business_id"),
        col("name"),
        col("latitude"),
        col("longitude"),
        col("address"),
        col("city"),
        col("state"),
        col("postal_code"),
        col("stars").alias("star_avg"),
        col("review_count").alias("nb_review"),
        col("is_open").alias("opening"),
        current_timestamp().alias("insert_ts"),
        lit("yelp").alias("source_system")
      )
      .filter(
        col("business_id").isNotNull &&
        col("name").isNotNull &&
        trim(col("name")) =!= "")
    

    // =============================
    // 3️⃣ Transformation TMP2 (Business Categories)
    // =============================
    val TempBusinessCategory = df
      .withColumn("category_array", split(col("categories"), ","))
      .withColumn("category_name", explode(col("category_array")))
      .withColumn("category_name", lower(trim(col("category_name"))))
      .select(
        col("business_id"),
        col("category_name")
      )
      .filter(
        col("business_id").isNotNull &&
        col("category_name").isNotNull &&
        trim(col("category_name")) =!= "" &&
        col("name").isNotNull &&
        trim(col("name")) =!= "")
      .dropDuplicates()

    // =============================
    // 4️⃣ Ecriture Oracle
    // =============================

    val jdbcUrl = "jdbc:oracle:thin:@//stendhal.iem:1521/enss2025"

    val connectionProperties = new java.util.Properties()
    connectionProperties.setProperty("user", "jb208860")
    connectionProperties.setProperty("password", "jb208860")
    connectionProperties.setProperty("driver", "oracle.jdbc.driver.OracleDriver")

    dimBusiness.write
      .mode("append")
      .jdbc(jdbcUrl, "DIM_BUSINESS", connectionProperties)

    TempBusinessCategory.write
      .mode("append")
      .jdbc(jdbcUrl, "TMP2", connectionProperties)

    spark.stop()
  }
}
