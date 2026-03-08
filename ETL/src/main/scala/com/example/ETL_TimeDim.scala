package com.example

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import java.time.LocalDate
import java.time.format.DateTimeFormatter

object ETL_TimeDim {
  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("Time Dimension ETL from Oracle")
      .master("local[*]")
      .getOrCreate()

    import spark.implicits._

    // === Connexion Oracle ===
    val jdbcUrl = "jdbc:oracle:thin:@//stendhal.iem:1521/enss2025"
    val connectionProperties = new java.util.Properties()
    connectionProperties.setProperty("user", "jb208860")
    connectionProperties.setProperty("password", "jb208860")
    connectionProperties.setProperty("driver", "oracle.jdbc.driver.OracleDriver")

    // === Lecture de la table TMP depuis Oracle ===
    println("[1/5] Lecture de la table TMP depuis Oracle...")
    val tmpDF = spark.read
        .jdbc(
            jdbcUrl,
            """(
            SELECT MIN(date_event) AS min_date,
                    MAX(date_event) AS max_date
            FROM TMP
            WHERE date_event IS NOT NULL
            ) t""",
            connectionProperties
        )
     println("[2/5] Calcul min et max...")
    val row = tmpDF.collect()(0)
    val minDate = row.getTimestamp(0).toLocalDateTime.toLocalDate
    val maxDate = row.getTimestamp(1).toLocalDateTime.toLocalDate
    println(minDate)
    println(maxDate)

    // === Générer toutes les dates entre minDate et maxDate ===
    println("[3/5] Génération de la plage de dates...")
    val allDates = Iterator.iterate(minDate)(_.plusDays(1))
      .takeWhile(!_.isAfter(maxDate))
      .toSeq

    val allDatesDF = allDates.toDF("date_value")

    // === Création de la dimension temps ===
    // === Création de la dimension temps sécurisée ===
println("[4/5] Construction de la dimension temps (validation incluse)...")
val timeDimDF = allDatesDF
  .withColumn("time_id", date_format(col("date_value"), "yyyyMMdd").cast("int"))
  
  // EXTRACT DAYOFWEEK : 1=Dimanche ... 7=Samedi -> on veut 1=Lundi, 7=Dimanche
  .withColumn("day_of_week_raw", expr("EXTRACT(DAYOFWEEK FROM date_value)"))
  .withColumn("day_of_week",
    when(col("day_of_week_raw") === 1, 7)      // Dimanche -> 7
    .otherwise(col("day_of_week_raw") - 1)     // Lundi..Samedi -> 1..6
  )
  .drop("day_of_week_raw")
  
  // WEEK / MONTH / QUARTER / YEAR
  .withColumn("week", weekofyear(col("date_value")))
  .withColumn("month", month(col("date_value")))
  .withColumn("quarter", quarter(col("date_value")))
  .withColumn("year", year(col("date_value")))

  // WEEKEND = "Y" si samedi ou dimanche
  .withColumn("weekend", when(col("day_of_week").isin(6,7), "Y").otherwise("N"))
  
  // SOURCE SYSTEM
  .withColumn("source_system", lit("TMP"))

  // === Validation pour éviter les violations de contraintes ===
  .filter($"day_of_week".between(1,7))
  .filter($"weekend".isin("Y","N"))
  .filter($"month".between(1,12))
  .filter($"quarter".between(1,4))
  .filter($"year" > 0)  // si ta table ne prend que des années positives


    timeDimDF.show(10, false)

    // === Écriture dans Oracle ===
    println("[5/5] Insertion dans Oracle (DIM_TIME)...")
    try {
      timeDimDF
        .select("time_id", "date_value", "day_of_week", "week", "month", "quarter", "year", "weekend", "source_system")
        .write
        .mode("append")
        .jdbc(jdbcUrl, "DIM_TIME", connectionProperties)
      println("Time dimension written to Oracle successfully.")
    } catch {
      case e: Exception =>
        println("Error writing TIME_DIM to Oracle: " + e.getMessage)
        e.printStackTrace()
    }

    spark.stop()
  }
}
