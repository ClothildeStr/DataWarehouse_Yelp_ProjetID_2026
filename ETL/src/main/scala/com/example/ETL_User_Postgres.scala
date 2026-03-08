package com.example

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object ETL_User_Postgres {

  def main(args: Array[String]): Unit = {

    println("==== Début du programme ETL ====")

    val spark = SparkSession.builder()
      .appName("ETL User PostgreSQL to Oracle TMP_FACTS")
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
    println("Lecture de la table yelp.user depuis PostgreSQL ...")
    val reviewsDF = spark.read
      .jdbc(pgUrl, "yelp.user", pgProps)
    println(s"Nombre de lignes lues depuis PostgreSQL : ${reviewsDF.count()}")

    // ===== READ FRIENDS =====
    println("Lecture de la table yelp.friend depuis PostgreSQL ...")
    val friendDF = spark.read
      .jdbc(pgUrl, "yelp.friend", pgProps)
    println(s"Nombre de lignes lues depuis PostgreSQL : ${friendDF.count()}")

    // ===== COMPUTE FRIEND COUNT =====
    println("Calcul du nombre d'amis par utilisateur ...")
    val friendCountDF = friendDF
      .groupBy(col("user_id"))
      .count()
      .withColumnRenamed("count", "friend_count")

    // ===== TRANSFORM =====
    println("Transformation des données ...")
    val tmpFactsDF = reviewsDF
      .filter(col("user_id").isNotNull)
      .join(friendCountDF, Seq("user_id"), "left")
      .select(
        col("user_id").alias("user_id"),
        col("yelping_since").alias("yelping_since"),
        col("fans").alias("nb_fans"),
        col("review_count").alias("nb_review"),
        col("useful").alias("useful_notes"),
        col("cool").alias("cool_notes"),
        col("funny").alias("funny_notes"),
        (col("compliment_cool") + col("compliment_cute") + col("compliment_funny") + 
         col("compliment_hot") + col("compliment_list") + col("compliment_more") + 
         col("compliment_note") + col("compliment_photos") + col("compliment_plain") + 
         col("compliment_profile") + col("compliment_writer")).alias("nb_compliment"),
        // ===== CALCUL INFLUENCE SCORE COMPLEXE =====
        // Formule : (nombre_amis * 0.3) + (note_moyenne * 0.4) + (nb_compliments * 0.3)
        (
          (coalesce(col("friend_count"), lit(0)) * 0.3) +
          (coalesce(col("average_stars"), lit(0)) * 0.4) +
          ((col("compliment_cool") + col("compliment_cute") + col("compliment_funny") + 
            col("compliment_hot") + col("compliment_list") + col("compliment_more") + 
            col("compliment_note") + col("compliment_photos") + col("compliment_plain") + 
            col("compliment_profile") + col("compliment_writer")) * 0.3)
        ).alias("influence_score"),
        lit("user").alias("source")
    )
    println(s"Nombre de lignes après transformation : ${tmpFactsDF.count()}")

    // ===== LOAD =====
    println("Écriture dans la table DIM_USER d'Oracle ...")
    tmpFactsDF.write
      .mode("overwrite")
      .jdbc(oracleUrl, "DIM_USER", oracleProps)
    println("Écriture terminée !")

    spark.stop()
    println("SparkSession arrêtée, fin du programme ETL")
  }
}
