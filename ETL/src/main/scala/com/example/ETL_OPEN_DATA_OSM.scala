// {"business_id":"f9NumwFMBDn751xgFiRbNA","name":"The Range At Lake Norman","address":"10913 Bailey Rd","city":"Cornelius","state":"NC","postal_code":"28031","latitude":35.4627242,"longitude":-80.8526119,"stars":3.5,"review_count":36,"is_open":1,"attributes":{"BusinessAcceptsCreditCards":"True","BikeParking":"True","GoodForKids":"False","BusinessParking":"{'garage': False, 'street': False, 'validated': False, 'lot': True, 'valet': False}","ByAppointmentOnly":"False","RestaurantsPriceRange2":"3"},"categories":"Active Life, Gun\/Rifle Ranges, Guns & Ammo, Shopping","hours":{"Monday":"10:0-18:0","Tuesday":"11:0-20:0","Wednesday":"10:0-18:0","Thursday":"11:0-20:0","Friday":"11:0-20:0","Saturday":"11:0-20:0","Sunday":"13:0-18:0"}}
// {"business_id":"Yzvjg0SayhoZgCljUJRF9Q","name":"Carlos Santo, NMD","address":"8880 E Via Linda, Ste 107","city":"Scottsdale","state":"AZ","postal_code":"85258","latitude":33.5694041,"longitude":-111.8902637,"stars":5.0,"review_count":4,"is_open":1,"attributes":{"GoodForKids":"True","ByAppointmentOnly":"True"},"categories":"Health & Medical, Fitness & Instruction, Yoga, Active Life, Pilates","hours":null}

// [out:json][timeout:90];
 
// area["name"="Ottawa"]["boundary"="administrative"]->.a;
 
// (

//   node["amenity"="restaurant"](area.a);

// );
 
// out center tags;
 
 
package com.example

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import java.net.{HttpURLConnection, URL}
import java.io.{BufferedReader, DataOutputStream, InputStreamReader}


object ETL_OPEN_DATA_OSM {

def fetchOverpassData(query: String): String = {
    val maxRetries = 3
    var attempt = 0
    var lastError: Exception = null

    while (attempt < maxRetries) {
      try {
        val url = new URL("https://overpass-api.de/api/interpreter")
        val connection = url.openConnection().asInstanceOf[HttpURLConnection]

        connection.setRequestMethod("POST")
        connection.setDoOutput(true)
        connection.setRequestProperty("Content-Type", "application/x-www-form-urlencoded")

        // Envoi de la requête
        val out = new DataOutputStream(connection.getOutputStream)
        out.writeBytes("data=" + java.net.URLEncoder.encode(query, "UTF-8"))
        out.flush()
        out.close()

        // Lecture de la réponse
        val responseCode = connection.getResponseCode
        if (responseCode == 200) {
          val in = new BufferedReader(new InputStreamReader(connection.getInputStream))
          val response = new StringBuilder
          var inputLine = in.readLine()
          while (inputLine != null) {
            response.append(inputLine)
            inputLine = in.readLine()
          }
          in.close()
          return response.toString
        } else if (responseCode == 504) {
          // Service Unavailable - attendre et réessayer
          println(s"Erreur 504 - Tentative ${attempt + 1}/$maxRetries. Attente de 10 secondes...")
          Thread.sleep(10)
          attempt += 1
        } else {
          throw new RuntimeException(s"Erreur API Overpass : $responseCode")
        }
      } catch {
        case e: Exception =>
          lastError = e
          if (attempt < maxRetries - 1) {
            println(s"Erreur : ${e.getMessage}. Tentative ${attempt + 1}/$maxRetries...")
            Thread.sleep(10000)
          }
          attempt += 1
      }
    }
    throw lastError
  }


  def main(args: Array[String]): Unit = {
    // === Initialisation Spark ===
    val spark = SparkSession.builder()
      .appName("ETL open data osm")
      .master("local[*]")
      .getOrCreate()

    println("=== ETL CSV STARTED ===")

    // === Lecture JSON avec gestion des virgules et retours à la ligne ===
    //Je suis la DataWarehouse_Yelp/ETL/src/main/scala/com/example/ETL_Buisness_JSON_OSM.scala
    //Je veux ça dataset/yelp_academic_dataset_business.json

    //Donne chemin absolu
    val df = spark.read
      .option("multiLine", "false")  // JSONL format : un objet JSON par ligne
      .json("/Users/clothildestrainchamps/Documents/UB/Semestre_10/InfoDecisionnelle/Projet/DonneesBrut/yelp_academic_dataset_business.json")
      .select(
        col("business_id"),
        col("name"),
        col("address"),
        col("city"),
        col("state"),
        col("postal_code"),
        col("latitude"),
        col("longitude"),
        col("stars"),
        col("review_count"),
        col("is_open"),
        col("attributes"),
        col("categories"),
        col("hours")
      )
    

    //Charge mes données OSM via API Overpass

    val overpassQuery =
      """
        |[out:json][timeout:90];
        |
        |area["name"="Toronto"]["boundary"="administrative"]->.a;
        |
        |(
        |  node["amenity"="restaurant"](area.a);
        |);
        |
        |out body geom;
      """.stripMargin

    val osmData = fetchOverpassData(overpassQuery)

    println(s"Affiche le contenu du json brut ")

    df.show(5, truncate = false)

    // === Filtrer les lignes malformées ===
    //On va supprimer les business_id , latitude et longitude nulles
    val df_valid = df.filter(
      col("business_id").isNotNull &&
      col("latitude").isNotNull &&
      col("longitude").isNotNull &&
      col("name").isNotNull
    )


    // ===== TRANSFORM =====

    println(s"Transformation des données ...")

    println("Nb données yelp : " + df_valid.count())
    //Affiche le nombre de restaurants OSM récupérés

    val osmJson = spark.read.json(spark.sparkContext.parallelize(List(osmData)))    
    val osmCount = osmJson.select(explode(col("elements"))).count()
    println(s"Nb données OSM : $osmCount restaurants")
    



    // === Fonction de calcul de distance Haversine ===
    def haversineDistance(lat1: Double, lon1: Double, lat2: Double, lon2: Double): Double = {
      val R = 6371000 // Rayon de la Terre en mètres
      val dLat = Math.toRadians(lat2 - lat1)
      val dLon = Math.toRadians(lon2 - lon1)
      val a = Math.sin(dLat / 2) * Math.sin(dLat / 2) +
              Math.cos(Math.toRadians(lat1)) * Math.cos(Math.toRadians(lat2)) *
              Math.sin(dLon / 2) * Math.sin(dLon / 2)
      val c = 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a))
      R * c
    }

    // Distance de Levenshtein brute
    def levenshteinDistance(s1: String, s2: String): Int = {
      val lenStr1 = s1.length + 1
      val lenStr2 = s2.length + 1
      val dp = Array.ofDim[Int](lenStr1, lenStr2)
      for (i <- 0 until lenStr1) dp(i)(0) = i
      for (j <- 0 until lenStr2) dp(0)(j) = j
      for (i <- 1 until lenStr1; j <- 1 until lenStr2) {
        val cost = if (s1(i - 1) == s2(j - 1)) 0 else 1
        dp(i)(j) = Seq(dp(i - 1)(j) + 1, dp(i)(j - 1) + 1, dp(i - 1)(j - 1) + cost).min
      }
      dp(lenStr1 - 1)(lenStr2 - 1)
    }

    // Distance normalisée (0 à 1) : 0 = identique, 1 = complètement différent
    def normalizedLevenshteinDistance(s1: String, s2: String): Double = {
      val s1Lower = s1.toLowerCase.trim
      val s2Lower = s2.toLowerCase.trim
      if (s1Lower == s2Lower) {
        0.0
      } else {
        val distance = levenshteinDistance(s1Lower, s2Lower)
        val maxLen = Math.max(s1Lower.length, s2Lower.length)
        if (maxLen == 0) 0.0 else distance.toDouble / maxLen
      }
    }
    
    // Enregistrer les fonctions pour l'utiliser dans Spark
    val haversineDistanceUDF = udf(haversineDistance _)
    val normalizedLevenshteinUDF = udf(normalizedLevenshteinDistance _)

    // === Parser les données OSM JSON ===
    var osmNonMatched: org.apache.spark.sql.DataFrame = spark.emptyDataFrame
    try {
      // Convertir le JSON OSM en DataFrame
      val osmJson = spark.read.json(spark.sparkContext.parallelize(List(osmData)))
      
      // Extraire les éléments (restaurants)
      val osmElements = osmJson
        .select(explode(col("elements")).alias("element"))
        .select(
          col("element.id").alias("osm_id"),
          col("element.lat").alias("osm_latitude"),
          col("element.lon").alias("osm_longitude"),
          col("element.tags.name").alias("osm_name"),
          col("element.tags.amenity").alias("osm_amenity"),
          col("element.tags.cuisine").alias("osm_cuisine") //Le type de cuisine (chinois, italien, etc. - parfois dans un tag séparé)
        )
        .filter(col("osm_latitude").isNotNull && col("osm_longitude").isNotNull && col("osm_name").isNotNull)
      
      println(s"OSM restaurants found: ${osmElements.count()}")
      osmElements.show(10, truncate = false)

      // === Jointure spatiale Yelp vs OSM ===
      
      val mergedData = df_valid
        .crossJoin(osmElements)
        .withColumn("distance_m", 
          haversineDistanceUDF(col("latitude"), col("longitude"), col("osm_latitude"), col("osm_longitude"))
        )
        .withColumn("name_similarity",
          normalizedLevenshteinUDF(col("name"), col("osm_name"))
        )
        .filter(col("distance_m") < 100) // Distance spatiale < 100m
        .filter(col("name_similarity") < 0.35) // Similarité >= 65%
        .select(
          col("business_id"),
          col("name").alias("yelp_name"),
          col("latitude").alias("yelp_latitude"),
          col("longitude").alias("yelp_longitude"),
          col("stars").alias("yelp_stars"),
          col("review_count"),
          col("osm_id"),
          col("osm_name"),
          col("osm_latitude"),
          col("osm_longitude"),
          col("distance_m"),
          col("name_similarity"),
          lit("matched").alias("match_status")
        )
        .dropDuplicates("business_id", "osm_id") // Éviter les doublons
      
      println(s"Matched restaurants (Yelp + OSM): ${mergedData.count()}")
      println("\n=== RÉSULTATS DE LA FUSION ===")
      mergedData.show(20, truncate = false)

      osmNonMatched = osmElements
      .join(mergedData, Seq("osm_id"), "left_anti")  // anti-join → garde uniquement ceux qui ne sont pas dans mergedData
      .filter(col("osm_amenity") === "restaurant")
      .select(
        col("osm_id"),
        col("osm_name"),
        col("osm_latitude"),
        col("osm_longitude"),
        col("osm_amenity"),
        col("osm_cuisine"),
        current_timestamp().alias("insert_ts"),
        lit("OSM via API Overpass").alias("source_system")
      )

    println(s"Restaurants OSM non appariés à Yelp : ${osmNonMatched.count()}")
    osmNonMatched.show(20, truncate = false)

    } catch {
      case e: Exception =>
        println("Erreur lors de la fusion : " + e.getMessage)
        e.printStackTrace()
    }

    // // === Connexion Oracle ===
    val jdbcUrl = "jdbc:oracle:thin:@//stendhal.iem:1521/enss2025"
    val connectionProperties = new java.util.Properties()
    connectionProperties.setProperty("user", "jb208860")
    connectionProperties.setProperty("password", "jb208860")
    connectionProperties.setProperty("driver", "oracle.jdbc.driver.OracleDriver")

    // // === Écriture dans Oracle ===
    try {
      osmNonMatched.write
      .mode("append")
      .jdbc(jdbcUrl, "OD_OSM_NOT_IN_YELP_TORONTO", connectionProperties)
      println("Data written to Oracle successfully.")
    } catch {
      case e: Exception =>
        println("Error writing to Oracle: " + e.getMessage)
        e.printStackTrace()
    }
  }
}
