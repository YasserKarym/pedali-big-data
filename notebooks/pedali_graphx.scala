{
  import org.apache.spark.graphx.{Edge, Graph}
  import org.apache.spark.graphx.lib.ShortestPaths
  import org.apache.spark.sql.expressions.Window
  import org.apache.spark.sql.functions._
  import spark.implicits._

  val hadoop = sc.hadoopConfiguration
  hadoop.set("fs.s3a.endpoint", "http://minio:9000")
  hadoop.set("fs.s3a.path.style.access", "true")
  hadoop.set("fs.s3a.connection.ssl.enabled", "false")
  hadoop.set(
    "fs.s3a.aws.credentials.provider",
    "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
  )
  hadoop.set("fs.s3a.access.key", sys.env("MINIO_ROOT_USER"))
  hadoop.set("fs.s3a.secret.key", sys.env("MINIO_ROOT_PASSWORD"))

  spark.conf.set("spark.sql.shuffle.partitions", "4")

  val basePath = "s3a://lake/gold/graph_analysis"
  val inputPath = s"$basePath/input"
  val metricsPath = s"$basePath/graphx_station_metrics"
  val pathsOutput = s"$basePath/graphx_shortest_paths"

  val stations = spark.read.parquet(s"$inputPath/vertices")
    .select("id", "name", "city", "capacity", "zone_type")
    .withColumn("vertex_id", row_number().over(Window.orderBy("id")).cast("long"))
    .cache()

  val routes = spark.read.parquet(s"$inputPath/edges")
    .groupBy("src", "dst")
    .agg(sum("trip_count").alias("trip_count"))

  val sourceIds = stations.select(
    col("id").alias("src"),
    col("vertex_id").alias("src_id")
  )

  val destinationIds = stations.select(
    col("id").alias("dst"),
    col("vertex_id").alias("dst_id")
  )

  val vertexRdd = stations.select("vertex_id", "id")
    .as[(Long, String)].rdd

  val edgeRdd = routes.join(sourceIds, Seq("src"))
    .join(destinationIds, Seq("dst"))
    .select("src_id", "dst_id", "trip_count")
    .as[(Long, Long, Long)].rdd
    .map { case (src, dst, count) => Edge(src, dst, count) }

  val stationGraph = Graph(vertexRdd, edgeRdd, "").cache()

  println(s"Sommets GraphX : ${stationGraph.vertices.count()}")
  println(s"Liaisons orientées GraphX : ${stationGraph.edges.count()}")

  val inDegree = stationGraph.inDegrees.toDF("vertex_id", "in_degree")
  val outDegree = stationGraph.outDegrees.toDF("vertex_id", "out_degree")

  val rankStart = System.nanoTime()
  val ranks = stationGraph.staticPageRank(10, 0.15)
    .vertices.toDF("vertex_id", "pagerank")
    .cache()

  val rankCount = ranks.count()
  val rankSeconds = (System.nanoTime() - rankStart) / 1e9
  println(s"Scores GraphX : $rankCount")
  println(f"Temps GraphX, calcul et matérialisation : $rankSeconds%.3f s")

  val components = stationGraph.connectedComponents()
    .vertices.toDF("vertex_id", "component_id")

  val metrics = stations.drop("zone_type")
    .join(inDegree, Seq("vertex_id"), "left")
    .join(outDegree, Seq("vertex_id"), "left")
    .join(ranks, Seq("vertex_id"))
    .join(components, Seq("vertex_id"))
    .na.fill(0L, Seq("in_degree", "out_degree"))
    .cache()

  val componentCount = metrics.select("component_id").distinct().count()
  println(s"Composantes connexes : $componentCount")
  metrics.orderBy(desc("pagerank"), asc("id")).show(10, false)

  val metricsTarget = new org.apache.hadoop.fs.Path(metricsPath)
  val objectStore = metricsTarget.getFileSystem(hadoop)

  if (objectStore.exists(metricsTarget)) {
    println(s"Métriques GraphX déjà présentes dans : $metricsPath")
  } else {
    metrics.write.mode("errorifexists").parquet(metricsPath)
    println(s"Métriques GraphX écrites dans : $metricsPath")
  }

  val referenceOrder = Window.partitionBy("city")
    .orderBy(desc("capacity"), asc("id"))

  val references = stations
    .filter(col("zone_type") === "gare")
    .withColumn("reference_order", row_number().over(referenceOrder))
    .filter(col("reference_order") <= 2)
    .select(
      col("city"),
      col("vertex_id").alias("ref_vertex_id"),
      col("id").alias("ref_id"),
      col("name").alias("ref_name")
    )
    .cache()

  println("Gares de référence :")
  references.orderBy("city", "ref_id").show(20, false)

  val referenceIds = references
    .select("ref_vertex_id").as[Long].collect().toSeq
  require(referenceIds.nonEmpty, "Aucune gare de référence trouvée.")

  val reachableDistances = ShortestPaths.run(stationGraph, referenceIds)
    .vertices
    .flatMap { case (sourceId, distances) =>
      distances.iterator.map { case (referenceId, hops) =>
        (sourceId, referenceId, hops)
      }
    }
    .toDF("vertex_id", "ref_vertex_id", "hops")

  val shortestPaths = stations.select("vertex_id", "id", "name", "city")
    .join(references, Seq("city"))
    .join(reachableDistances, Seq("vertex_id", "ref_vertex_id"), "left")
    .select("city", "id", "name", "ref_id", "ref_name", "hops")
    .cache()

  println("Accessibilité par ville et gare de référence :")
  shortestPaths.groupBy("city", "ref_id", "ref_name")
    .agg(
      count(lit(1)).alias("stations"),
      count("hops").alias("reachable_stations"),
      max("hops").alias("max_hops")
    )
    .orderBy("city", "ref_id")
    .show(20, false)

  val pathsTarget = new org.apache.hadoop.fs.Path(pathsOutput)

  if (objectStore.exists(pathsTarget)) {
    println(s"Plus courts chemins déjà présents dans : $pathsOutput")
  } else {
    shortestPaths.write.mode("errorifexists").partitionBy("city").parquet(pathsOutput)
    println(s"Plus courts chemins écrits dans : $pathsOutput")
  }
}