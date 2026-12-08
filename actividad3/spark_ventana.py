"""Actividad 3 (B): temperatura media por sensor, ventana de 30 s cada 10 s, watermark 30 s. Spark UI en http://localhost:4046"""
import os, sys
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from sparkpkg import PKG   # conector Kafka acorde a la version de PySpark
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, window, avg, round as fround
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

BOOT = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
OFFSETS = os.environ.get("STARTING_OFFSETS", "latest")

spark = (SparkSession.builder.appName("Spark-Ventana").master("local[2]")
         .config("spark.jars.packages", PKG)
         .config("spark.jars.ivy", "/opt/ivy")
         .config("spark.ui.port", "4046")
         .config("spark.sql.shuffle.partitions", "2").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

esquema = StructType([StructField("sensor_id", StringType()),
                      StructField("temperatura", DoubleType()),
                      StructField("timestamp", StringType())])

alertas = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", BOOT)
           .option("subscribe", "alertas-criticas")
           .option("startingOffsets", OFFSETS).load()
           .select(from_json(col("value").cast("string"), esquema).alias("a")).select("a.*")
           .withColumn("ts", to_timestamp("timestamp")))      # tiempo del evento = timestamp del mensaje

ventana = (alertas.withWatermark("ts", "30 seconds")
           .groupBy(window("ts", "30 seconds", "10 seconds"), "sensor_id")
           .agg(fround(avg("temperatura"), 2).alias("temp_media")))
q = (ventana.writeStream.outputMode("update").format("console")
     .option("truncate", "false").trigger(processingTime="5 seconds").start())
print("Spark UI: http://localhost:4046 (pestaña Structured Streaming)", flush=True)
q.awaitTermination()
