"""Actividad 3 (A): alertas acumuladas por sensor (complete) cada 5 s. Spark UI en http://localhost:4045"""
import os, sys
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from sparkpkg import PKG   # conector Kafka acorde a la version de PySpark
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

BOOT = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
OFFSETS = os.environ.get("STARTING_OFFSETS", "latest")   # "earliest" para incluir alertas ya guardadas

spark = (SparkSession.builder.appName("Spark-Conteo").master("local[2]")
         .config("spark.jars.packages", PKG)
         .config("spark.jars.ivy", "/opt/ivy")
         .config("spark.ui.port", "4045")
         .config("spark.sql.shuffle.partitions", "2").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

esquema = StructType([StructField("sensor_id", StringType()),
                      StructField("temperatura", DoubleType()),
                      StructField("timestamp", StringType())])

alertas = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", BOOT)
           .option("subscribe", "alertas-criticas")
           .option("startingOffsets", OFFSETS).load()
           .select(from_json(col("value").cast("string"), esquema).alias("a")).select("a.*"))

conteo = alertas.groupBy("sensor_id").count().orderBy("sensor_id")
q = (conteo.writeStream.outputMode("complete").format("console")
     .option("truncate", "false").trigger(processingTime="5 seconds").start())
print("Spark UI: http://localhost:4045 (pestaña Structured Streaming)", flush=True)
q.awaitTermination()
