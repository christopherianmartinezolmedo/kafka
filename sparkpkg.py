"""Coordenada Maven del conector Kafka de Spark segun la version de PySpark instalada (3.5 -> Scala 2.12, 4.x -> 2.13)."""
import pyspark
SCALA = "2.13" if int(pyspark.__version__.split(".")[0]) >= 4 else "2.12"
PKG = f"org.apache.spark:spark-sql-kafka-0-10_{SCALA}:{pyspark.__version__}"
