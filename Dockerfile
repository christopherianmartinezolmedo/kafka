FROM python:3.11-slim
RUN apt-get update -qq && apt-get install -y -qq --no-install-recommends default-jre-headless procps >/dev/null \
    && rm -rf /var/lib/apt/lists/*
COPY requirements.txt /tmp/requirements.txt
RUN pip install -q --default-timeout=120 --retries 10 -r /tmp/requirements.txt
# Precarga el conector Kafka de Spark en la imagen (para presentar sin depender de internet)
RUN python -c "from pyspark.sql import SparkSession; \
SparkSession.builder.master('local[1]').config('spark.jars.packages','org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3').config('spark.jars.ivy','/opt/ivy').getOrCreate().stop()"
WORKDIR /work
