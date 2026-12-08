# BASE por defecto: python:3.11-slim (instala Java y PySpark). Se puede reutilizar otra imagen que ya los tenga:
#   SPARK_BASE=mi-imagen-con-pyspark docker compose build
ARG BASE=python:3.11-slim
FROM ${BASE}
RUN which java >/dev/null 2>&1 || (apt-get update -qq && apt-get install -y -qq --no-install-recommends default-jre-headless procps >/dev/null && rm -rf /var/lib/apt/lists/*)
COPY requirements.txt /tmp/requirements.txt
RUN pip install -q --default-timeout=120 --retries 10 -r /tmp/requirements.txt
# Precarga el conector Kafka de Spark en la imagen (para presentar sin depender de internet)
COPY sparkpkg.py /tmp/sparkpkg.py
RUN python -c "import sys; sys.path.insert(0,'/tmp'); from sparkpkg import PKG; \
from pyspark.sql import SparkSession; \
SparkSession.builder.master('local[1]').config('spark.jars.packages',PKG).config('spark.jars.ivy','/opt/ivy').getOrCreate().stop()"
WORKDIR /work
