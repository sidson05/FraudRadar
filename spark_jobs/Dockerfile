FROM python:3.11-slim

WORKDIR /app

RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Pre-bake Kafka + Postgres connectors into PySpark's jars directory
RUN python3 -c "\
import urllib.request, os, pyspark; \
jars_dir = os.path.join(os.path.dirname(pyspark.__file__), 'jars'); \
jars = [ \
  'https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar', \
  'https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar', \
  'https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar', \
  'https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar', \
  'https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar', \
]; \
[urllib.request.urlretrieve(u, os.path.join(jars_dir, os.path.basename(u))) for u in jars]" \
    && mkdir -p /opt/spark/bin /opt/spark-data/checkpoints /opt/spark-data/clean_transactions /evaluation \
    && ln -sf /usr/local/bin/spark-submit /opt/spark/bin/spark-submit

COPY . /app/spark_jobs/

ENV PYSPARK_PYTHON=python3
ENV PYSPARK_DRIVER_PYTHON=python3
ENV PYTHONPATH=/app
