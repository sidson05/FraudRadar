FROM apache/spark:3.5.3-python3

USER root

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Pre-bake Kafka + Postgres connectors so spark-submit works offline and restarts fast
RUN python3 -c "\
import urllib.request, os; \
jars = [ \
  'https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar', \
  'https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar', \
  'https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar', \
  'https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar', \
  'https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar', \
]; \
[urllib.request.urlretrieve(u, os.path.join('/opt/spark/jars', os.path.basename(u))) for u in jars]"

RUN mkdir -p /opt/spark-data/checkpoints /opt/spark-data/clean_transactions /evaluation

COPY . /app/spark_jobs/

ENV PYSPARK_PYTHON=python3
ENV PYSPARK_DRIVER_PYTHON=python3
ENV PYTHONPATH=/app
