# One image for both YARN workers and the Spark client, so Java and Python always match.
FROM apache/hadoop:3.5.0
USER root
ARG SPARK_VERSION=3.5.9
ARG ICEBERG_VERSION=1.10.1
RUN apt-get update \
 && apt-get install -y --no-install-recommends curl ca-certificates procps \
 && rm -rf /var/lib/apt/lists/*
RUN curl -fsSL https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop3.tgz \
    | tar -xz -C /opt \
 && ln -s /opt/spark-${SPARK_VERSION}-bin-hadoop3 /opt/spark
RUN curl -fsSL -o /opt/spark/jars/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar \
    https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3-pip \
 && rm -rf /var/lib/apt/lists/* \
 && pip3 install --no-cache-dir --break-system-packages psycopg2-binary pytest dbt-core dbt-spark
# Data-quality checks (Step 11): pinned, no [spark] extra because pyspark comes from /opt/spark.
# The import test fails the build right away if it clashes with dbt.
RUN pip3 install --no-cache-dir --break-system-packages "great_expectations==1.25.0" "numpy<2" \
 && python3 -c "import great_expectations, dbt.version; print('GX', great_expectations.__version__)"
ENV SPARK_HOME=/opt/spark \
    PATH=/opt/spark/bin:$PATH \
    PYSPARK_PYTHON=python3
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip
RUN pip3 install --no-cache-dir --break-system-packages "confluent-kafka==2.6.1" && python3 -c "import confluent_kafka; print('ck', confluent_kafka.version())"
RUN python3 -c "import urllib.request as u; b='https://repo1.maven.org/maven2/'; [u.urlretrieve(b+p, '/opt/spark/jars/'+p.split('/')[-1]) for p in ['org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.9/spark-sql-kafka-0-10_2.12-3.5.9.jar','org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.9/spark-token-provider-kafka-0-10_2.12-3.5.9.jar','org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar','org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar']]" && ls /opt/spark/jars | grep -E "kafka|pool2"
ENV GX_ANALYTICS_ENABLED=false
USER hadoop
