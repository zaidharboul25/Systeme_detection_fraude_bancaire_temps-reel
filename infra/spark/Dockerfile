FROM apache/spark:3.5.3-scala2.12-java11-python3-ubuntu

USER root

ARG SPARK_VERSION=3.5.3
ARG SCALA_BINARY_VERSION=2.12
ARG KAFKA_CLIENTS_VERSION=3.4.1
ARG COMMONS_POOL2_VERSION=2.11.1
ARG MAVEN_BASE=https://repo1.maven.org/maven2

ENV SPARK_HOME=/opt/spark \
    PATH=/opt/spark/bin:/opt/spark/sbin:${PATH} \
    PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3

# Install curl + Python happybase/kafka/numpy (for Spark MLlib), and pre-bundle Spark Kafka 0-10 connector JARs
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates netcat-openbsd \
    && pip3 install --no-cache-dir happybase==1.2.0 kafka-python-ng==2.2.3 numpy==1.24.4 xgboost-cpu==2.1.4 \
    && curl -fsSL "${MAVEN_BASE}/org/apache/spark/spark-sql-kafka-0-10_${SCALA_BINARY_VERSION}/${SPARK_VERSION}/spark-sql-kafka-0-10_${SCALA_BINARY_VERSION}-${SPARK_VERSION}.jar" \
        -o "${SPARK_HOME}/jars/spark-sql-kafka-0-10_${SCALA_BINARY_VERSION}-${SPARK_VERSION}.jar" \
    && curl -fsSL "${MAVEN_BASE}/org/apache/spark/spark-token-provider-kafka-0-10_${SCALA_BINARY_VERSION}/${SPARK_VERSION}/spark-token-provider-kafka-0-10_${SCALA_BINARY_VERSION}-${SPARK_VERSION}.jar" \
        -o "${SPARK_HOME}/jars/spark-token-provider-kafka-0-10_${SCALA_BINARY_VERSION}-${SPARK_VERSION}.jar" \
    && curl -fsSL "${MAVEN_BASE}/org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar" \
        -o "${SPARK_HOME}/jars/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar" \
    && curl -fsSL "${MAVEN_BASE}/org/apache/commons/commons-pool2/${COMMONS_POOL2_VERSION}/commons-pool2-${COMMONS_POOL2_VERSION}.jar" \
        -o "${SPARK_HOME}/jars/commons-pool2-${COMMONS_POOL2_VERSION}.jar" \
    && mkdir -p /workspace /tmp/spark-events /tmp/ivy2 \
    && chmod -R 777 /workspace /tmp/spark-events /tmp/ivy2 \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf

WORKDIR /workspace
CMD ["sleep", "infinity"]
