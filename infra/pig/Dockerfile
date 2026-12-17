FROM apache/hadoop:3.3.6

USER root
ARG PIG_VERSION=0.17.0
ARG PARQUET_PIG_VERSION=1.10.1
ENV PIG_VERSION=${PIG_VERSION} \
    PIG_HOME=/opt/pig \
    HADOOP_HOME=/opt/hadoop \
    HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop \
    PIG_CLASSPATH=/opt/hadoop/etc/hadoop \
    PATH=/opt/pig/bin:${PATH}

RUN curl -fsSL "https://archive.apache.org/dist/pig/pig-${PIG_VERSION}/pig-${PIG_VERSION}.tar.gz" \
        -o /tmp/pig.tar.gz \
    && mkdir -p "${PIG_HOME}" \
    && tar -xzf /tmp/pig.tar.gz -C "${PIG_HOME}" --strip-components=1 \
    && curl -fsSL "https://repo1.maven.org/maven2/org/apache/parquet/parquet-pig-bundle/${PARQUET_PIG_VERSION}/parquet-pig-bundle-${PARQUET_PIG_VERSION}.jar" \
        -o "${PIG_HOME}/lib/parquet-pig-bundle-${PARQUET_PIG_VERSION}.jar" \
    && rm -rf /tmp/pig.tar.gz "${PIG_HOME}/docs" "${PIG_HOME}/tutorial" \
    && chown -R hadoop:users "${PIG_HOME}"

USER hadoop
WORKDIR /workspace
