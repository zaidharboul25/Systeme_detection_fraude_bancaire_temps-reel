FROM eclipse-temurin:11-jre-jammy

ARG HBASE_VERSION=2.5.8
ENV HBASE_VERSION=${HBASE_VERSION} \
    HBASE_HOME=/opt/hbase \
    PATH=/opt/hbase/bin:${PATH} \
    HBASE_HEAPSIZE=512M

RUN apt-get update && apt-get install -y --no-install-recommends \
        curl ca-certificates procps netcat-openbsd socat python3 \
    && curl -fsSL "https://archive.apache.org/dist/hbase/${HBASE_VERSION}/hbase-${HBASE_VERSION}-hadoop3-bin.tar.gz" \
        -o /tmp/hbase.tar.gz \
    && mkdir -p "${HBASE_HOME}" /data/hbase /data/zookeeper \
    && tar -xzf /tmp/hbase.tar.gz -C "${HBASE_HOME}" --strip-components=1 \
    && rm -f /tmp/hbase.tar.gz "${HBASE_HOME}/docs" -rf \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

COPY hbase-site.xml /opt/hbase/conf/hbase-site.xml
COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh

EXPOSE 2181 9090 9095 16000 16010 16020 16030

ENTRYPOINT ["/entrypoint.sh"]
