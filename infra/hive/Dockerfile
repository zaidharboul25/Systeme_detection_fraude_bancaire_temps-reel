FROM fraud-hbase:2.5.8-hadoop3 AS hbase-dist

FROM apache/hive:4.0.0

USER root

# Official apache/hive:4.0.0 ships hive-hbase-handler-4.0.0.jar without HBase 2.5.8 client runtime JARs
# and runs hiveserver2 with --skiphbasecp. Copy the exact HBase 2.5.8 `hbase mapredcp` shaded JARs
# (excluding duplicate slf4j bindings) into /opt/hive/lib and /opt/hive/auxlib.
RUN mkdir -p /opt/hive/auxlib /home/hive/.beeline && chown -R hive:hive /home/hive

COPY --from=hbase-dist \
    /opt/hbase/lib/shaded-clients/hbase-shaded-mapreduce-2.5.8-hadoop3.jar \
    /opt/hbase/lib/client-facing-thirdparty/audience-annotations-0.13.0.jar \
    /opt/hbase/lib/client-facing-thirdparty/htrace-core4-4.1.0-incubating.jar \
    /opt/hbase/lib/client-facing-thirdparty/opentelemetry-api-1.15.0.jar \
    /opt/hbase/lib/client-facing-thirdparty/opentelemetry-context-1.15.0.jar \
    /opt/hbase/lib/client-facing-thirdparty/opentelemetry-semconv-1.15.0-alpha.jar \
    /opt/hive/auxlib/

RUN cp /opt/hive/auxlib/*.jar /opt/hive/lib/ \
    && chown -R hive:hive /opt/hive/auxlib /opt/hive/lib

COPY hbase-site.xml /opt/hive/conf/hbase-site.xml
RUN chown hive:hive /opt/hive/conf/hbase-site.xml

ENV HIVE_AUX_JARS_PATH=/opt/hive/auxlib

USER hive
