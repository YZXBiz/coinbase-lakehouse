# Flink session cluster for the real-time path, with the Kafka SQL connector (not bundled with Flink).
FROM flink:2.3.1-java21
ADD --chown=flink:flink \
    https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/5.1.0-2.3/flink-sql-connector-kafka-5.1.0-2.3.jar \
    /opt/flink/lib/
# Checkpoints and savepoints: a named volume shared by the jobmanager and taskmanagers takes this ownership.
USER root
RUN mkdir /flink-state && chown flink:flink /flink-state
USER flink
