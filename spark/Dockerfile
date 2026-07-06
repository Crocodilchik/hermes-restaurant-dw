# =============================================================================
# Spark 3.5 + Iceberg + Kafka + Hadoop AWS
# Based on official Apache Spark Python image
# =============================================================================
FROM apache/spark:3.5.1

USER root

# Download all required JARs directly to /opt/spark/jars/ (classpath)
# Iceberg, Hadoop AWS, AWS SDK, Kafka connector + clients
# NOTE: apache/spark:3.5.1 bundles Hadoop 3.3.4 — use matching 3.3.4 hadoop-aws
# to avoid NoSuchMethodError from version mismatch.
RUN cd /opt/spark/jars && \
    curl -sSLO https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.8.1/iceberg-spark-runtime-3.5_2.12-1.8.1.jar && \
    curl -sSLO https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar && \
    curl -sSLO https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.367/aws-java-sdk-bundle-1.12.367.jar && \
    curl -sSLO https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.1/spark-sql-kafka-0-10_2.12-3.5.1.jar && \
    curl -sSLO https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.5.1/kafka-clients-3.5.1.jar && \
    curl -sSLO https://repo1.maven.org/maven2/org/apache/spark/spark-streaming-kafka-0-10_2.12/3.5.1/spark-streaming-kafka-0-10_2.12-3.5.1.jar && \
    curl -sSLO https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.1/spark-token-provider-kafka-0-10_2.12-3.5.1.jar && \
    curl -sSLO https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.12.0/commons-pool2-2.12.0.jar && \
    chmod 644 *.jar

USER spark
