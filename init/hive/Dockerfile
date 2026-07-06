FROM apache/hive:4.0.0
COPY postgresql-42.7.4.jar /opt/hive/lib/
# HMS needs S3A JARs for Iceberg table creation/commit (Spark side works, but HMS validates)
# Hadoop 3.3.6 JARs are at /opt/hadoop/share/hadoop/tools/lib/
RUN ln -sf /opt/hadoop/share/hadoop/tools/lib/hadoop-aws-3.3.6.jar /opt/hive/lib/hadoop-aws-3.3.6.jar && \
    ln -sf /opt/hadoop/share/hadoop/tools/lib/aws-java-sdk-bundle-1.12.367.jar /opt/hive/lib/aws-java-sdk-bundle-1.12.367.jar
