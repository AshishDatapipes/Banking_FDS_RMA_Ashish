FROM apache/flink:2.2.1

USER root

# Kafka connector
COPY lib/flink-connector-kafka-5.0.0-2.2.jar /opt/flink/lib/

# Iceberg runtime
COPY lib/iceberg-flink-runtime-2.2-1.12.0.jar /opt/flink/lib/

# Iceberg AWS dependencies for S3-compatible RustFS storage
COPY lib/iceberg-aws-bundle-1.12.0.jar /opt/flink/lib/

# Kafka connector runtime dependencies
COPY lib/kafka-deps/*.jar /opt/flink/lib/

# Hadoop and XML dependencies for Iceberg REST and S3 integration
COPY deps/*.jar /opt/flink/lib/

# Ensure Flink can access the libraries
RUN chown flink:flink /opt/flink/lib/*.jar

USER flink
