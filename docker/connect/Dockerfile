# Kafka Connect worker: the Apache Kafka image plus the plugins collected by the kafka-connect
# Maven module (`./mvnw -pl kafka-connect package`, or `make build`).
FROM apache/kafka:4.4.0

COPY kafka-connect/target/plugins /opt/connect-plugins
COPY docker/connect/connect-distributed.properties /opt/kafka/config/connect-demo.properties

EXPOSE 8083
HEALTHCHECK --interval=5s --timeout=3s --start-period=30s --retries=30 \
  CMD wget -qO- http://localhost:8083/connectors >/dev/null || exit 1
ENTRYPOINT ["/opt/kafka/bin/connect-distributed.sh", "/opt/kafka/config/connect-demo.properties"]
