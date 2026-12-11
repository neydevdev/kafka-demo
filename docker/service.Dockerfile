# Runtime image for every Spring Boot service. The jar is built on the host first
# (`make build` or `./mvnw package -DskipTests`), so the image build needs no Maven.
# Ubuntu-based rather than Alpine: RocksDB, the Kafka Streams state store engine in streams-app,
# needs glibc and libstdc++.
FROM eclipse-temurin:25-jre

ARG MODULE
RUN useradd --system --no-create-home app
WORKDIR /app
COPY ${MODULE}/target/${MODULE}.jar app.jar
USER app

ENV SERVER_PORT=8080
EXPOSE 8080
# The image has no curl or wget; bash can speak plain HTTP over /dev/tcp.
HEALTHCHECK --interval=5s --timeout=3s --start-period=20s --retries=20 \
  CMD ["bash", "-c", "exec 3<>/dev/tcp/127.0.0.1/8080 && printf 'GET /actuator/health HTTP/1.0\\r\\n\\r\\n' >&3 && grep -q '\"status\":\"UP\"' <&3"]
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-jar", "/app/app.jar"]
