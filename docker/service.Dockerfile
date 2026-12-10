# Runtime image for every Spring Boot service. The jar is built on the host first
# (`make build` or `./mvnw package -DskipTests`), so the image build needs no Maven.
FROM eclipse-temurin:25-jre-alpine

ARG MODULE
RUN addgroup -S app && adduser -S app -G app
WORKDIR /app
COPY ${MODULE}/target/${MODULE}.jar app.jar
USER app

ENV SERVER_PORT=8080
EXPOSE 8080
HEALTHCHECK --interval=5s --timeout=3s --start-period=20s --retries=20 \
  CMD wget -qO- http://localhost:8080/actuator/health | grep -q '"status":"UP"' || exit 1
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-jar", "/app/app.jar"]
