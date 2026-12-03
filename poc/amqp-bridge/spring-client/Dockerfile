# Spring Boot comparison client for the AMQP bridge POC.
# Build: docker buildx build --platform linux/amd64 -t <image> poc/amqp-bridge/spring-client
FROM maven:3-eclipse-temurin-17 AS build
WORKDIR /src
COPY pom.xml ./
RUN mvn -q -B dependency:go-offline
COPY src ./src
RUN mvn -q -B -DskipTests package

FROM eclipse-temurin:17-jre
COPY --from=build /src/target/spring-client.jar /app/spring-client.jar
USER 65532:65532
# /tmp is a writable emptyDir in the Job, because the root filesystem is read-only.
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-Djava.io.tmpdir=/tmp", "-jar", "/app/spring-client.jar"]
