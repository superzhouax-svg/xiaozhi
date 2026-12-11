# Stage 1: Build bootJar
FROM eclipse-temurin:21-jdk-alpine AS builder
WORKDIR /workspace

COPY gradlew settings.gradle.kts build.gradle.kts gradle.properties ./
COPY gradle ./gradle
COPY xiaozhi-common ./xiaozhi-common
COPY xiaozhi-dao ./xiaozhi-dao
COPY xiaozhi-service ./xiaozhi-service
COPY xiaozhi-web ./xiaozhi-web

RUN chmod +x ./gradlew && ./gradlew :xiaozhi-web:bootJar -x test --no-daemon

# Stage 2: Minimal JRE 21 Runtime
FROM eclipse-temurin:21-jre-alpine
WORKDIR /app

RUN addgroup -S xiaozhi && adduser -S xiaozhi -G xiaozhi
COPY --from=builder /workspace/xiaozhi-web/build/libs/xiaozhi-web-*.jar /app/app.jar

USER xiaozhi
EXPOSE 8080

ENV JAVA_OPTS="-Xms256m -Xmx512m"
ENTRYPOINT ["sh", "-c", "java $JAVA_OPTS -jar /app/app.jar"]
