# syntax=docker/dockerfile:1
# One Dockerfile for the three services: docker build --build-arg SERVICE=order-service .

FROM eclipse-temurin:21-jdk AS build
ARG SERVICE
WORKDIR /workspace
COPY . .
# Tests run in CI, not inside the image build. The cache is locked because Compose builds the services in parallel.
RUN --mount=type=cache,target=/root/.m2,sharing=locked \
    ./mvnw -B -q package -DskipTests -pl "${SERVICE}" -am \
    && mv "${SERVICE}/target/${SERVICE}.jar" app.jar

FROM eclipse-temurin:21-jre-alpine
WORKDIR /app
RUN addgroup -S -g 10001 app && adduser -S -u 10001 -G app app
COPY --from=build /workspace/app.jar app.jar
USER app
ENV JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=75 -XX:+ExitOnOutOfMemoryError"
ENTRYPOINT ["java", "-jar", "app.jar"]
