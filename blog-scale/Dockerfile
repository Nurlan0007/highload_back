# Build the jar first:  mvn -q package -DskipTests
# Then:                 docker build -t blog-scale:1.0 .
# Docker Desktop's Kubernetes uses the same image store, so the pods find this image without a registry.
FROM eclipse-temurin:17-jre

RUN useradd --uid 10001 --no-create-home app
WORKDIR /app
COPY target/blog-scale.jar app.jar
USER 10001

# The JVM reads the container's memory LIMIT (not the node's RAM): heap = 70 % of it, the rest is metaspace,
# thread stacks, Netty/Lettuce buffers. Out of memory -> exit, so Kubernetes restarts the pod.
ENV JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=70 -XX:+ExitOnOutOfMemoryError"
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
