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
# -XX:+UseG1GC is REQUIRED: below 1792 MB of memory the JVM silently picks SerialGC ("not a server-class machine"),
# a single-threaded stop-the-world collector. Measured in load test 1: minor pauses of 172 ms on average, full GCs of
# 1.4 s, every request thread frozen meanwhile -> Redis timeouts, pool timeouts, 503s. G1 collects concurrently
# with short pauses (target 100 ms, typically a few ms at this heap size).
ENV JAVA_TOOL_OPTIONS="-XX:+UseG1GC -XX:MaxGCPauseMillis=100 -XX:MaxRAMPercentage=70 -XX:+ExitOnOutOfMemoryError"
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
