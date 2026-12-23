
# Use Java 21 runtime
FROM eclipse-temurin:21-jre

# Set working directory inside the container
WORKDIR /app

# Copy the executable Spring Boot JAR
COPY target/zaalima-agent-orchestrator-0.0.1-SNAPSHOT.jar app.jar

# HTTP and gRPC ports
EXPOSE 8080
EXPOSE 9090

# Enable Java 21 preview features for Structured Concurrency
ENTRYPOINT ["java", "--enable-preview", "-jar", "app.jar"]
