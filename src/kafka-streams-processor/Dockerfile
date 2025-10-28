# --- Stage 1: Build ---
# Use an official Maven image with OpenJDK 11 to build the JAR
FROM maven:3.8.4-openjdk-11 AS builder

# Set the working directory
WORKDIR /app

# Copy the pom.xml and download dependencies
COPY pom.xml .
RUN mvn dependency:go-offline

# Copy the source code and build the application
COPY src ./src
RUN mvn clean package

# --- Stage 2: Runtime ---
# Use a slim OpenJDK 11 runtime image
FROM openjdk:11-jre-slim

WORKDIR /app

# Copy the built fat JAR from the builder stage
COPY --from=builder /app/target/clickstream-processor-1.0-SNAPSHOT.jar ./app.jar

# Command to run the application
# We'll fetch the AWS MSK IAM Auth library at runtime
# This is required for IAM authentication with MSK
RUN curl -o /app/aws-msk-iam-auth-1.1.0-all.jar https://github.com/aws/aws-msk-iam-auth/releases/download/v1.1.0/aws-msk-iam-auth-1.1.0-all.jar

# Set the classpath to include both our app and the auth jar
ENV CLASSPATH="/app/app.jar:/app/aws-msk-iam-auth-1.1.0-all.jar"

# Run the Java application
CMD ["java", "-cp", CLASSPATH, "com.example.streams.ClickstreamProcessor"]
