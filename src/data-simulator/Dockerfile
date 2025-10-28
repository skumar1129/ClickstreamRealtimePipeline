# Use an official Python runtime as a parent image
FROM python:3.9-slim

WORKDIR /app

# Install dependencies
# We need confluent-kafka for Python Kafka client
# and boto3/botocore for the IAM auth
RUN pip install confluent-kafka boto3 botocore

# We also need the Java runtime (JRE) and the MSK IAM Auth JAR
# because the confluent-kafka library's IAM handler calls out to it.
RUN apt-get update && \
    apt-get install -y default-jre-headless curl && \
    apt-get clean

# Download the MSK IAM Auth JAR
RUN curl -o /app/aws-msk-iam-auth-1.1.0-all.jar https://github.com/aws/aws-msk-iam-auth/releases/download/v1.1.0/aws-msk-iam-auth-1.1.0-all.jar

# Set the CLASSPATH environment variable so the JVM can find the JAR
ENV CLASSPATH="/app/aws-msk-iam-auth-1.1.0-all.jar"

# Copy the local script into the container
COPY simulator.py .

# Command to run the script
CMD ["python", "simulator.py"]
