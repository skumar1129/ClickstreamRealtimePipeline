# Real-Time AWS Clickstream Pipeline (MSK, Kafka Streams, Redis)

This project provisions a high-throughput, low-latency data pipeline on AWS using managed services. It is designed to ingest 5,000+ events/second (scaling to 10k+) from a simulated clickstream, process events in real-time using Kafka Streams for sliding-window aggregations, and serve these metrics to a live Superset dashboard via ElastiCache for Redis.

The architecture is built to meet sub-200ms end-to-end processing latency and sub-45ms query latency from the serving layer.

## Architecture Diagram (Mermaid)
```mermaid
graph TD
    subgraph "User / Client"
        U[User] -->|Queries| ALB
        S[Other Service] -->|Triggers| ALB
    end

    subgraph "AWS VPC (Private Subnets)"
        subgraph "Ingestion (Fargate)"
            SIM["Data Simulator (Python)"]
        end
        
        subgraph "Streaming (MSK)"
            MSK[Amazon MSK Cluster]
            T1["clickstream_raw (Topic)"]
            T2["metrics_sliding_window (Topic)"]
            T3["processing_dlq (Topic)"]
        end

        subgraph "Processing (Fargate)"
            KS["Kafka Streams Processor (Java)"]
        end

        subgraph "Serving Layer (ElastiCache)"
            RED[ElastiCache for Redis Cluster]
        end

        subgraph "Alerting (Fargate)"
            API["FastAPI Metrics/Alerts (Python)"]
        end

        subgraph "BI Dashboard (Fargate)"
            SUP[Apache Superset]
        end
        
        subgraph "BI Metadata (RDS)"
            RDS[RDS PostgreSQL]
        end
    end

    subgraph "AWS VPC (Public Subnets)"
        ALB[Application Load Balancer]
        NAT[NAT Gateway]
    end

    subgraph "AWS Services"
        ECR["ECR (Container Images)"]
        CW["CloudWatch (Logs & Metrics)"]
        S3["S3 (Logs)"]
        EP[VPC Endpoints]
    end
    
    %% Data Flow
    SIM -->|Writes events| T1
    T1 -->|Consumes| KS
    KS -->|"Aggregates (Sliding Window)"| KS
    KS -- Writes --> RED
    KS -- Errors --> T3
    
    %% Query Flow
    ALB -->|HTTP/S| SUP
    ALB -->|HTTP/S| API
    SUP -- Queries --> RED
    SUP -- Metadata --> RDS
    API -- Queries --> RED
    
    %% Service Dependencies
    KS -- Logs --> CW
    SIM -- Logs --> CW
    API -- Logs --> CW
    SUP -- Logs --> CW
    MSK -- Logs --> CW & S3
    
    KS -- Pulls Image --> ECR
    SIM -- Pulls Image --> ECR
    API -- Pulls Image --> ECR
    SUP -- Pulls Image --> ECR
    
    KS -- Egress --> NAT
    ECR -.-> EP
    S3 -.-> EP
```

## Key Components

- **Amazon MSK (Managed Streaming for Kafka)**: The core streaming backbone. Deployed with multiple brokers across Availability Zones for HA. Topics are highly partitioned to enable parallel processing, key to achieving 5k+ events/sec.

- **ECS on Fargate**: Hosts all our containerized applications:

    - **Data Simulator**: A Python script that simulates high-throughput clickstream data and produces it to Kafka.

    - **Kafka Streams Processor**: A Java application that consumes the raw clickstream, performs stateful sliding-window aggregations (e.g., "clicks per minute over last 5 minutes"), and writes results to Redis. It's configured for Exactly-Once Semantics (EOS) to prevent duplicates.

    - **FastAPI Alerting API**: A lightweight Python API that reads metrics from Redis to serve to other services or trigger alerts (e.g., to SNS, not shown).

    - **Apache Superset**: The BI dashboard tool. It runs on Fargate and connects to Redis (using a Superset-Redis connector) for live-updating charts and to RDS for its own application metadata.

- **Amazon ElastiCache for Redis**: The low-latency serving layer. It stores the aggregated metrics from Kafka Streams. Its sub-millisecond read times are critical for achieving the <45ms dashboard query latency.

- **Amazon RDS (PostgreSQL)**: Provides the metadata database required by Apache Superset to store its configuration, users, and dashboard definitions.

- **Networking (VPC)**: A secure VPC isolates all components. Services run in private subnets, with no direct internet access. A NAT Gateway allows outbound traffic (e.g., pulling container images), and an Application Load Balancer (ALB) provides a secure public entry point for the Superset and FastAPI UIs.

## Performance & Reliability Highlights

This architecture is explicitly designed to meet the specified SLOs:

- **5k+ EPS / 10k+ Bursts**: Achieved by:

    1. **MSK**: Using sufficient broker types (e.g., `kafka.m5.xlarge`) and a high partition count (e.g., 24+) for the input topic.

    2. **Kafka Streams**: Running the Fargate service with a task count equal to the partition count, allowing full parallel consumption.

    3. **Fargate Auto-Scaling**: The processor service is configured to scale out automatically based on CPU load or Kafka consumer lag, seamlessly handling bursts.

- **< 200ms E2E Latency**: This is primarily the time from event arrival at MSK to the metric being written to Redis. This is achieved by:

    1. **Kafka Streams**: Processing events in memory with highly optimized state stores.

    2. **ElastiCache (Redis)**: Sub-millisecond write latency.

    3. **Network**: All services are in the same VPC, minimizing network hop time.

- **< 45ms Query Latency**: ElastiCache for Redis is designed for this. Queries from Superset or the FastAPI app will be exceptionally fast.

- **99.99% Uptime**: All services (MSK, Fargate, ElastiCache, RDS) are managed by AWS and deployed in a multi-AZ configuration for high availability.

- **< 0.05% Error Rate**:

    1. **Deduplication**: Kafka Streams is configured for `processing.guarantee="exactly_once_v2"`, which prevents duplicate processing within the stream.

    2. **Retry Handling**: The processor's Redis client implements an exponential backoff retry policy.

    3. **DLQ (Dead Letter Queue)**: Events that fail processing or writing to Redis after all retries are forwarded to the `processing_dlq` topic for later analysis, ensuring no data is silently lost.

## Repository Structure
```
.
├── terraform/                # All infrastructure as code
│   ├── main.tf               # Root module, providers
│   ├── vpc.tf                # VPC, Subnets, NAT, Endpoints
│   ├── security_groups.tf    # Service-to-service communication rules
│   ├── msk.tf                # MSK Cluster and Topics
│   ├── elasticache.tf        # Redis Cluster
│   ├── rds.tf                # PostgreSQL DB for Superset
│   └── ecs.tf                # ECR, ECS Cluster, Task Defs, Services
│
├── src/                      # Application source code
│   ├── kafka-streams-processor/
│   │   ├── src/main/java/com/example/streams/ClickstreamProcessor.java
│   │   ├── pom.xml
│   │   └── Dockerfile
│   │
│   ├── data-simulator/
│   │   ├── simulator.py
│   │   └── Dockerfile
│   │
│   └── alerting-api/
│       ├── main.py
│       └── Dockerfile
│
└── README.md                 # This file
```

## Setup Instructions

#### Prerequisites:

- AWS CLI configured with appropriate permissions.

- Terraform installed.

- Docker installed.

- An AWS ECR repository for Apache Superset (or use a public image). This guide assumes you will build and push the other app images.

#### 1. Provision Infrastructure (Terraform)
```
cd terraform
terraform init
terraform apply -auto-approve
```


This will take 15-20 minutes as MSK and RDS clusters are provisioned. Note the outputs, especially the ECR repository URLs.

#### 2. Build and Push Docker Images

Replace `<aws_account_id>`, `<region>`, and `<repo_name>` with your specific values from the Terraform output.
```
# Authenticate Docker with ECR
aws ecr get-login-password --region <region> | docker login --username AWS --password-stdin <aws_account_id>.dkr.ecr.<region>.amazonaws.com

# Build and push Kafka Streams Processor
cd ../src/kafka-streams-processor
# Build the Java JAR
mvn clean package
# Build and push the image
docker build -t <aws_account_id>.dkr.ecr.<region>[.amazonaws.com/](https://.amazonaws.com/)<processor_repo_name>:latest .
docker push <aws_account_id>.dkr.ecr.<region>[.amazonaws.com/](https://.amazonaws.com/)<processor_repo_name>:latest

# Build and push Data Simulator
cd ../data-simulator
docker build -t <aws_account_id>.dkr.ecr.<region>[.amazonaws.com/](https://.amazonaws.com/)<simulator_repo_name>:latest .
docker push <aws_account_id>.dkr.ecr.<region>[.amazonaws.com/](https://.amazonaws.com/)<simulator_repo_name>:latest

# Build and push Alerting API
cd ../alerting-api
docker build -t <aws_account_id>.dkr.ecr.<region>[.amazonaws.com/](https://.amazonaws.com/)<api_repo_name>:latest .
docker push <aws_account_id>.dkr.ecr.<region>[.amazonaws.com/](https://.amazonaws.com/)<api_repo_name>:latest
```


**Note on Superset**: The `ecs.tf` file assumes you are using the official `apache/superset:latest` image from Docker Hub. If you need a custom build, you would create an ECR repo for it and push your image there, updating the `image` in the `superset-task-definition` resource.

#### 3. Start Services

The Terraform `apply` command already created the ECS Services. By default, their desired count is set to `0` or `1`. The data simulator, in particular, is set to 0. You must update the services to start them and trigger the data flow.
```
# Update the Data Simulator to start 1 task
aws ecs update-service --cluster <cluster_name> --service simulator-service --desired-count 1

# Ensure the Kafka Streams processor is running (TF sets this to 1, but you can scale it)
# Scale it to match your topic partition count for max throughput
aws ecs update-service --cluster <cluster_name> --service streams-processor-service --desired-count 3 # e.g., for 3 partitions

# Superset and FastAPI services should already be running (desired_count = 1)
```


#### 4. Configure Superset

1. Find the public DNS name of your Application Load Balancer from the Terraform outputs.

2. Access http://<alb_dns_name> in your browser. This will load the Superset UI.

3. Log in (default admin/admin, set up in `ecs.tf` env vars - **CHANGE THIS** in production).

4. Install the Redis connector: You may need to shell into the running Superset container to run `pip install redis superset-redis`. A better production approach is to build a custom Superset Docker image with this pre-installed.

5. Add a new Database:

    - **Type**: Redis

    - **URI**: `redis://<redis_primary_endpoint_from_tf_output>:6379/0`

6. You can now create Charts and Dashboards in Superset by querying your Redis keys.

## Assumptions

- You have an AWS account with permissions to create all resources defined.

- The default VPC/subnets are sufficient. For production, you would tailor CIDR ranges.

- The Kafka topic partition count is a key tuning parameter. It is set to `3` in this example but should be increased (e.g., `24`, `48`) for higher throughput, matched by an equal number of `streams-processor-service` tasks.

- The Superset configuration (like admin password) is passed via environment variables, which is insecure for production. Use AWS Secrets Manager.

- A CI/CD pipeline (e.g., AWS CodePipeline, Jenkins) would be used in a real-world scenario to automate the build/push/deploy steps.