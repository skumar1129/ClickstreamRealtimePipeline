terraform {
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.5"
    }
  }
  required_version = ">= 1.2.0"
}

provider "aws" {
  region = var.aws_region
}

# Use random_string to create unique suffixes for globally unique resources
resource "random_string" "suffix" {
  length  = 8
  special = false
  upper   = false
}

# --- Module Calls ---
# All resources are defined in separate files in this directory
# for clarity, but they all live in the root module.
# No actual "module" blocks are used here, just file separation.

# --- Outputs ---
output "alb_dns_name" {
  description = "Public DNS name of the Application Load Balancer for Superset and FastAPI"
  value       = aws_lb.main.dns_name
}

output "msk_bootstrap_brokers_tls" {
  description = "MSK cluster bootstrap brokers (TLS)"
  value       = aws_msk_cluster.msk_cluster.bootstrap_brokers_tls
}

output "elasticache_redis_primary_endpoint" {
  description = "Primary endpoint for the ElastiCache Redis cluster"
  value       = aws_elasticache_replication_group.redis_cluster.primary_endpoint_address
}

output "rds_endpoint" {
  description = "Endpoint for the RDS (PostgreSQL) instance"
  value       = aws_db_instance.superset_db.address
}

output "ecr_repo_urls" {
  description = "ECR Repository URLs"
  value = {
    simulator = aws_ecr_repository.simulator.repository_url
    processor = aws_ecr_repository.streams_processor.repository_url
    api       = aws_ecr_repository.api.repository_url
  }
}

output "ecs_cluster_name" {
  description = "Name of the ECS Cluster"
  value       = aws_ecs_cluster.main.name
}

# --- Variables ---
variable "aws_region" {
  description = "AWS region to deploy resources in"
  type        = string
  default     = "us-east-1"
}

variable "project_name" {
  description = "A unique name for the project to prefix resources"
  type        = string
  default     = "realtime-pipeline"
}

variable "vpc_cidr" {
  description = "CIDR block for the VPC"
  type        = string
  default     = "10.0.0.0/16"
}

variable "superset_admin_user" {
  description = "Superset admin username"
  type        = string
  default     = "admin"
  sensitive   = true
}

variable "superset_admin_pass" {
  description = "Superset admin password"
  type        = string
  default     = "admin" # CHANGE THIS IN PRODUCTION
  sensitive   = true
}
