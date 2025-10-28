# --- ECR Repositories ---
resource "aws_ecr_repository" "streams_processor" {
  name                 = "${var.project_name}-streams-processor"
  image_tag_mutability = "MUTABLE"
}

resource "aws_ecr_repository" "simulator" {
  name                 = "${var.project_name}-simulator"
  image_tag_mutability = "MUTABLE"
}

resource "aws_ecr_repository" "api" {
  name                 = "${var.project_name}-api"
  image_tag_mutability = "MUTABLE"
}

# --- ECS Cluster ---
resource "aws_ecs_cluster" "main" {
  name = "${var.project_name}-cluster"

  setting {
    name  = "containerInsights"
    value = "enabled"
  }
}

# --- CloudWatch Log Groups ---
resource "aws_cloudwatch_log_group" "streams_processor" {
  name              = "/ecs/${var.project_name}-streams-processor"
  retention_in_days = 7
}

resource "aws_cloudwatch_log_group" "simulator" {
  name              = "/ecs/${var.project_name}-simulator"
  retention_in_days = 7
}

resource "aws_cloudwatch_log_group" "api" {
  name              = "/ecs/${var.project_name}-api"
  retention_in_days = 7
}

resource "aws_cloudwatch_log_group" "superset" {
  name              = "/ecs/${var.project_name}-superset"
  retention_in_days = 7
}

# --- IAM Roles ---
data "aws_iam_policy_document" "ecs_task_execution_role" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ecs-tasks.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "ecs_task_execution_role" {
  name               = "${var.project_name}-ecs-execution-role"
  assume_role_policy = data.aws_iam_policy_document.ecs_task_execution_role.json
}

resource "aws_iam_role_policy_attachment" "ecs_task_execution_role_policy" {
  role       = aws_iam_role.ecs_task_execution_role.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

# Task Role (permissions for the app itself)
data "aws_iam_policy_document" "ecs_task_role" {
  statement {
    actions = [
      "ec2:DescribeNetworkInterfaces", # Needed for MSK access
      "kafka-cluster:Connect",
      "kafka-cluster:DescribeCluster",
      "kafka-cluster:GetBootstrapBrokers",
      "kafka-cluster:DescribeTopic",
      "kafka-cluster:CreateTopic", # Allow streams app to create internal topics
      "kafka-cluster:ReadData",
      "kafka-cluster:WriteData"
    ]
    resources = [
      aws_msk_cluster.msk_cluster.arn,
      "${aws_msk_cluster.msk_cluster.arn}/*" # Topic-level permissions
    ]
  }
}

resource "aws_iam_role" "ecs_task_role" {
  name               = "${var.project_name}-ecs-task-role"
  assume_role_policy = data.aws_iam_policy_document.ecs_task_execution_role.json
}

resource "aws_iam_policy" "ecs_task_policy" {
  name   = "${var.project_name}-ecs-task-policy"
  policy = data.aws_iam_policy_document.ecs_task_role.json
}

resource "aws_iam_role_policy_attachment" "ecs_task_role_attachment" {
  role       = aws_iam_role.ecs_task_role.name
  policy_arn = aws_iam_policy.ecs_task_policy.arn
}


# --- ALB (for Superset & API) ---
resource "aws_lb" "main" {
  name               = "${var.project_name}-alb"
  internal           = false
  load_balancer_type = "application"
  security_groups    = [aws_security_group.alb.id]
  subnets            = [for s in aws_subnet.public : s.id]
}

resource "aws_lb_listener" "http" {
  load_balancer_arn = aws_lb.main.arn
  port              = 80
  protocol          = "HTTP"

  default_action {
    type = "fixed-response"
    fixed_response {
      content_type = "text/plain"
      message_body = "Not Found"
      status_code  = "404"
    }
  }
}

# Target Group for Superset
resource "aws_lb_target_group" "superset" {
  name        = "${var.project_name}-superset-tg"
  port        = 8088
  protocol    = "HTTP"
  vpc_id      = aws_vpc.main.id
  target_type = "ip"
  
  health_check {
    path = "/health"
  }
}

resource "aws_lb_listener_rule" "superset" {
  listener_arn = aws_lb_listener.http.arn
  priority     = 100

  action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.superset.arn
  }

  condition {
    host_header {
      values = ["superset.*"] # Route based on host, or use path
    }
  }
}

# Target Group for FastAPI
resource "aws_lb_target_group" "api" {
  name        = "${var.project_name}-api-tg"
  port        = 8000
  protocol    = "HTTP"
  vpc_id      = aws_vpc.main.id
  target_type = "ip"
  
  health_check {
    path = "/docs" # FastAPI auto-docs page
  }
}

resource "aws_lb_listener_rule" "api" {
  listener_arn = aws_lb_listener.http.arn
  priority     = 90

  action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.api.arn
  }

  condition {
    path_pattern {
      values = ["/api*"]
    }
  }
}

# --- Task Definitions ---

# 1. Data Simulator
resource "aws_ecs_task_definition" "simulator" {
  family                   = "${var.project_name}-simulator"
  network_mode             = "awsvpc"
  requires_compatibilities = ["FARGATE"]
  cpu                      = 256 # 0.25 vCPU
  memory                   = 512 # 0.5 GB
  execution_role_arn       = aws_iam_role.ecs_task_execution_role.arn
  task_role_arn            = aws_iam_role.ecs_task_role.arn

  container_definitions = jsonencode([
    {
      name      = "simulator"
      image     = aws_ecr_repository.simulator.repository_url
      essential = true
      portMappings = []
      environment = [
        {
          name  = "KAFKA_BOOTSTRAP_SERVERS"
          value = aws_msk_cluster.msk_cluster.bootstrap_brokers_tls
        },
        {
          name  = "TOPIC_NAME"
          value = "clickstream_raw"
        },
        {
          name = "EVENTS_PER_SECOND"
          value = "5000"
        }
      ]
      logConfiguration = {
        logDriver = "awslogs"
        options = {
          "awslogs-group"         = aws_cloudwatch_log_group.simulator.name
          "awslogs-region"        = var.aws_region
          "awslogs-stream-prefix" = "ecs"
        }
      }
    }
  ])
}

# 2. Kafka Streams Processor
resource "aws_ecs_task_definition" "streams_processor" {
  family                   = "${var.project_name}-streams-processor"
  network_mode             = "awsvpc"
  requires_compatibilities = ["FARGATE"]
  cpu                      = 2048 # 2 vCPU (Stream processing is CPU intensive)
  memory                   = 4096 # 4 GB
  execution_role_arn       = aws_iam_role.ecs_task_execution_role.arn
  task_role_arn            = aws_iam_role.ecs_task_role.arn

  container_definitions = jsonencode([
    {
      name      = "streams-processor"
      image     = aws_ecr_repository.streams_processor.repository_url
      essential = true
      portMappings = []
      environment = [
        {
          name  = "KAFKA_BOOTSTRAP_SERVERS"
          value = aws_msk_cluster.msk_cluster.bootstrap_brokers_tls
        },
        {
          name  = "INPUT_TOPIC"
          value = "clickstream_raw"
        },
        {
          name  = "DLQ_TOPIC"
          value = "processing_dlq"
        },
        {
          name  = "REDIS_HOST"
          value = aws_elasticache_replication_group.redis_cluster.primary_endpoint_address
        },
        {
          name  = "REDIS_PORT"
          value = "6379"
        }
      ]
      logConfiguration = {
        logDriver = "awslogs"
        options = {
          "awslogs-group"         = aws_cloudwatch_log_group.streams_processor.name
          "awslogs-region"        = var.aws_region
          "awslogs-stream-prefix" = "ecs"
        }
      }
    }
  ])
}

# 3. FastAPI
resource "aws_ecs_task_definition" "api" {
  family                   = "${var.project_name}-api"
  network_mode             = "awsvpc"
  requires_compatibilities = ["FARGATE"]
  cpu                      = 256
  memory                   = 512
  execution_role_arn       = aws_iam_role.ecs_task_execution_role.arn
  task_role_arn            = aws_iam_role.ecs_task_role.arn

  container_definitions = jsonencode([
    {
      name      = "api"
      image     = aws_ecr_repository.api.repository_url
      essential = true
      portMappings = [
        {
          containerPort = 8000
          hostPort      = 8000
        }
      ]
      environment = [
        {
          name  = "REDIS_HOST"
          value = aws_elasticache_replication_group.redis_cluster.primary_endpoint_address
        },
        {
          name  = "REDIS_PORT"
          value = "6379"
        }
      ]
      logConfiguration = {
        logDriver = "awslogs"
        options = {
          "awslogs-group"         = aws_cloudwatch_log_group.api.name
          "awslogs-region"        = var.aws_region
          "awslogs-stream-prefix" = "ecs"
        }
      }
    }
  ])
}

# 4. Superset
resource "aws_ecs_task_definition" "superset" {
  family                   = "${var.project_name}-superset"
  network_mode             = "awsvpc"
  requires_compatibilities = ["FARGATE"]
  cpu                      = 1024 # 1 vCPU
  memory                   = 2048 # 2 GB
  execution_role_arn       = aws_iam_role.ecs_task_execution_role.arn
  task_role_arn            = aws_iam_role.ecs_task_role.arn

  container_definitions = jsonencode([
    {
      name      = "superset"
      image     = "apache/superset:latest" # Using public image
      essential = true
      portMappings = [
        {
          containerPort = 8088
          hostPort      = 8088
        }
      ]
      environment = [
        {
          name  = "SUPERSET_SECRET_KEY"
          value = random_string.suffix.result # Use a real secret in production
        },
        {
          name  = "SQLALCHEMY_DATABASE_URI"
          value = "postgresql+psycopg2://supersetadmin:${random_password.rds_password.result}@${aws_db_instance.superset_db.address}:5432/superset"
        },
        # Env vars to create default admin user on first boot
        {
          name = "SUPERSET_ADMIN_USERNAME"
          value = var.superset_admin_user
        },
        {
          name = "SUPERSET_ADMIN_PASSWORD"
          value = var.superset_admin_pass
        },
        {
          name = "SUPERSET_ADMIN_FIRSTNAME"
          value = "Admin"
        },
        {
          name = "SUPERSET_ADMIN_LASTNAME"
          value = "User"
        },
        {
          name = "SUPERSET_ADMIN_EMAIL"
          value = "admin@superset.com"
        }
      ]
      logConfiguration = {
        logDriver = "awslogs"
        options = {
          "awslogs-group"         = aws_cloudwatch_log_group.superset.name
          "awslogs-region"        = var.aws_region
          "awslogs-stream-prefix" = "ecs"
        }
      }
    }
  ])
}

# --- ECS Services ---

resource "aws_ecs_service" "simulator" {
  name            = "${var.project_name}-simulator-service"
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.simulator.arn
  launch_type     = "FARGATE"
  desired_count   = 0 # Start manually when testing

  network_configuration {
    subnets         = [for s in aws_subnet.private : s.id]
    security_groups = [aws_security_group.ecs_tasks.id]
  }
}

resource "aws_ecs_service" "streams_processor" {
  name            = "${var.project_name}-streams-processor-service"
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.streams_processor.arn
  launch_type     = "FARGATE"
  desired_count   = 1 # Start with 1, scale up to match partition count

  network_configuration {
    subnets         = [for s in aws_subnet.private : s.id]
    security_groups = [aws_security_group.ecs_tasks.id]
  }
  
  # Auto-scaling for the processor
  depends_on = [aws_lb_listener.http] # Not strictly needed, but good practice
}

# Auto-scaling for the processor
resource "aws_appautoscaling_target" "ecs_processor_target" {
  max_capacity       = 24 # Correlate with max partitions
  min_capacity       = 1
  resource_id        = "service/${aws_ecs_cluster.main.name}/${aws_ecs_service.streams_processor.name}"
  scalable_dimension = "ecs:service:DesiredCount"
  service_namespace  = "ecs"
}

resource "aws_appautoscaling_policy" "ecs_processor_policy_cpu" {
  name               = "${var.project_name}-processor-cpu-scaling"
  policy_type        = "TargetTrackingScaling"
  resource_id        = aws_appautoscaling_target.ecs_processor_target.resource_id
  scalable_dimension = aws_appautoscaling_target.ecs_processor_target.scalable_dimension
  service_namespace  = aws_appautoscaling_target.ecs_processor_target.service_namespace

  target_tracking_scaling_policy_configuration {
    predefined_metric_specification {
      predefined_metric_type = "ECSServiceAverageCPUUtilization"
    }
    target_value       = 75.0 # Scale up when avg CPU hits 75%
    scale_in_cooldown  = 300
    scale_out_cooldown = 60
  }
}

resource "aws_ecs_service" "api" {
  name            = "${var.project_name}-api-service"
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.api.arn
  launch_type     = "FARGATE"
  desired_count   = 1

  network_configuration {
    subnets         = [for s in aws_subnet.private : s.id]
    security_groups = [aws_security_group.ecs_tasks.id]
  }
  
  load_balancer {
    target_group_arn = aws_lb_target_group.api.arn
    container_name   = "api"
    container_port   = 8000
  }
  
  depends_on = [aws_lb_listener_rule.api]
}

resource "aws_ecs_service" "superset" {
  name            = "${var.project_name}-superset-service"
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.superset.arn
  launch_type     = "FARGATE"
  desired_count   = 1 # Only need 1 for metadata/UI

  network_configuration {
    subnets         = [for s in aws_subnet.private : s.id]
    security_groups = [aws_security_group.ecs_tasks.id]
  }

  load_balancer {
    target_group_arn = aws_lb_target_group.superset.arn
    container_name   = "superset"
    container_port   = 8088
  }
  
  # This task takes time to boot and init the DB
  health_check_grace_period_seconds = 600

  depends_on = [aws_lb_listener_rule.superset, aws_db_instance.superset_db]
}
