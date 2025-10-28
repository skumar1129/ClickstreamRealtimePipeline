resource "aws_elasticache_subnet_group" "redis" {
  name       = "${var.project_name}-redis-subnet-group"
  subnet_ids = [for s in aws_subnet.private : s.id]
}

resource "aws_elasticache_replication_group" "redis_cluster" {
  replication_group_id          = "${var.project_name}-redis-cluster"
  description                   = "Redis cluster for real-time dashboard"
  node_type                     = "cache.m6g.large" # Good starting point
  num_cache_clusters            = 3                 # Creates a primary and 2 replicas for HA
  port                          = 6379
  automatic_failover_enabled    = true
  multi_az_enabled              = true
  subnet_group_name             = aws_elasticache_subnet_group.redis.name
  security_group_ids            = [aws_security_group.redis.id]
  transit_encryption_enabled    = true # Important for security
  at_rest_encryption_enabled    = true
  parameter_group_name          = "default.redis6.x"
  
  tags = {
    Name = "${var.project_name}-redis-cluster"
  }
}
