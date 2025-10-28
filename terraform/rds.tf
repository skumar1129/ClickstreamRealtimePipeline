resource "aws_db_subnet_group" "rds" {
  name       = "${var.project_name}-rds-subnet-group"
  subnet_ids = [for s in aws_subnet.private : s.id]

  tags = {
    Name = "${var.project_name}-rds-subnet-group"
  }
}

resource "random_password" "rds_password" {
  length  = 16
  special = false
}

resource "aws_db_instance" "superset_db" {
  identifier           = "${var.project_name}-superset-db"
  allocated_storage    = 20
  storage_type         = "gp2"
  engine               = "postgres"
  engine_version       = "14"
  instance_class       = "db.t3.micro" # Small instance is fine for Superset metadata
  db_name              = "superset"
  username             = "supersetadmin"
  password             = random_password.rds_password.result
  parameter_group_name = "default.postgres14"
  db_subnet_group_name = aws_db_subnet_group.rds.name
  vpc_security_group_ids = [aws_security_group.rds.id]
  multi_az             = true # For production HA
  skip_final_snapshot  = true
  publicly_accessible  = false

  tags = {
    Name = "${var.project_name}-superset-db"
  }
}
