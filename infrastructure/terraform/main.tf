terraform {
  required_version = ">= 1.7.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
    kubernetes = {
      source  = "hashicorp/kubernetes"
      version = "~> 2.0"
    }
    helm = {
      source  = "hashicorp/helm"
      version = "~> 2.0"
    }
  }

  backend "s3" {
    bucket         = "platform-terraform-state"
    key            = "order-payment-platform/terraform.tfstate"
    region         = "us-east-1"
    encrypt        = true
    dynamodb_table = "terraform-locks"
  }
}

provider "aws" {
  region = var.aws_region
  default_tags {
    tags = {
      Project     = "OrderPaymentPlatform"
      Environment = var.environment
      ManagedBy   = "terraform"
      Team        = "platform-engineering"
    }
  }
}

# ── VPC & Networking ──────────────────────────────────────────
module "vpc" {
  source  = "terraform-aws-modules/vpc/aws"
  version = "~> 5.0"

  name = "${var.cluster_name}-vpc"
  cidr = var.vpc_cidr

  azs             = var.availability_zones
  private_subnets = var.private_subnet_cidrs
  public_subnets  = var.public_subnet_cidrs

  enable_nat_gateway   = true
  single_nat_gateway   = false # One NAT GW per AZ for HA
  enable_vpn_gateway   = false
  enable_dns_hostnames = true
  enable_dns_support   = true

  # Required for EKS
  public_subnet_tags = {
    "kubernetes.io/role/elb"                    = "1"
    "kubernetes.io/cluster/${var.cluster_name}" = "owned"
  }
  private_subnet_tags = {
    "kubernetes.io/role/internal-elb"           = "1"
    "kubernetes.io/cluster/${var.cluster_name}" = "owned"
  }
}

# ── EKS Cluster ───────────────────────────────────────────────
module "eks" {
  source  = "terraform-aws-modules/eks/aws"
  version = "~> 20.0"

  cluster_name    = var.cluster_name
  cluster_version = "1.29"

  vpc_id     = module.vpc.vpc_id
  subnet_ids = module.vpc.private_subnets

  # Enable OIDC for IRSA (IAM Roles for Service Accounts)
  # (Enabled by default in v20, enable_irsa variable was removed)

  cluster_endpoint_private_access = true
  cluster_endpoint_public_access  = true # Disable in hardened prod

  # Cluster addons
  cluster_addons = {
    coredns            = { most_recent = true }
    kube-proxy         = { most_recent = true }
    vpc-cni            = { most_recent = true }
    aws-ebs-csi-driver = { most_recent = true }
  }

  eks_managed_node_groups = {
    # ── General purpose nodes ─────────────────────────────
    general = {
      name           = "general"
      instance_types = ["m5.2xlarge"]
      capacity_type  = "ON_DEMAND"
      min_size       = 3
      max_size       = 15
      desired_size   = 5

      labels = {
        nodegroup = "general"
      }
    }

    # ── Payment service nodes (isolated, PCI scope) ───────
    payment = {
      name           = "payment"
      instance_types = ["m5.xlarge"]
      capacity_type  = "ON_DEMAND"
      min_size       = 3
      max_size       = 9
      desired_size   = 3

      labels = {
        nodegroup   = "payment"
        "pci-scope" = "true"
      }
      taints = {
        dedicated = {
          key    = "pci-scope"
          value  = "true"
          effect = "NO_SCHEDULE"
        }
      }
    }

    # ── Spot nodes for burst capacity ─────────────────────
    burst = {
      name           = "burst"
      instance_types = ["m5.2xlarge", "m5.4xlarge", "m5a.2xlarge"]
      capacity_type  = "SPOT"
      min_size       = 0
      max_size       = 20
      desired_size   = 0

      labels = {
        nodegroup = "burst"
        "spot"    = "true"
      }
    }
  }
}

# ── RDS PostgreSQL: Order DB ──────────────────────────────────
module "order_rds" {
  source  = "terraform-aws-modules/rds/aws"
  version = "~> 6.0"

  identifier     = "${var.cluster_name}-order-db"
  engine         = "postgres"
  engine_version = "16.1"
  instance_class = "db.r6g.2xlarge"

  allocated_storage     = 500
  max_allocated_storage = 2000
  storage_type          = "gp3"
  storage_throughput    = 125
  iops                  = 12000

  db_name  = "order_db"
  username = "order_admin"
  port     = 5432

  vpc_security_group_ids = [aws_security_group.rds_sg.id]
  db_subnet_group_name   = module.vpc.database_subnet_group_name
  multi_az               = true
  deletion_protection    = true

  # Enable logical replication for Debezium CDC
  parameters = [
    {
      name  = "wal_level"
      value = "logical"
    },
    {
      name  = "max_wal_senders"
      value = "10"
    },
    {
      name  = "max_replication_slots"
      value = "10"
    },
    {
      name  = "shared_preload_libraries"
      value = "pg_stat_statements"
    }
  ]

  backup_retention_period = 7
  backup_window           = "03:00-04:00"
  maintenance_window      = "Mon:04:00-Mon:05:00"

  enabled_cloudwatch_logs_exports = ["postgresql", "upgrade"]

  create_db_subnet_group = false

  tags = {
    Service = "order"
  }
}

# ── RDS Read Replicas ─────────────────────────────────────────
resource "aws_db_instance" "order_read_replica_1" {
  identifier          = "${var.cluster_name}-order-db-replica-1"
  replicate_source_db = module.order_rds.db_instance_identifier
  instance_class      = "db.r6g.xlarge"
  publicly_accessible = false
  availability_zone   = var.availability_zones[1]
  tags                = { Service = "order", Role = "read-replica" }
}

resource "aws_db_instance" "order_read_replica_2" {
  identifier          = "${var.cluster_name}-order-db-replica-2"
  replicate_source_db = module.order_rds.db_instance_identifier
  instance_class      = "db.r6g.xlarge"
  publicly_accessible = false
  availability_zone   = var.availability_zones[2]
  tags                = { Service = "order", Role = "read-replica" }
}

# ── ElastiCache Redis Cluster ─────────────────────────────────
resource "aws_elasticache_replication_group" "platform_redis" {
  replication_group_id = "${var.cluster_name}-redis"
  description          = "Platform Redis Cluster for sessions, idempotency, rate limiting"

  node_type            = "cache.m6g.large"
  port                 = 6379
  parameter_group_name = aws_elasticache_parameter_group.redis_params.name

  num_cache_clusters         = 3 # 3 node cluster (1 primary + 2 replicas)
  automatic_failover_enabled = true
  multi_az_enabled           = true

  subnet_group_name  = aws_elasticache_subnet_group.redis_subnet.name
  security_group_ids = [aws_security_group.redis_sg.id]

  at_rest_encryption_enabled = true
  transit_encryption_enabled = true
  auth_token                 = var.redis_auth_token # from Vault / SSM

  snapshot_retention_limit = 3
  snapshot_window          = "02:00-03:00"
  maintenance_window       = "Mon:03:00-Mon:04:00"

  log_delivery_configuration {
    destination      = aws_cloudwatch_log_group.redis_logs.name
    destination_type = "cloudwatch-logs"
    log_format       = "json"
    log_type         = "slow-log"
  }

  tags = { Service = "shared", Component = "cache" }
}

resource "aws_elasticache_parameter_group" "redis_params" {
  family = "redis7"
  name   = "${var.cluster_name}-redis-params"

  parameter {
    name  = "maxmemory-policy"
    value = "volatile-lru"
  }
  parameter {
    name  = "appendonly"
    value = "yes"
  }
}

# ── MSK (Managed Kafka) ───────────────────────────────────────
resource "aws_msk_cluster" "platform_kafka" {
  cluster_name           = "${var.cluster_name}-kafka"
  kafka_version          = "3.6.0"
  number_of_broker_nodes = 3

  broker_node_group_info {
    instance_type   = "kafka.m5.2xlarge"
    client_subnets  = module.vpc.private_subnets
    security_groups = [aws_security_group.kafka_sg.id]

    storage_info {
      ebs_storage_info {
        volume_size = 2000 # GB
        provisioned_throughput {
          enabled           = true
          volume_throughput = 250
        }
      }
    }
  }

  configuration_info {
    arn      = aws_msk_configuration.platform_config.arn
    revision = aws_msk_configuration.platform_config.latest_revision
  }

  encryption_info {
    encryption_in_transit {
      client_broker = "TLS"
      in_cluster    = true
    }
    encryption_at_rest_kms_key_arn = aws_kms_key.kafka_kms.arn
  }

  enhanced_monitoring = "PER_TOPIC_PER_BROKER"

  open_monitoring {
    prometheus {
      jmx_exporter { enabled_in_broker = true }
      node_exporter { enabled_in_broker = true }
    }
  }

  logging_info {
    broker_logs {
      cloudwatch_logs {
        enabled   = true
        log_group = aws_cloudwatch_log_group.kafka_logs.name
      }
    }
  }

  tags = { Service = "shared", Component = "kafka" }
}

resource "aws_msk_configuration" "platform_config" {
  kafka_versions = ["3.6.0"]
  name           = "${var.cluster_name}-kafka-config"

  server_properties = <<PROPERTIES
auto.create.topics.enable=false
default.replication.factor=3
min.insync.replicas=2
num.partitions=24
log.retention.hours=168
log.retention.bytes=107374182400
compression.type=lz4
message.max.bytes=10485760
PROPERTIES
}

# ── Security Groups ───────────────────────────────────────────
resource "aws_security_group" "rds_sg" {
  name        = "${var.cluster_name}-rds-sg"
  description = "Allow PostgreSQL from EKS nodes only"
  vpc_id      = module.vpc.vpc_id

  ingress {
    from_port       = 5432
    to_port         = 5432
    protocol        = "tcp"
    security_groups = [module.eks.node_security_group_id]
  }
}

resource "aws_security_group" "redis_sg" {
  name        = "${var.cluster_name}-redis-sg"
  description = "Allow Redis from EKS nodes only"
  vpc_id      = module.vpc.vpc_id

  ingress {
    from_port       = 6379
    to_port         = 6379
    protocol        = "tcp"
    security_groups = [module.eks.node_security_group_id]
  }
}

resource "aws_security_group" "kafka_sg" {
  name        = "${var.cluster_name}-kafka-sg"
  description = "Allow Kafka from EKS nodes only"
  vpc_id      = module.vpc.vpc_id

  ingress {
    from_port       = 9092
    to_port         = 9094
    protocol        = "tcp"
    security_groups = [module.eks.node_security_group_id]
  }
}

# ── KMS Keys ──────────────────────────────────────────────────
resource "aws_kms_key" "kafka_kms" {
  description             = "KMS key for Kafka at-rest encryption"
  deletion_window_in_days = 7
  enable_key_rotation     = true
}

# ── CloudWatch Log Groups ─────────────────────────────────────
resource "aws_cloudwatch_log_group" "kafka_logs" {
  name              = "/platform/kafka"
  retention_in_days = 30
}

resource "aws_cloudwatch_log_group" "redis_logs" {
  name              = "/platform/redis"
  retention_in_days = 14
}

# ── ElastiCache Subnet Group ──────────────────────────────────
resource "aws_elasticache_subnet_group" "redis_subnet" {
  name       = "${var.cluster_name}-redis-subnet"
  subnet_ids = module.vpc.private_subnets
}
