output "eks_cluster_endpoint" {
  description = "EKS cluster API endpoint"
  value       = module.eks.cluster_endpoint
  sensitive   = false
}

output "eks_cluster_name" {
  description = "EKS cluster name"
  value       = module.eks.cluster_name
}

output "eks_cluster_certificate_authority" {
  description = "EKS cluster CA data for kubeconfig"
  value       = module.eks.cluster_certificate_authority_data
  sensitive   = true
}

output "order_db_endpoint" {
  description = "Order PostgreSQL primary endpoint"
  value       = module.order_rds.db_instance_endpoint
  sensitive   = true
}

output "order_db_read_replica_1_endpoint" {
  description = "Order PostgreSQL read replica 1 endpoint"
  value       = aws_db_instance.order_read_replica_1.endpoint
  sensitive   = true
}

output "order_db_read_replica_2_endpoint" {
  description = "Order PostgreSQL read replica 2 endpoint"
  value       = aws_db_instance.order_read_replica_2.endpoint
  sensitive   = true
}

output "redis_primary_endpoint" {
  description = "Redis primary endpoint for writes"
  value       = aws_elasticache_replication_group.platform_redis.primary_endpoint_address
  sensitive   = true
}

output "redis_reader_endpoint" {
  description = "Redis reader endpoint for reads"
  value       = aws_elasticache_replication_group.platform_redis.reader_endpoint_address
  sensitive   = true
}

output "kafka_bootstrap_brokers_tls" {
  description = "MSK Kafka TLS bootstrap brokers"
  value       = aws_msk_cluster.platform_kafka.bootstrap_brokers_tls
  sensitive   = true
}

output "vpc_id" {
  description = "VPC ID"
  value       = module.vpc.vpc_id
}

output "private_subnet_ids" {
  description = "Private subnet IDs"
  value       = module.vpc.private_subnets
}
