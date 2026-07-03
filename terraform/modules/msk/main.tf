resource "aws_cloudwatch_log_group" "broker" {
  name              = "/aws/msk/${var.project}"
  retention_in_days = var.log_retention_days
  tags              = { Project = var.project }
}

resource "aws_msk_cluster" "this" {
  cluster_name           = "${var.project}-msk"
  kafka_version          = var.kafka_version
  number_of_broker_nodes = 2
  enhanced_monitoring    = "DEFAULT"

  broker_node_group_info {
    instance_type   = var.broker_instance_type
    client_subnets  = var.private_subnet_ids
    security_groups = [var.security_group_id]

    storage_info {
      ebs_storage_info {
        volume_size = var.broker_volume_size_gib
      }
    }
  }

  client_authentication {
    sasl {
      iam = true
    }
    unauthenticated = false
  }

  encryption_info {
    encryption_in_transit {
      client_broker = "TLS"
      in_cluster    = true
    }
  }

  logging_info {
    broker_logs {
      cloudwatch_logs {
        enabled   = true
        log_group = aws_cloudwatch_log_group.broker.name
      }
    }
  }

  tags = { Project = var.project }
}

resource "aws_msk_topic" "sales_raw" {
  cluster_arn       = aws_msk_cluster.this.arn
  name              = var.topic_name
  partition_count   = var.topic_partition_count
  replication_factor = 2
  configs = jsonencode({
    "cleanup.policy"       = "delete"
    "retention.ms"         = tostring(var.topic_retention_hours * 60 * 60 * 1000)
    "min.insync.replicas"  = "1"
    "compression.type"     = "producer"
  })

  depends_on = [aws_msk_cluster.this]
}
