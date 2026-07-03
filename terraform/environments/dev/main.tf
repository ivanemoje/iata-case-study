terraform {
  required_version = ">= 1.5"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.51"
    }
    archive = {
      source  = "hashicorp/archive"
      version = "~> 2.7"
    }
  }
}

provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      Project     = var.project
      Environment = var.environment
      ManagedBy   = "Terraform"
    }
  }
}

data "aws_caller_identity" "current" {}

locals {
  account_id           = data.aws_caller_identity.current.account_id
  name_prefix          = "${var.project}-${var.environment}"
  lambdas_source_dir   = "${path.module}/../../../lambdas"
  glue_jobs_source_dir = "${path.module}/../../../glue_jobs"
  data_bucket_name = coalesce(
    var.data_bucket_name,
    "${local.name_prefix}-${local.account_id}-${var.aws_region}-lake"
  )
  athena_results_bucket_name = coalesce(
    var.athena_results_bucket_name,
    "${local.name_prefix}-${local.account_id}-${var.aws_region}-athena"
  )
}

module "network" {
  source     = "../../modules/network"
  project    = local.name_prefix
  aws_region = var.aws_region
  vpc_cidr   = var.vpc_cidr
}

module "s3" {
  source = "../../modules/s3"

  project                     = local.name_prefix
  data_bucket_name            = local.data_bucket_name
  athena_results_bucket_name  = local.athena_results_bucket_name
  athena_results_expiry_days  = var.athena_results_expiry_days
  landing_retention_days      = var.landing_retention_days
  force_destroy               = var.force_destroy
}

module "notifications" {
  source = "../../modules/notifications"

  project            = local.name_prefix
  notification_email = var.notification_email
}

module "msk" {
  source = "../../modules/msk"

  project                    = local.name_prefix
  private_subnet_ids         = module.network.private_subnet_ids
  security_group_id          = module.network.streaming_security_group_id
  topic_name                 = var.kafka_topic_name
  topic_partition_count      = var.kafka_topic_partitions
  topic_retention_hours      = var.kafka_retention_hours
  broker_instance_type       = var.msk_broker_instance_type
  broker_volume_size_gib     = var.msk_broker_volume_size_gib
}

module "iam" {
  source = "../../modules/iam"

  project                    = local.name_prefix
  aws_region                 = var.aws_region
  account_id                 = local.account_id
  lake_bucket_arn            = module.s3.bucket_arn
  processed_files_table_arn  = module.s3.processed_files_table_arn
  notification_topic_arn     = module.notifications.topic_arn
  glue_database_name         = var.glue_database_name
  msk_cluster_arn            = module.msk.cluster_arn
}

module "glue" {
  source = "../../modules/glue"

  project                       = local.name_prefix
  aws_region                    = var.aws_region
  account_id                    = local.account_id
  lake_bucket_id                = module.s3.bucket_id
  glue_database_name            = var.glue_database_name
  glue_role_arn                 = module.iam.glue_role_arn
  processed_files_table_name    = module.s3.processed_files_table_name
  notification_topic_arn        = module.notifications.topic_arn
  glue_jobs_source_dir          = local.glue_jobs_source_dir
  msk_bootstrap_brokers         = module.msk.bootstrap_brokers_sasl_iam
  kafka_topic_name              = module.msk.topic_name
  glue_subnet_id                = module.network.private_subnet_ids[0]
  glue_subnet_az                = module.network.private_subnet_azs[0]
  streaming_security_group_id   = module.network.streaming_security_group_id
  producer_max_workers          = var.producer_max_workers
  streaming_max_workers         = var.streaming_max_workers
  silver_max_workers            = var.silver_max_workers
  max_offsets_per_trigger       = var.max_offsets_per_trigger
  streaming_window_size         = var.streaming_window_size
}

module "lambda" {
  source = "../../modules/lambda"

  project                    = local.name_prefix
  lake_bucket_id             = module.s3.bucket_id
  source_data_url            = var.source_data_url
  processed_files_table_name = module.s3.processed_files_table_name
  notification_topic_arn     = module.notifications.topic_arn
  lambda_acquire_role_arn    = module.iam.lambda_acquire_role_arn
  lambdas_source_dir         = local.lambdas_source_dir
}

module "eventbridge" {
  source = "../../modules/eventbridge"

  project        = local.name_prefix
  lake_bucket_id = module.s3.bucket_id
  workflow_arn   = module.glue.workflow_arn
}

module "athena" {
  source = "../../modules/athena"

  project                   = local.name_prefix
  athena_results_bucket_id  = module.s3.athena_results_bucket_id
}
