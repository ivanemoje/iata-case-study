resource "aws_glue_catalog_database" "lake" {
  name        = var.glue_database_name
  description = "IATA bronze and silver Iceberg tables"
}

resource "aws_glue_connection" "msk" {
  name            = "${var.project}-msk"
  connection_type = "KAFKA"

  connection_properties = {
    KAFKA_BOOTSTRAP_SERVERS = var.msk_bootstrap_brokers
    KAFKA_SSL_ENABLED       = "true"
    KAFKA_SASL_MECHANISM    = "AWS_MSK_IAM"
  }

  physical_connection_requirements {
    availability_zone      = var.glue_subnet_az
    subnet_id              = var.glue_subnet_id
    security_group_id_list = [var.streaming_security_group_id]
  }

  tags = { Project = var.project }
}

data "archive_file" "transform_library" {
  type        = "zip"
  source_file = "${var.glue_jobs_source_dir}/iata_transforms.py"
  output_path = "${path.module}/iata_transforms.zip"
}

resource "aws_s3_object" "transform_library" {
  bucket      = var.lake_bucket_id
  key         = "glue-libs/iata_transforms.zip"
  source      = data.archive_file.transform_library.output_path
  source_hash = data.archive_file.transform_library.output_base64sha256
}

resource "aws_s3_object" "landing_to_msk_script" {
  bucket      = var.lake_bucket_id
  key         = "glue-scripts/landing_to_msk.py"
  source      = "${var.glue_jobs_source_dir}/landing_to_msk.py"
  source_hash = filemd5("${var.glue_jobs_source_dir}/landing_to_msk.py")
}

resource "aws_s3_object" "msk_to_bronze_script" {
  bucket      = var.lake_bucket_id
  key         = "glue-scripts/msk_to_bronze.py"
  source      = "${var.glue_jobs_source_dir}/msk_to_bronze.py"
  source_hash = filemd5("${var.glue_jobs_source_dir}/msk_to_bronze.py")
}

resource "aws_s3_object" "bronze_to_silver_script" {
  bucket      = var.lake_bucket_id
  key         = "glue-scripts/bronze_to_silver.py"
  source      = "${var.glue_jobs_source_dir}/bronze_to_silver.py"
  source_hash = filemd5("${var.glue_jobs_source_dir}/bronze_to_silver.py")
}

locals {
  iceberg_conf = join(" ", [
    "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    "--conf spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog",
    "--conf spark.sql.catalog.glue_catalog.warehouse=s3://${var.lake_bucket_id}/",
    "--conf spark.sql.catalog.glue_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog",
    "--conf spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO",
    "--conf spark.sql.adaptive.enabled=true",
    "--conf spark.sql.adaptive.coalescePartitions.enabled=true"
  ])

  common_arguments = {
    "--job-language"                          = "python"
    "--enable-glue-datacatalog"               = "true"
    "--datalake-formats"                      = "iceberg"
    "--conf"                                  = local.iceberg_conf
    "--enable-continuous-cloudwatch-log"      = "true"
    "--enable-continuous-log-filter"          = "true"
    "--enable-metrics"                        = "true"
    "--enable-observability-metrics"          = "true"
    "--enable-auto-scaling"                   = "true"
    "--TempDir"                               = "s3://${var.lake_bucket_id}/tmp/"
    "--extra-py-files"                        = "s3://${var.lake_bucket_id}/${aws_s3_object.transform_library.key}"
  }
}

resource "aws_glue_job" "landing_to_msk" {
  name              = "${var.project}-landing-to-msk"
  role_arn          = var.glue_role_arn
  glue_version      = "4.0"
  worker_type       = "G.1X"
  number_of_workers = var.producer_max_workers
  max_retries       = 1
  timeout           = 120
  connections       = [aws_glue_connection.msk.name]

  command {
    name            = "glueetl"
    python_version  = "3"
    script_location = "s3://${var.lake_bucket_id}/${aws_s3_object.landing_to_msk_script.key}"
  }

  default_arguments = merge(local.common_arguments, {
    "--BUCKET_NAME"             = var.lake_bucket_id
    "--LEDGER_TABLE"            = var.processed_files_table_name
    "--KAFKA_CONNECTION_NAME"   = aws_glue_connection.msk.name
    "--KAFKA_BOOTSTRAP_SERVERS" = var.msk_bootstrap_brokers
    "--KAFKA_TOPIC"             = var.kafka_topic_name
    "--SNS_TOPIC_ARN"           = var.notification_topic_arn
    "--AWS_REGION"              = var.aws_region
  })

  execution_property { max_concurrent_runs = 1 }
  tags = { Project = var.project }
}

resource "aws_glue_job" "msk_to_bronze" {
  name              = "${var.project}-msk-to-bronze"
  role_arn          = var.glue_role_arn
  glue_version      = "5.0"
  worker_type       = "G.1X"
  number_of_workers = var.streaming_max_workers
  max_retries       = 0
  connections       = [aws_glue_connection.msk.name]

  command {
    name            = "gluestreaming"
    python_version  = "3"
    script_location = "s3://${var.lake_bucket_id}/${aws_s3_object.msk_to_bronze_script.key}"
  }

  default_arguments = merge(local.common_arguments, {
    "--BUCKET_NAME"               = var.lake_bucket_id
    "--GLUE_DATABASE"             = aws_glue_catalog_database.lake.name
    "--BRONZE_TABLE"              = "sales_bronze"
    "--KAFKA_CONNECTION_NAME"     = aws_glue_connection.msk.name
    "--KAFKA_TOPIC"               = var.kafka_topic_name
    "--CHECKPOINT_LOCATION"       = "s3://${var.lake_bucket_id}/checkpoints/msk-to-bronze/"
    "--MAX_OFFSETS_PER_TRIGGER"   = tostring(var.max_offsets_per_trigger)
    "--WINDOW_SIZE"               = var.streaming_window_size
  })

  execution_property { max_concurrent_runs = 1 }
  tags = { Project = var.project }
}

resource "aws_glue_job" "bronze_to_silver" {
  name              = "${var.project}-bronze-to-silver"
  role_arn          = var.glue_role_arn
  glue_version      = "5.0"
  worker_type       = "G.1X"
  number_of_workers = var.silver_max_workers
  max_retries       = 1
  timeout           = 120

  command {
    name            = "glueetl"
    python_version  = "3"
    script_location = "s3://${var.lake_bucket_id}/${aws_s3_object.bronze_to_silver_script.key}"
  }

  default_arguments = merge(local.common_arguments, {
    "--BUCKET_NAME"       = var.lake_bucket_id
    "--GLUE_DATABASE"     = aws_glue_catalog_database.lake.name
    "--BRONZE_TABLE"      = "sales_bronze"
    "--SILVER_TABLE"      = "sales_silver"
    "--QUARANTINE_TABLE"  = "sales_quarantine"
    "--LEDGER_TABLE"      = var.processed_files_table_name
    "--SNS_TOPIC_ARN"     = var.notification_topic_arn
    "--AWS_REGION"        = var.aws_region
  })

  execution_property { max_concurrent_runs = 1 }
  tags = { Project = var.project }
}

resource "aws_glue_workflow" "landing" {
  name        = "${var.project}-landing-workflow"
  description = "Starts the batch Kafka producer when landing CSV files arrive"
  tags        = { Project = var.project }
}

resource "aws_glue_trigger" "landing_event" {
  name          = "${var.project}-landing-event"
  type          = "EVENT"
  workflow_name = aws_glue_workflow.landing.name
  enabled       = true

  actions {
    job_name = aws_glue_job.landing_to_msk.name
  }

  event_batching_condition {
    batch_size   = 1
    batch_window = 60
  }
}

resource "aws_glue_trigger" "silver_schedule" {
  name     = "${var.project}-silver-every-five-minutes"
  type     = "SCHEDULED"
  schedule = "cron(0/5 * * * ? *)"
  enabled  = true

  actions {
    job_name = aws_glue_job.bronze_to_silver.name
  }
}
