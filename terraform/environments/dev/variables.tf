variable "aws_region" {
  type    = string
  default = "eu-central-1"
}

variable "project" {
  type    = string
  default = "iata-case-study-streaming"
}

variable "environment" {
  type    = string
  default = "dev"
}

variable "notification_email" {
  description = "Email endpoint for the direct SNS subscription"
  type        = string
}

variable "data_bucket_name" {
  description = "Optional globally unique lake bucket name; generated when null"
  type        = string
  default     = null
  nullable    = true
}

variable "athena_results_bucket_name" {
  description = "Optional globally unique Athena results bucket name; generated when null"
  type        = string
  default     = null
  nullable    = true
}

variable "athena_results_expiry_days" {
  type    = number
  default = 3
}

variable "landing_retention_days" {
  type    = number
  default = 30
}

variable "force_destroy" {
  type    = bool
  default = true
}

variable "vpc_cidr" {
  type    = string
  default = "10.40.0.0/16"
}

variable "glue_database_name" {
  type    = string
  default = "iata_lake"
}

variable "source_data_url" {
  type    = string
  default = "https://eforexcel.com/wp/wp-content/uploads/2020/09/2m-Sales-Records.zip"
}

variable "kafka_topic_name" {
  type    = string
  default = "sales.raw.v1"
}

variable "kafka_topic_partitions" {
  type    = number
  default = 6
}

variable "kafka_retention_hours" {
  type    = number
  default = 168
}

variable "msk_broker_instance_type" {
  type    = string
  default = "kafka.t3.small"
}

variable "msk_broker_volume_size_gib" {
  type    = number
  default = 20
}

variable "producer_max_workers" {
  type    = number
  default = 4
}

variable "streaming_max_workers" {
  type    = number
  default = 4
}

variable "silver_max_workers" {
  type    = number
  default = 4
}

variable "max_offsets_per_trigger" {
  type    = number
  default = 250000
}

variable "streaming_window_size" {
  type    = string
  default = "30 seconds"
}
