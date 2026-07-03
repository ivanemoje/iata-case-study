variable "project" { type = string }
variable "aws_region" { type = string }
variable "account_id" { type = string }
variable "lake_bucket_id" { type = string }
variable "glue_database_name" { type = string }
variable "glue_role_arn" { type = string }
variable "processed_files_table_name" { type = string }
variable "notification_topic_arn" { type = string }
variable "glue_jobs_source_dir" { type = string }
variable "msk_bootstrap_brokers" { type = string }
variable "kafka_topic_name" { type = string }
variable "glue_subnet_id" { type = string }
variable "glue_subnet_az" { type = string }
variable "streaming_security_group_id" { type = string }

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
