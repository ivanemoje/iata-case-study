variable "project" { type = string }
variable "lake_bucket_id" { type = string }
variable "source_data_url" { type = string }
variable "processed_files_table_name" { type = string }
variable "notification_topic_arn" { type = string }
variable "lambda_acquire_role_arn" { type = string }
variable "lambdas_source_dir" { type = string }
variable "log_retention_days" {
  type    = number
  default = 7
}
