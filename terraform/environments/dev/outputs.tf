output "data_bucket_name" { value = module.s3.bucket_id }
output "athena_results_bucket_name" { value = module.s3.athena_results_bucket_id }
output "glue_database" { value = module.glue.database_name }
output "athena_workgroup" { value = module.athena.workgroup_name }
output "lambda_acquire_name" { value = module.lambda.acquire_function_name }
output "landing_to_msk_job_name" { value = module.glue.landing_to_msk_job_name }
output "msk_to_bronze_job_name" { value = module.glue.msk_to_bronze_job_name }
output "bronze_to_silver_job_name" { value = module.glue.bronze_to_silver_job_name }
output "processed_files_table_name" { value = module.s3.processed_files_table_name }
output "msk_cluster_name" { value = module.msk.cluster_name }
output "msk_topic_name" { value = module.msk.topic_name }
output "kafka_connection_name" { value = module.glue.kafka_connection_name }
output "sns_subscription_reminder" {
  value = "Confirm the Amazon SNS subscription sent to ${var.notification_email}."
}
output "streaming_start_command" {
  value = "aws glue start-job-run --job-name ${module.glue.msk_to_bronze_job_name} --region ${var.aws_region}"
}
