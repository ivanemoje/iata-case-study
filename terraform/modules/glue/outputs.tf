output "database_name" { value = aws_glue_catalog_database.lake.name }
output "landing_to_msk_job_name" { value = aws_glue_job.landing_to_msk.name }
output "msk_to_bronze_job_name" { value = aws_glue_job.msk_to_bronze.name }
output "bronze_to_silver_job_name" { value = aws_glue_job.bronze_to_silver.name }
output "workflow_name" { value = aws_glue_workflow.landing.name }
output "workflow_arn" { value = "arn:aws:glue:${var.aws_region}:${var.account_id}:workflow/${aws_glue_workflow.landing.name}" }
output "kafka_connection_name" { value = aws_glue_connection.msk.name }
