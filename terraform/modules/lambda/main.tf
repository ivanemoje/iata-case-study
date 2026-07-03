data "archive_file" "acquire" {
  type        = "zip"
  source_file = "${var.lambdas_source_dir}/acquire/handler.py"
  output_path = "${var.lambdas_source_dir}/acquire/package.zip"
}

resource "aws_cloudwatch_log_group" "acquire" {
  name              = "/aws/lambda/${var.project}-acquire"
  retention_in_days = var.log_retention_days
  tags              = { Project = var.project }
}

resource "aws_lambda_function" "acquire" {
  function_name    = "${var.project}-acquire"
  role             = var.lambda_acquire_role_arn
  runtime          = "python3.12"
  handler          = "handler.lambda_handler"
  filename         = data.archive_file.acquire.output_path
  source_code_hash = data.archive_file.acquire.output_base64sha256
  timeout          = 900
  memory_size      = 1024

  ephemeral_storage { size = 2048 }

  environment {
    variables = {
      BUCKET_NAME   = var.lake_bucket_id
      SOURCE_URL    = var.source_data_url
      LEDGER_TABLE  = var.processed_files_table_name
      SNS_TOPIC_ARN = var.notification_topic_arn
    }
  }

  depends_on = [aws_cloudwatch_log_group.acquire]
  tags       = { Project = var.project }
}
