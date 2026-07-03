resource "aws_s3_bucket_notification" "eventbridge" {
  bucket      = var.lake_bucket_id
  eventbridge = true
}

resource "aws_iam_role" "invoke_glue_workflow" {
  name = "${var.project}-eventbridge-glue"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Principal = { Service = "events.amazonaws.com" }
      Action = "sts:AssumeRole"
    }]
  })
  tags = { Project = var.project }
}

resource "aws_iam_role_policy" "invoke_glue_workflow" {
  name = "${var.project}-notify-glue-workflow"
  role = aws_iam_role.invoke_glue_workflow.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Action = "glue:NotifyEvent"
      Resource = var.workflow_arn
    }]
  })
}

resource "aws_cloudwatch_event_rule" "landing_csv" {
  name        = "${var.project}-landing-csv"
  description = "Routes newly landed CSV files to the Glue producer workflow"
  event_pattern = jsonencode({
    source      = ["aws.s3"]
    detail-type = ["Object Created"]
    detail = {
      bucket = { name = [var.lake_bucket_id] }
      object = {
        key = [{ wildcard = "landing/*.csv" }]
      }
    }
  })
  tags = { Project = var.project }
  depends_on = [aws_s3_bucket_notification.eventbridge]
}

resource "aws_cloudwatch_event_target" "landing_workflow" {
  rule      = aws_cloudwatch_event_rule.landing_csv.name
  target_id = "GlueLandingWorkflow"
  arn       = var.workflow_arn
  role_arn  = aws_iam_role.invoke_glue_workflow.arn
}
