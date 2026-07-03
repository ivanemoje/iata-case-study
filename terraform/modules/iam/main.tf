locals {
  msk_topic_resource = "${replace(var.msk_cluster_arn, ":cluster/", ":topic/")}/*"
  msk_group_resource = "${replace(var.msk_cluster_arn, ":cluster/", ":group/")}/*"
}

resource "aws_iam_role" "lambda_acquire" {
  name = "${var.project}-lambda-acquire"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
      Action = "sts:AssumeRole"
    }]
  })
  tags = { Project = var.project }
}

resource "aws_iam_role_policy_attachment" "lambda_basic" {
  role       = aws_iam_role.lambda_acquire.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

resource "aws_iam_role_policy" "lambda_acquire" {
  name = "${var.project}-lambda-acquire"
  role = aws_iam_role.lambda_acquire.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = ["s3:PutObject", "s3:AbortMultipartUpload"]
        Resource = "${var.lake_bucket_arn}/*"
      },
      {
        Effect = "Allow"
        Action = ["dynamodb:GetItem", "dynamodb:PutItem"]
        Resource = var.processed_files_table_arn
      },
      {
        Effect = "Allow"
        Action = "sns:Publish"
        Resource = var.notification_topic_arn
      }
    ]
  })
}

resource "aws_iam_role" "glue" {
  name = "${var.project}-glue"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Principal = { Service = "glue.amazonaws.com" }
      Action = "sts:AssumeRole"
    }]
  })
  tags = { Project = var.project }
}

resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

resource "aws_iam_role_policy" "glue_pipeline" {
  name = "${var.project}-glue-pipeline"
  role = aws_iam_role.glue.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid = "LakeStorage"
        Effect = "Allow"
        Action = [
          "s3:GetObject", "s3:GetObjectVersion", "s3:PutObject", "s3:DeleteObject",
          "s3:ListBucket", "s3:GetBucketLocation", "s3:AbortMultipartUpload",
          "s3:ListBucketMultipartUploads", "s3:ListMultipartUploadParts"
        ]
        Resource = [var.lake_bucket_arn, "${var.lake_bucket_arn}/*"]
      },
      {
        Sid = "Catalog"
        Effect = "Allow"
        Action = [
          "glue:GetDatabase", "glue:GetDatabases", "glue:CreateTable", "glue:GetTable",
          "glue:GetTables", "glue:UpdateTable", "glue:DeleteTable", "glue:GetPartition",
          "glue:GetPartitions", "glue:CreatePartition", "glue:BatchCreatePartition",
          "glue:UpdatePartition", "glue:DeletePartition", "glue:BatchDeletePartition"
        ]
        Resource = [
          "arn:aws:glue:${var.aws_region}:${var.account_id}:catalog",
          "arn:aws:glue:${var.aws_region}:${var.account_id}:database/${var.glue_database_name}",
          "arn:aws:glue:${var.aws_region}:${var.account_id}:table/${var.glue_database_name}/*"
        ]
      },
      {
        Sid = "PipelineState"
        Effect = "Allow"
        Action = ["dynamodb:GetItem", "dynamodb:PutItem", "dynamodb:UpdateItem", "dynamodb:Scan"]
        Resource = var.processed_files_table_arn
      },
      {
        Sid = "Notifications"
        Effect = "Allow"
        Action = "sns:Publish"
        Resource = var.notification_topic_arn
      },
      {
        Sid = "MSKControlPlane"
        Effect = "Allow"
        Action = ["kafka:DescribeCluster", "kafka:DescribeClusterV2", "kafka:GetBootstrapBrokers"]
        Resource = var.msk_cluster_arn
      },
      {
        Sid = "MSKClusterDataPlane"
        Effect = "Allow"
        Action = ["kafka-cluster:Connect", "kafka-cluster:DescribeCluster"]
        Resource = var.msk_cluster_arn
      },
      {
        Sid = "MSKTopicDataPlane"
        Effect = "Allow"
        Action = ["kafka-cluster:DescribeTopic", "kafka-cluster:ReadData", "kafka-cluster:WriteData"]
        Resource = local.msk_topic_resource
      },
      {
        Sid = "MSKConsumerGroups"
        Effect = "Allow"
        Action = ["kafka-cluster:DescribeGroup", "kafka-cluster:AlterGroup"]
        Resource = local.msk_group_resource
      }
    ]
  })
}
