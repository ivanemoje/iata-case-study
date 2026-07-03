resource "aws_dynamodb_table" "processed_files" {
  name         = "${var.project}-pipeline-state"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "checksum_sha256"

  attribute {
    name = "checksum_sha256"
    type = "S"
  }

  point_in_time_recovery { enabled = true }
  server_side_encryption { enabled = true }
  tags = { Project = var.project }
}
