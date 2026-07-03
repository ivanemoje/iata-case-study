variable "project" { type = string }
variable "private_subnet_ids" { type = list(string) }
variable "security_group_id" { type = string }
variable "topic_name" { type = string }
variable "topic_partition_count" {
  type    = number
  default = 6
}
variable "topic_retention_hours" {
  type    = number
  default = 168
}
variable "kafka_version" {
  type    = string
  default = "3.8.x"
}
variable "broker_instance_type" {
  type    = string
  default = "kafka.t3.small"
}
variable "broker_volume_size_gib" {
  type    = number
  default = 20
}
variable "log_retention_days" {
  type    = number
  default = 7
}
