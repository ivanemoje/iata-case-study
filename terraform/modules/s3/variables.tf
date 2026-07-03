variable "project" { type = string }
variable "data_bucket_name" { type = string }
variable "athena_results_bucket_name" { type = string }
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
