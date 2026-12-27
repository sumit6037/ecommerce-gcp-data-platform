variable "project_id" { type = string }
variable "billing_account" { type = string }
variable "notification_email" { type = string }
variable "analyst_group" { type = string }
variable "support_group" { type = string }
variable "engineer_group" { type = string }
variable "source_epoch" { type = string }
variable "region" {
  type    = string
  default = "us-central1"
}
variable "image_tag" {
  type    = string
  default = "v1"
}
variable "budget_usd" {
  type    = number
  default = 50
}
variable "force_destroy" {
  type    = bool
  default = false
}
variable "airflow_machine_type" {
  type    = string
  default = "e2-standard-2"
}
