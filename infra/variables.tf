variable "project_id" { type = string }
variable "billing_account" {
  description = "Billing account ID; only needed when enable_budget is true."
  type        = string
  default     = null
}
variable "enable_budget" {
  description = "Create the optional billing budget; project billing must remain enabled independently."
  type        = bool
  default     = true
}
variable "notification_email" { type = string }
variable "analyst_group" { type = string }
variable "support_group" { type = string }
variable "engineer_group" { type = string }
variable "persona_identity_type" {
  description = "Use group for assessment personas, or explicitly select user for initial deployment with individual Google accounts. The *_group variables then contain user emails."
  type        = string
  default     = "group"
  validation {
    condition     = contains(["group", "user"], var.persona_identity_type)
    error_message = "persona_identity_type must be group or user."
  }
}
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
  description = "Legacy USD alert amount; prefer budget_amount and budget_currency."
  type        = number
  default     = 50
}
variable "budget_currency" {
  description = "Currency matching the billing account, for example USD or INR."
  type        = string
  default     = "USD"
  validation {
    condition     = can(regex("^[A-Z]{3}$", var.budget_currency))
    error_message = "budget_currency must be an uppercase ISO currency code."
  }
}
variable "budget_amount" {
  description = "Alert budget in whole units of budget_currency; required for non-USD budgets."
  type        = number
  default     = null
  validation {
    condition     = var.budget_amount == null ? true : var.budget_amount > 0 && floor(var.budget_amount) == var.budget_amount
    error_message = "budget_amount must be a positive whole number."
  }
}
variable "force_destroy" {
  type    = bool
  default = false
}
variable "airflow_machine_type" {
  type    = string
  default = "e2-standard-2"
}
