variable "enable_acceptance_personas" {
  description = "Create isolated analyst/support service accounts for live scenario 11."
  type        = bool
  default     = false
}
variable "acceptance_operator_email" {
  description = "Google user permitted to impersonate the two acceptance personas; no key files."
  type        = string
  default     = ""
}

resource "google_project_service" "acceptance_credentials" {
  count              = var.enable_acceptance_personas ? 1 : 0
  project            = var.project_id
  service            = "iamcredentials.googleapis.com"
  disable_on_destroy = false
}
resource "google_service_account" "acceptance_persona" {
  for_each     = var.enable_acceptance_personas ? toset(["analyst", "support"]) : toset([])
  project      = var.project_id
  account_id   = "commerce-test-${each.key}"
  display_name = "Commerce acceptance ${each.key}"
  depends_on   = [google_project_service.acceptance_credentials, google_project_service.apis]
}
resource "google_service_account_iam_member" "acceptance_impersonation" {
  for_each           = google_service_account.acceptance_persona
  service_account_id = each.value.name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = "user:${var.acceptance_operator_email}"
  lifecycle {
    precondition {
      condition     = can(regex("^[^@[:space:]]+@[^@[:space:]]+\\.[^@[:space:]]+$", var.acceptance_operator_email))
      error_message = "Set acceptance_operator_email to the real Google user running the acceptance suite."
    }
  }
}
resource "google_project_iam_member" "acceptance_analyst_jobs" {
  count   = var.enable_acceptance_personas ? 1 : 0
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.acceptance_persona["analyst"].email}"
}
resource "google_bigquery_dataset_access" "acceptance_marts" {
  count         = var.enable_acceptance_personas ? 1 : 0
  project       = var.project_id
  dataset_id    = google_bigquery_dataset.datasets["marts"].dataset_id
  role          = "READER"
  user_by_email = google_service_account.acceptance_persona["analyst"].email
}
resource "google_cloud_run_v2_service_iam_member" "acceptance_support" {
  count    = var.enable_acceptance_personas ? 1 : 0
  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_service.api["pii-lookup"].name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${google_service_account.acceptance_persona["support"].email}"
}
