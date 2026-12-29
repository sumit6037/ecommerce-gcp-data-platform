mock_provider "google" {}
mock_provider "random" {}

variables {
  project_id         = "commerce-acceptance-test"
  notification_email = "operator@example.com"
  analyst_group      = "analysts@example.com"
  support_group      = "support@example.com"
  engineer_group     = "engineers@example.com"
  source_epoch       = "2026-10-29T00:00:00Z"
  enable_budget      = false
}

run "acceptance_personas_are_opt_in" {
  command = plan
  assert {
    condition     = length(google_service_account.acceptance_persona) == 0 && length(google_service_account_iam_member.acceptance_impersonation) == 0
    error_message = "Acceptance identities must not be created by default."
  }
}
run "acceptance_personas_have_distinct_limited_roles" {
  command = plan
  variables {
    enable_acceptance_personas = true
    acceptance_operator_email  = "operator@example.com"
  }
  assert {
    condition     = toset(keys(google_service_account.acceptance_persona)) == toset(["analyst", "support"])
    error_message = "Scenario 11 requires distinct analyst/support service accounts."
  }
  assert {
    condition     = google_bigquery_dataset_access.acceptance_marts[0].role == "READER" && google_bigquery_dataset_access.acceptance_marts[0].dataset_id == "marts" && google_project_iam_member.acceptance_analyst_jobs[0].role == "roles/bigquery.jobUser"
    error_message = "Analyst must only receive marts access and query-job creation."
  }
  assert {
    condition     = google_cloud_run_v2_service_iam_member.acceptance_support[0].role == "roles/run.invoker" && alltrue([for grant in values(google_service_account_iam_member.acceptance_impersonation) : grant.role == "roles/iam.serviceAccountTokenCreator" && grant.member == "user:operator@example.com"])
    error_message = "Support invocation and operator impersonation must be narrowly scoped."
  }
}
