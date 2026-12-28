mock_provider "google" {}
mock_provider "random" {}

variables {
  project_id         = "commerce-persona-test"
  notification_email = "operator@example.com"
  analyst_group      = "analyst@example.com"
  support_group      = "support@example.com"
  engineer_group     = "engineer@example.com"
  source_epoch       = "2026-10-29T00:00:00Z"
  enable_budget      = false
}

run "group_personas_remain_the_default" {
  command = plan
  assert {
    condition     = google_bigquery_dataset_access.analyst.group_by_email == "analyst@example.com" && google_bigquery_dataset_access.analyst.user_by_email == null
    error_message = "Default analyst access must use a Google Group."
  }
  assert {
    condition     = google_cloud_run_v2_service_iam_member.support.member == "group:support@example.com"
    error_message = "Default support invocation must remain group-based."
  }
}

run "airflow_can_poll_project_operations" {
  command = plan
  assert {
    condition     = toset(google_project_iam_custom_role.airflow_operations.permissions) == toset(["run.operations.get"])
    error_message = "Airflow needs project-level operation polling without additional administration permissions."
  }
  assert {
    condition     = google_project_iam_member.airflow_operations.project == var.project_id
    error_message = "Regional operation polling must be granted at project scope."
  }
}

run "explicit_user_setup_uses_user_principals" {
  command = plan
  variables {
    persona_identity_type = "user"
    analyst_group         = "operator@gmail.com"
    support_group         = "operator@gmail.com"
    engineer_group        = "operator@gmail.com"
  }
  assert {
    condition     = google_bigquery_dataset_access.analyst.user_by_email == "operator@gmail.com" && google_bigquery_dataset_access.analyst.group_by_email == null
    error_message = "Individual analysts must use user_by_email, not group_by_email."
  }
  assert {
    condition     = google_project_iam_member.analyst_jobs.member == "user:operator@gmail.com" && google_cloud_run_v2_service_iam_member.support.member == "user:operator@gmail.com"
    error_message = "Individual accounts must use the user: IAM prefix."
  }
  assert {
    condition     = google_cloud_run_v2_service_iam_member.status["operator@gmail.com"].member == "user:operator@gmail.com"
    error_message = "Status access must use the configured principal type, including a shared initial operator."
  }
}

run "alert_conditions_have_specific_resource_types" {
  command = plan
  assert {
    condition = alltrue(flatten([
      for policy in values(google_monitoring_alert_policy.failures) : [
        for condition in policy.conditions :
        can(regex("resource\\.type=\"(cloud_run_job|cloud_dataproc_batch|gce_instance|global)\"", condition.condition_threshold[0].filter))
      ]
    ]))
    error_message = "Every metric alert condition must restrict resource.type."
  }
  assert {
    condition     = alltrue([for policy in values(google_monitoring_alert_policy.failures) : length(policy.conditions) == 4 && policy.combiner == "OR"])
    error_message = "Alerts must cover Cloud Run jobs, Spark batches and Airflow global/VM logs."
  }
}
