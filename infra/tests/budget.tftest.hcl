# Mock providers ensure these checks never contact GCP or create billable resources.
mock_provider "google" {
  mock_data "google_project" {
    defaults = {
      number = "123456789012"
    }
  }
}
mock_provider "random" {}

variables {
  project_id         = "commerce-budget-test"
  notification_email = "operator@example.com"
  analyst_group      = "analyst@example.com"
  support_group      = "support@example.com"
  engineer_group     = "engineer@example.com"
  source_epoch       = "2026-10-29T00:00:00Z"
}

run "budget_can_be_deferred_without_billing_account_id" {
  command = plan
  variables {
    enable_budget = false
  }
  assert {
    condition     = length(google_billing_budget.platform) == 0
    error_message = "A deferred budget must not create a billing budget."
  }
  assert {
    condition     = !contains(keys(google_project_service.apis), "billingbudgets.googleapis.com")
    error_message = "Budget API must be excluded when budget automation is deferred."
  }
}

run "budget_can_be_enabled_later_in_inr" {
  command = plan
  variables {
    enable_budget   = true
    billing_account = "ABC123-DEF456-ABC789"
    budget_currency = "INR"
    budget_amount   = 1000
  }
  assert {
    condition     = length(google_billing_budget.platform) == 1
    error_message = "Enabling the budget must create exactly one budget."
  }
  assert {
    condition     = google_billing_budget.platform[0].amount[0].specified_amount[0].currency_code == "INR"
    error_message = "The later budget must use the specified billing currency."
  }
  assert {
    condition     = google_billing_budget.platform[0].amount[0].specified_amount[0].units == "1000"
    error_message = "The later budget must use the specified whole-currency-unit amount."
  }
}
