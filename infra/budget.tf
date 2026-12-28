# Optional budget automation is independent from pipeline monitoring and project billing.
moved {
  from = google_billing_budget.platform
  to   = google_billing_budget.platform[0]
}

data "google_project" "budget_project" {
  count      = var.enable_budget ? 1 : 0
  project_id = var.project_id
}

resource "google_billing_budget" "platform" {
  count           = var.enable_budget ? 1 : 0
  billing_account = var.billing_account
  display_name    = "Commerce assessment budget"
  budget_filter {
    projects               = ["projects/${data.google_project.budget_project[0].number}"]
    credit_types_treatment = "EXCLUDE_ALL_CREDITS"
  }
  amount {
    specified_amount {
      currency_code = var.budget_currency
      units         = tostring(var.budget_amount != null ? var.budget_amount : var.budget_usd)
    }
  }
  threshold_rules { threshold_percent = 0.5 }
  threshold_rules { threshold_percent = 0.9 }
  threshold_rules { threshold_percent = 1.0 }
  all_updates_rule {
    monitoring_notification_channels = [google_monitoring_notification_channel.email.id]
    disable_default_iam_recipients   = false
  }
  lifecycle {
    precondition {
      condition     = can(regex("^[A-Fa-f0-9]{6}-[A-Fa-f0-9]{6}-[A-Fa-f0-9]{6}$", var.billing_account))
      error_message = "Set a valid billing_account ID to enable budget creation, or use enable_budget=false."
    }
    precondition {
      condition     = var.budget_currency == "USD" || var.budget_amount != null
      error_message = "Set budget_amount in the billing account currency when budget_currency is not USD."
    }
  }
}
