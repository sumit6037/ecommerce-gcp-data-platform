resource "google_monitoring_notification_channel" "email" {
  display_name = "Commerce on-call"
  type         = "email"
  labels       = { email_address = var.notification_email }
  depends_on   = [google_project_service.apis]
}
resource "google_billing_budget" "platform" {
  billing_account = var.billing_account
  display_name    = "Commerce assessment budget"
  budget_filter { projects = ["projects/${data.google_project.current.number}"] }
  amount {
    specified_amount {
      currency_code = "USD"
      units         = tostring(var.budget_usd)
    }
  }
  threshold_rules { threshold_percent = 0.5 }
  threshold_rules { threshold_percent = 0.9 }
  threshold_rules { threshold_percent = 1.0 }
  all_updates_rule {
    monitoring_notification_channels = [google_monitoring_notification_channel.email.id]
    disable_default_iam_recipients   = false
  }
}
data "google_project" "current" { project_id = var.project_id }
resource "google_logging_metric" "events" {
  for_each = {
    failed_run = "severity>=ERROR AND (resource.type=\"cloud_run_job\" OR resource.type=\"cloud_dataproc_batch\" OR logName=\"projects/${var.project_id}/logs/commerce-airflow\")"
    dq_failure = "jsonPayload.message=~\"DQ_GATE_FAILED|MISSING_FX|SCHEMA_BREAK\""
    api_429    = "resource.type=\"cloud_run_revision\" AND (httpRequest.status=429 OR jsonPayload.message=~\"status=429\")"
    api_5xx    = "resource.type=\"cloud_run_revision\" AND httpRequest.status>=500"
  }
  name   = "commerce_${each.key}"
  filter = each.value
  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
  }
}
resource "google_monitoring_metric_descriptor" "freshness" {
  type         = "custom.googleapis.com/commerce/freshness_seconds"
  metric_kind  = "GAUGE"
  value_type   = "DOUBLE"
  display_name = "Source freshness seconds"
  labels {
    key        = "dataset"
    value_type = "STRING"
  }
}
resource "google_monitoring_metric_descriptor" "counts" {
  for_each     = toset(["pipeline_runs", "rows_processed", "quarantined_rows"])
  type         = "custom.googleapis.com/commerce/${each.key}"
  metric_kind  = "GAUGE"
  value_type   = "INT64"
  display_name = "Commerce daily ${each.key}"
}
resource "google_monitoring_alert_policy" "failures" {
  for_each     = toset(["failed_run", "dq_failure"])
  display_name = "Commerce ${each.key}"
  combiner     = "OR"
  conditions {
    display_name = "An actionable event occurred"
    condition_threshold {
      filter          = "metric.type=\"logging.googleapis.com/user/${google_logging_metric.events[each.key].name}\""
      comparison      = "COMPARISON_GT"
      threshold_value = 0
      duration        = "0s"
      aggregations {
        alignment_period   = "300s"
        per_series_aligner = "ALIGN_SUM"
      }
    }
  }
  notification_channels = [google_monitoring_notification_channel.email.id]
  documentation {
    mime_type = "text/markdown"
    content   = "Open the Airflow failed task log for DAG/task/logical date and run_id. Follow docs/runbook.md. Cloud logs: https://console.cloud.google.com/logs/query?project=${var.project_id}"
  }
}
resource "google_monitoring_alert_policy" "freshness" {
  display_name = "Commerce operational freshness over one hour"
  combiner     = "OR"
  conditions {
    display_name = "Orders source lag"
    condition_threshold {
      filter          = "metric.type=\"${google_monitoring_metric_descriptor.freshness.type}\" AND resource.type=\"global\""
      comparison      = "COMPARISON_GT"
      threshold_value = 3600
      duration        = "300s"
      aggregations {
        alignment_period   = "300s"
        per_series_aligner = "ALIGN_MAX"
      }
    }
  }
  notification_channels = [google_monitoring_notification_channel.email.id]
}
resource "google_monitoring_dashboard" "platform" {
  dashboard_json = jsonencode({
    displayName = "Commerce data platform"
    gridLayout = {
      columns = 2
      widgets = [for name, metric in {
        freshness         = google_monitoring_metric_descriptor.freshness.type
        pipeline_runs     = google_monitoring_metric_descriptor.counts["pipeline_runs"].type
        rows_processed    = google_monitoring_metric_descriptor.counts["rows_processed"].type
        quarantined_rows  = google_monitoring_metric_descriptor.counts["quarantined_rows"].type
        failed_runs       = "logging.googleapis.com/user/commerce_failed_run"
        quarantine_and_dq = "logging.googleapis.com/user/commerce_dq_failure"
        api_rate_limits   = "logging.googleapis.com/user/commerce_api_429"
        api_errors        = "logging.googleapis.com/user/commerce_api_5xx"
        } : {
        title = name
        xyChart = { dataSets = [{ timeSeriesQuery = { timeSeriesFilter = {
          filter      = "metric.type=\"${metric}\""
          aggregation = { alignmentPeriod = "300s", perSeriesAligner = startswith(metric, "custom.googleapis.com/") ? "ALIGN_MAX" : "ALIGN_SUM" }
        } } }] }
      }]
    }
  })
}
