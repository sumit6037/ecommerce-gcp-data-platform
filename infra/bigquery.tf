locals {
  schemas  = jsondecode(file("${path.module}/table_schemas.json"))
  datasets = toset(["staging", "curated", "marts", "vault", "ops"])
  dataset_grants = {
    "publisher-staging" = { dataset = "staging", identity = "publisher", role = "roles/bigquery.dataEditor" }
    "publisher-curated" = { dataset = "curated", identity = "publisher", role = "roles/bigquery.dataEditor" }
    "publisher-marts"   = { dataset = "marts", identity = "publisher", role = "roles/bigquery.dataEditor" }
    "publisher-ops"     = { dataset = "ops", identity = "publisher", role = "roles/bigquery.dataEditor" }
    "airflow-ops"       = { dataset = "ops", identity = "airflow", role = "roles/bigquery.dataEditor" }
    "status-ops"        = { dataset = "ops", identity = "status-api", role = "roles/bigquery.dataViewer" }
    "lookup-vault"      = { dataset = "vault", identity = "pii-lookup", role = "roles/bigquery.dataViewer" }
    "writer-vault"      = { dataset = "vault", identity = "vault-writer", role = "roles/bigquery.dataEditor" }
    "eraser-staging"    = { dataset = "staging", identity = "eraser", role = "roles/bigquery.dataEditor" }
    "eraser-curated"    = { dataset = "curated", identity = "eraser", role = "roles/bigquery.dataEditor" }
    "eraser-vault"      = { dataset = "vault", identity = "eraser", role = "roles/bigquery.dataEditor" }
    "eraser-ops"        = { dataset = "ops", identity = "eraser", role = "roles/bigquery.dataEditor" }
  }
}
resource "google_bigquery_dataset" "datasets" {
  for_each                    = local.datasets
  dataset_id                  = each.key
  location                    = var.region
  delete_contents_on_destroy  = var.force_destroy
  max_time_travel_hours       = 48
  default_table_expiration_ms = each.key == "staging" ? 86400000 : null
  description                 = "Commerce ${each.key}; owner commerce-engineering"
  labels                      = { owner = "commerce-engineering", classification = each.key == "vault" ? "restricted-pii" : "internal" }
  depends_on                  = [google_project_service.apis]
}
resource "google_bigquery_table" "tables" {
  for_each            = local.schemas
  dataset_id          = google_bigquery_dataset.datasets[each.value.dataset].dataset_id
  table_id            = each.value.table
  deletion_protection = false
  description         = each.value.description
  schema              = jsonencode(each.value.fields)
  clustering          = each.value.clustering
  labels              = { owner = "commerce-engineering", classification = each.value.dataset == "vault" ? "restricted-pii" : "internal" }
  dynamic "time_partitioning" {
    for_each = each.value.partition_field == null ? [] : [each.value.partition_field]
    content {
      type  = "DAY"
      field = time_partitioning.value
    }
  }
}
resource "google_bigquery_dataset_access" "runtime" {
  for_each      = local.dataset_grants
  dataset_id    = google_bigquery_dataset.datasets[each.value.dataset].dataset_id
  role          = each.value.role
  user_by_email = google_service_account.runtime[each.value.identity].email
}
resource "google_bigquery_dataset_access" "analyst" {
  dataset_id     = google_bigquery_dataset.datasets["marts"].dataset_id
  role           = "READER"
  group_by_email = var.persona_identity_type == "group" ? var.analyst_group : null
  user_by_email  = var.persona_identity_type == "user" ? var.analyst_group : null
}
resource "google_bigquery_dataset_access" "authorized_marts" {
  dataset_id = google_bigquery_dataset.datasets["curated"].dataset_id
  dataset {
    dataset {
      project_id = var.project_id
      dataset_id = google_bigquery_dataset.datasets["marts"].dataset_id
    }
    target_types = ["VIEWS"]
  }
}
resource "google_bigquery_dataset_access" "authorized_marts_ops" {
  dataset_id = google_bigquery_dataset.datasets["ops"].dataset_id
  dataset {
    dataset {
      project_id = var.project_id
      dataset_id = google_bigquery_dataset.datasets["marts"].dataset_id
    }
    target_types = ["VIEWS"]
  }
}
resource "google_project_iam_member" "analyst_jobs" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "${var.persona_identity_type}:${var.analyst_group}"
}
resource "google_bigquery_table_iam_member" "audit_writer" {
  dataset_id = "ops"
  table_id   = google_bigquery_table.tables["ops.lookup_audit"].table_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.runtime["pii-lookup"].email}"
}
resource "google_bigquery_table_iam_member" "vault_tombstones" {
  dataset_id = "ops"
  table_id   = google_bigquery_table.tables["ops.tombstones"].table_id
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${google_service_account.runtime["vault-writer"].email}"
}
resource "google_bigquery_table" "marts" {
  for_each            = fileset("${path.module}/../sql/marts", "*.sql")
  dataset_id          = google_bigquery_dataset.datasets["marts"].dataset_id
  table_id            = regex("marts\\.([a-z_]+)", file("${path.module}/../sql/marts/${each.key}"))[0]
  deletion_protection = false
  description         = "Versioned commerce reporting view; owner commerce-engineering; classification internal"
  labels              = { owner = "commerce-engineering", classification = "internal" }
  view {
    use_legacy_sql = false
    query          = replace(replace(file("${path.module}/../sql/marts/${each.key}"), "{project}", var.project_id), "/(?s)^CREATE OR REPLACE VIEW `[^`]+` AS\\s*/", "")
  }
  depends_on = [google_bigquery_table.tables]
}
