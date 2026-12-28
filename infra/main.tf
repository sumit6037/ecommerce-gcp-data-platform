locals {
  apis = toset(["run.googleapis.com", "artifactregistry.googleapis.com", "cloudbuild.googleapis.com",
    "storage.googleapis.com", "bigquery.googleapis.com", "dataproc.googleapis.com", "compute.googleapis.com",
    "firestore.googleapis.com", "secretmanager.googleapis.com", "cloudscheduler.googleapis.com",
    "monitoring.googleapis.com", "logging.googleapis.com",
  "iam.googleapis.com", "cloudresourcemanager.googleapis.com", "datalineage.googleapis.com"])
  identities = toset(["orders-api", "file-generator", "orders-extractor", "status-api", "pii-lookup",
  "spark", "airflow", "publisher", "vault-writer", "eraser", "scheduler", "build"])
  image      = "${var.region}-docker.pkg.dev/${var.project_id}/commerce/platform:${var.image_tag}"
  buckets    = toset(["source", "landing", "raw", "processed", "quarantine", "ops", "audit", "artifacts"])
  bucket_env = { for layer in local.buckets : "${upper(layer)}_BUCKET" => "${var.project_id}-commerce-${layer}" }
  common_env = merge(local.bucket_env, {
    GOOGLE_CLOUD_PROJECT = var.project_id
    SOURCE_EPOCH         = var.source_epoch
    HISTORY_DAYS         = "60"
    ORDER_COUNT          = "1000000"
    CUSTOMER_COUNT       = "200000"
    PRODUCT_COUNT        = "5000"
  })
}
resource "google_project_service" "apis" {
  for_each           = setunion(local.apis, var.enable_budget ? toset(["billingbudgets.googleapis.com"]) : toset([]))
  service            = each.key
  disable_on_destroy = false
}
resource "google_service_account" "runtime" {
  for_each     = local.identities
  account_id   = "commerce-${each.key}"
  display_name = "Commerce ${each.key}"
  depends_on   = [google_project_service.apis]
}
resource "google_artifact_registry_repository" "images" {
  location      = var.region
  repository_id = "commerce"
  format        = "DOCKER"
  depends_on    = [google_project_service.apis]
}
resource "google_storage_bucket" "layers" {
  for_each                    = local.buckets
  name                        = "${var.project_id}-commerce-${each.key}"
  location                    = var.region
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = var.force_destroy
  labels = {
    owner          = "commerce-engineering"
    classification = contains(["source", "landing", "raw"], each.key) ? "restricted" : "internal"
  }
  versioning { enabled = false }
  soft_delete_policy { retention_duration_seconds = 0 }
  lifecycle_rule {
    condition { age = contains(["source", "raw"], each.key) ? 90 : 30 }
    action { type = "Delete" }
  }
  dynamic "lifecycle_rule" {
    for_each = contains(["source", "landing", "raw"], each.key) ? [1] : []
    content {
      condition {
        age            = 7
        matches_prefix = ["customers/"]
      }
      action { type = "Delete" }
    }
  }
  depends_on = [google_project_service.apis]
}
resource "google_firestore_database" "coordination" {
  name             = "(default)"
  location_id      = var.region
  type             = "FIRESTORE_NATIVE"
  deletion_policy  = "DELETE"
  concurrency_mode = "PESSIMISTIC"
  depends_on       = [google_project_service.apis]
}
resource "google_firestore_field" "coordination_ttl" {
  collection = "coordination"
  field      = "ttl"
  ttl_config {}
  depends_on = [google_firestore_database.coordination]
}
resource "random_password" "secrets" {
  for_each = toset(["api-token", "token-key", "airflow-password"])
  length   = 48
  special  = false
}
resource "google_secret_manager_secret" "secrets" {
  for_each  = random_password.secrets
  secret_id = "commerce-${each.key}"
  replication {
    auto {}
  }
  depends_on = [google_project_service.apis]
}
resource "google_secret_manager_secret_version" "secrets" {
  for_each    = random_password.secrets
  secret      = google_secret_manager_secret.secrets[each.key].id
  secret_data = each.value.result
}
resource "google_project_iam_audit_config" "bigquery" {
  project = var.project_id
  service = "bigquery.googleapis.com"
  audit_log_config { log_type = "DATA_READ" }
  audit_log_config { log_type = "DATA_WRITE" }
}
