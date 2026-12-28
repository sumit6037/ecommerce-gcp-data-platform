locals {
  bucket_grants = {
    source     = { "orders-api" = "roles/storage.objectUser", "file-generator" = "roles/storage.objectUser", "eraser" = "roles/storage.objectAdmin" }
    landing    = { "file-generator" = "roles/storage.objectUser", "airflow" = "roles/storage.objectViewer", "eraser" = "roles/storage.objectAdmin" }
    raw        = { "orders-extractor" = "roles/storage.objectUser", "airflow" = "roles/storage.objectUser", "spark" = "roles/storage.objectViewer", "vault-writer" = "roles/storage.objectViewer", "eraser" = "roles/storage.objectAdmin" }
    processed  = { "spark" = "roles/storage.objectUser", "publisher" = "roles/storage.objectViewer", "airflow" = "roles/storage.objectViewer", "eraser" = "roles/storage.objectAdmin" }
    quarantine = { "spark" = "roles/storage.objectUser", "eraser" = "roles/storage.objectAdmin" }
    ops        = { "eraser" = "roles/storage.objectUser", "airflow" = "roles/storage.objectUser" }
    audit      = { "eraser" = "roles/storage.objectCreator" }
    artifacts  = { "airflow" = "roles/storage.objectViewer", "spark" = "roles/storage.objectViewer", "build" = "roles/storage.objectUser" }
  }
  flattened_buckets = merge([for bucket, grants in local.bucket_grants : {
    for identity, role in grants : "${bucket}-${identity}" => { bucket = bucket, identity = identity, role = role }
  }]...)
  project_roles = merge(
    { for name in local.identities : "${name}-logging" => { identity = name, role = "roles/logging.logWriter" } },
    { for name in ["orders-api", "orders-extractor", "airflow", "publisher", "eraser"] : "${name}-coordination" => { identity = name, role = "roles/datastore.user" } },
    { for name in ["publisher", "status-api", "pii-lookup", "vault-writer", "eraser", "airflow"] : "${name}-query" => { identity = name, role = "roles/bigquery.jobUser" } },
    { "airflow-dataproc" = { identity = "airflow", role = "roles/dataproc.editor" },
      "spark-worker"     = { identity = "spark", role = "roles/dataproc.worker" },
      "spark-lineage"    = { identity = "spark", role = "roles/datalineage.producer" },
    "airflow-metrics" = { identity = "airflow", role = "roles/monitoring.metricWriter" } }
  )
  secret_grants = {
    "api-orders"       = { name = "api-token", identity = "orders-api" }
    "api-extractor"    = { name = "api-token", identity = "orders-extractor" }
    "key-spark"        = { name = "token-key", identity = "spark" }
    "key-lookup"       = { name = "token-key", identity = "pii-lookup" }
    "key-vault"        = { name = "token-key", identity = "vault-writer" }
    "key-eraser"       = { name = "token-key", identity = "eraser" }
    "airflow-password" = { name = "airflow-password", identity = "airflow" }
  }
}
resource "google_storage_bucket_iam_member" "runtime" {
  for_each = local.flattened_buckets
  bucket   = google_storage_bucket.layers[each.value.bucket].name
  role     = each.value.role
  member   = "serviceAccount:${google_service_account.runtime[each.value.identity].email}"
}
resource "google_project_iam_member" "runtime" {
  for_each = local.project_roles
  project  = var.project_id
  role     = each.value.role
  member   = "serviceAccount:${google_service_account.runtime[each.value.identity].email}"
}
# Cloud Run long-running operations are regional project resources, outside the
# individual job IAM policy used to authorize job execution.
resource "google_project_iam_custom_role" "airflow_operations" {
  project     = var.project_id
  role_id     = "commerceAirflowOperations"
  title       = "Commerce Airflow operation polling"
  description = "Read Cloud Run operation completion without project-wide job administration."
  permissions = ["run.operations.get"]
}
resource "google_project_iam_member" "airflow_operations" {
  project = var.project_id
  role    = google_project_iam_custom_role.airflow_operations.name
  member  = "serviceAccount:${google_service_account.runtime["airflow"].email}"
}
resource "google_secret_manager_secret_iam_member" "runtime" {
  for_each  = local.secret_grants
  secret_id = google_secret_manager_secret.secrets[each.value.name].id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${google_service_account.runtime[each.value.identity].email}"
}
resource "google_artifact_registry_repository_iam_member" "builder" {
  location   = var.region
  repository = google_artifact_registry_repository.images.name
  role       = "roles/artifactregistry.writer"
  member     = "serviceAccount:${google_service_account.runtime["build"].email}"
}
resource "google_artifact_registry_repository_iam_member" "spark_reader" {
  location   = var.region
  repository = google_artifact_registry_repository.images.name
  role       = "roles/artifactregistry.reader"
  member     = "serviceAccount:${google_service_account.runtime["spark"].email}"
}
resource "google_service_account_iam_member" "airflow_spark" {
  service_account_id = google_service_account.runtime["spark"].name
  role               = "roles/iam.serviceAccountUser"
  member             = "serviceAccount:${google_service_account.runtime["airflow"].email}"
}
resource "google_storage_bucket_iam_member" "vault_history_writer" {
  bucket = google_storage_bucket.layers["raw"].name
  role   = "roles/storage.objectUser"
  member = "serviceAccount:${google_service_account.runtime["vault-writer"].email}"
  condition {
    title      = "tokenized-history-only"
    expression = "resource.name.startsWith('projects/_/buckets/${google_storage_bucket.layers["raw"].name}/objects/customer_history/')"
  }
}
