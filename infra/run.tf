locals {
  services = toset(["orders-api", "status-api", "pii-lookup"])
  jobs = {
    seed      = { identity = "file-generator", command = "seed", source = "all" }
    advance   = { identity = "file-generator", command = "advance", source = "all" }
    release   = { identity = "file-generator", command = "release", source = "all" }
    items     = { identity = "file-generator", command = "generate", source = "items" }
    customers = { identity = "file-generator", command = "generate", source = "customers" }
    products  = { identity = "file-generator", command = "generate", source = "products" }
    fx        = { identity = "file-generator", command = "generate", source = "fx" }
    extractor = { identity = "orders-extractor", command = "extract", source = "orders" }
    publisher = { identity = "publisher", command = "publish", source = "all" }
    vault     = { identity = "vault-writer", command = "vault", source = "customers" }
    eraser    = { identity = "eraser", command = "delete", source = "all" }
  }
}
resource "google_cloud_run_v2_service" "api" {
  for_each            = local.services
  name                = "commerce-${each.key}"
  location            = var.region
  deletion_protection = false
  ingress             = "INGRESS_TRAFFIC_ALL"
  custom_audiences    = each.key == "pii-lookup" ? ["https://commerce-pii.${var.project_id}.internal"] : []
  template {
    service_account = google_service_account.runtime[each.key].email
    timeout         = "120s"
    scaling { max_instance_count = 3 }
    containers {
      image = local.image
      resources { limits = { cpu = "1", memory = "1Gi" } }
      env {
        name  = "SERVICE"
        value = each.key
      }
      env {
        name  = "SERVICE_AUDIENCE"
        value = "https://commerce-pii.${var.project_id}.internal"
      }
      dynamic "env" {
        for_each = local.common_env
        content {
          name  = env.key
          value = env.value
        }
      }
      dynamic "env" {
        for_each = each.key == "orders-api" ? { API_TOKEN_SECRET = "api-token" } : each.key == "pii-lookup" ? { TOKEN_KEY_SECRET = "token-key" } : {}
        content {
          name  = env.key
          value = "${google_secret_manager_secret.secrets[env.value].id}/versions/latest"
        }
      }
      startup_probe {
        http_get { path = "/health" }
      }
    }
  }
  depends_on = [google_project_service.apis, google_secret_manager_secret_version.secrets]
}
resource "google_cloud_run_v2_service_iam_member" "orders_public" {
  location = var.region
  name     = google_cloud_run_v2_service.api["orders-api"].name
  role     = "roles/run.invoker"
  member   = "allUsers"
}
resource "google_cloud_run_v2_service_iam_member" "support" {
  location = var.region
  name     = google_cloud_run_v2_service.api["pii-lookup"].name
  role     = "roles/run.invoker"
  member   = "${var.persona_identity_type}:${var.support_group}"
}
resource "google_cloud_run_v2_service_iam_member" "status" {
  for_each = toset([var.support_group, var.analyst_group, var.engineer_group])
  location = var.region
  name     = google_cloud_run_v2_service.api["status-api"].name
  role     = "roles/run.invoker"
  member   = "${var.persona_identity_type}:${each.key}"
}
resource "google_cloud_run_v2_job" "jobs" {
  for_each            = local.jobs
  name                = "commerce-${each.key}"
  location            = var.region
  deletion_protection = false
  template {
    template {
      service_account = google_service_account.runtime[each.value.identity].email
      timeout         = "3600s"
      max_retries     = 0
      containers {
        image   = local.image
        command = ["python", "-m", "commerce.jobs"]
        args    = [each.value.command]
        resources { limits = { cpu = "2", memory = "4Gi" } }
        dynamic "env" {
          for_each = merge(local.common_env, {
            SOURCE            = each.value.source
            AUTO_CORRECTIONS  = "true"
            SOURCE_DAY_OFFSET = "1"
            ORDERS_URL        = google_cloud_run_v2_service.api["orders-api"].uri
            API_TOKEN_SECRET  = "${google_secret_manager_secret.secrets["api-token"].id}/versions/latest"
            TOKEN_KEY_SECRET  = "${google_secret_manager_secret.secrets["token-key"].id}/versions/latest"
          })
          content {
            name  = env.key
            value = env.value
          }
        }
      }
    }
  }
}
resource "google_cloud_run_v2_job_iam_member" "airflow" {
  for_each = { for name, job in local.jobs : name => job if contains(["extractor", "publisher", "vault"], name) }
  location = var.region
  name     = google_cloud_run_v2_job.jobs[each.key].name
  role     = "roles/run.developer"
  member   = "serviceAccount:${google_service_account.runtime["airflow"].email}"
}
resource "google_cloud_run_v2_job_iam_member" "scheduler" {
  for_each = toset(["advance", "items", "customers", "products", "fx", "release"])
  location = var.region
  name     = google_cloud_run_v2_job.jobs[each.key].name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${google_service_account.runtime["scheduler"].email}"
}
resource "google_cloud_scheduler_job" "sources" {
  for_each  = { advance = "5 * * * *", release = "*/15 * * * *", items = "0 2 * * *", customers = "0 1 * * *", products = "0 1 * * 0", fx = "0 1 * * *" }
  name      = "commerce-${each.key}"
  schedule  = each.value
  time_zone = "UTC"
  region    = var.region
  http_target {
    uri         = "https://${var.region}-run.googleapis.com/apis/run.googleapis.com/v1/namespaces/${var.project_id}/jobs/${google_cloud_run_v2_job.jobs[each.key].name}:run"
    http_method = "POST"
    oauth_token { service_account_email = google_service_account.runtime["scheduler"].email }
  }
}
