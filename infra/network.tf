resource "google_compute_network" "platform" {
  name                    = "commerce"
  auto_create_subnetworks = false
  depends_on              = [google_project_service.apis]
}
resource "google_compute_subnetwork" "platform" {
  name                     = "commerce"
  region                   = var.region
  ip_cidr_range            = "10.44.0.0/20"
  network                  = google_compute_network.platform.id
  private_ip_google_access = true
}
resource "google_compute_firewall" "internal" {
  name          = "commerce-internal"
  network       = google_compute_network.platform.name
  source_ranges = ["10.44.0.0/20"]
  allow { protocol = "all" }
}
resource "google_compute_firewall" "iap" {
  name          = "commerce-iap-ssh"
  network       = google_compute_network.platform.name
  source_ranges = ["35.235.240.0/20"]
  target_tags   = ["airflow"]
  allow {
    protocol = "tcp"
    ports    = ["22"]
  }
}
resource "google_compute_instance" "airflow" {
  name         = "commerce-airflow"
  machine_type = var.airflow_machine_type
  zone         = "${var.region}-a"
  tags         = ["airflow"]
  boot_disk {
    initialize_params {
      image = "debian-cloud/debian-12"
      size  = 30
    }
  }
  network_interface {
    subnetwork = google_compute_subnetwork.platform.id
    access_config {}
  }
  service_account {
    email  = google_service_account.runtime["airflow"].email
    scopes = ["https://www.googleapis.com/auth/cloud-platform"]
  }
  metadata = {
    enable-oslogin = "TRUE"
    startup-script = templatefile("${path.module}/startup.sh.tftpl", {
      project          = var.project_id
      region           = var.region
      artifact_bucket  = google_storage_bucket.layers["artifacts"].name
      subnetwork       = google_compute_subnetwork.platform.id
      spark_sa         = google_service_account.runtime["spark"].email
      token_key_secret = "${google_secret_manager_secret.secrets["token-key"].id}/versions/latest"
      spark_image      = "${var.region}-docker.pkg.dev/${var.project_id}/commerce/spark:${var.image_tag}"
    })
  }
}
