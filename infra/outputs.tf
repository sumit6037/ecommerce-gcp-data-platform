output "image" { value = local.image }
output "buckets" { value = { for name, bucket in google_storage_bucket.layers : name => bucket.name } }
output "services" { value = { for name, service in google_cloud_run_v2_service.api : name => service.uri } }
output "airflow_vm" { value = google_compute_instance.airflow.name }
