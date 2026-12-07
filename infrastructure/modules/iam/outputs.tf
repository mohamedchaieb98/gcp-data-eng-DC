output "dataflow_ingestion_sa_email" {
  value = google_service_account.dataflow_ingestion.email
}

output "dataflow_propagation_sa_email" {
  value = google_service_account.dataflow_propagation.email
}

output "cloud_run_api_sa_email" {
  value = google_service_account.cloud_run_api.email
}

output "composer_orchestrator_sa_email" {
  value = google_service_account.composer_orchestrator.email
}

output "ci_cd_sa_email" {
  value = google_service_account.ci_cd.email
}

output "pricing_api_key_secret_id" {
  value = google_secret_manager_secret.pricing_api_key.secret_id
}

output "mongodb_uri_secret_id" {
  value = google_secret_manager_secret.mongodb_uri.secret_id
}
