resource "google_service_account" "dataflow_ingestion" {
  account_id   = "sa-df-ingest-${var.env}"
  display_name = "Dataflow Ingestion Pipelines (${var.env})"
  description  = "Runs batch and streaming Beam ingestion pipelines on Dataflow"
}

resource "google_service_account" "dataflow_propagation" {
  account_id   = "sa-df-prop-${var.env}"
  display_name = "Dataflow Propagation Pipelines (${var.env})"
  description  = "Propagates core model changes to Pub/Sub and MongoDB"
}

resource "google_service_account" "cloud_run_api" {
  account_id   = "sa-api-run-${var.env}"
  display_name = "Spring Boot Cloud Run API (${var.env})"
  description  = "Runtime identity for the product REST API on Cloud Run"
}

resource "google_service_account" "composer_orchestrator" {
  account_id   = "sa-composer-${var.env}"
  display_name = "Cloud Composer Orchestrator (${var.env})"
  description  = "Runs Airflow DAGs, triggers Dataflow Flex Templates and Dataform"
}

resource "google_service_account" "ci_cd" {
  account_id   = "sa-cicd-${var.env}"
  display_name = "CI/CD Deployment (${var.env})"
  description  = "Deploys images, Flex Templates, Cloud Run services, and Terraform"
}

# Project-level minimal runtime roles (resource-level bindings live in each resource module)
resource "google_project_iam_member" "dataflow_ingestion_worker" {
  project = var.project_id
  role    = "roles/dataflow.worker"
  member  = "serviceAccount:${google_service_account.dataflow_ingestion.email}"
}

resource "google_project_iam_member" "dataflow_ingestion_bq_job" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.dataflow_ingestion.email}"
}

resource "google_project_iam_member" "dataflow_ingestion_ar_reader" {
  project = var.project_id
  role    = "roles/artifactregistry.reader"
  member  = "serviceAccount:${google_service_account.dataflow_ingestion.email}"
}

resource "google_project_iam_member" "dataflow_propagation_worker" {
  project = var.project_id
  role    = "roles/dataflow.worker"
  member  = "serviceAccount:${google_service_account.dataflow_propagation.email}"
}

resource "google_project_iam_member" "dataflow_propagation_bq_job" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.dataflow_propagation.email}"
}

resource "google_project_iam_member" "dataflow_propagation_ar_reader" {
  project = var.project_id
  role    = "roles/artifactregistry.reader"
  member  = "serviceAccount:${google_service_account.dataflow_propagation.email}"
}

resource "google_project_iam_member" "cloud_run_api_log_writer" {
  project = var.project_id
  role    = "roles/logging.logWriter"
  member  = "serviceAccount:${google_service_account.cloud_run_api.email}"
}

resource "google_project_iam_member" "cloud_run_api_metric_writer" {
  project = var.project_id
  role    = "roles/monitoring.metricWriter"
  member  = "serviceAccount:${google_service_account.cloud_run_api.email}"
}

resource "google_project_iam_member" "composer_worker" {
  project = var.project_id
  role    = "roles/composer.worker"
  member  = "serviceAccount:${google_service_account.composer_orchestrator.email}"
}

resource "google_project_iam_member" "composer_dataflow_dev" {
  project = var.project_id
  role    = "roles/dataflow.developer"
  member  = "serviceAccount:${google_service_account.composer_orchestrator.email}"
}

resource "google_project_iam_member" "composer_dataform_editor" {
  project = var.project_id
  role    = "roles/dataform.editor"
  member  = "serviceAccount:${google_service_account.composer_orchestrator.email}"
}

resource "google_project_iam_member" "composer_bq_job" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.composer_orchestrator.email}"
}

# Composer needs to act as the Dataflow worker service accounts when launching Flex Templates
resource "google_service_account_iam_member" "composer_act_as_df_ingest" {
  service_account_id = google_service_account.dataflow_ingestion.name
  role               = "roles/iam.serviceAccountUser"
  member             = "serviceAccount:${google_service_account.composer_orchestrator.email}"
}

resource "google_service_account_iam_member" "composer_act_as_df_prop" {
  service_account_id = google_service_account.dataflow_propagation.name
  role               = "roles/iam.serviceAccountUser"
  member             = "serviceAccount:${google_service_account.composer_orchestrator.email}"
}

resource "google_project_iam_member" "cicd_ar_writer" {
  project = var.project_id
  role    = "roles/artifactregistry.writer"
  member  = "serviceAccount:${google_service_account.ci_cd.email}"
}

resource "google_project_iam_member" "cicd_run_admin" {
  project = var.project_id
  role    = "roles/run.admin"
  member  = "serviceAccount:${google_service_account.ci_cd.email}"
}

resource "google_service_account_iam_member" "cicd_act_as_cloud_run" {
  service_account_id = google_service_account.cloud_run_api.name
  role               = "roles/iam.serviceAccountUser"
  member             = "serviceAccount:${google_service_account.ci_cd.email}"
}

# Secret Manager containers (secret values are added out-of-band, never in Terraform)
resource "google_secret_manager_secret" "pricing_api_key" {
  secret_id = "pricing-api-key-${var.env}"

  replication {
    auto {}
  }
}

resource "google_secret_manager_secret" "mongodb_uri" {
  secret_id = "mongodb-uri-${var.env}"

  replication {
    auto {}
  }
}

resource "google_secret_manager_secret_iam_member" "df_ingest_pricing_key" {
  secret_id = google_secret_manager_secret.pricing_api_key.id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${google_service_account.dataflow_ingestion.email}"
}

resource "google_secret_manager_secret_iam_member" "df_prop_mongodb_uri" {
  secret_id = google_secret_manager_secret.mongodb_uri.id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${google_service_account.dataflow_propagation.email}"
}

resource "google_secret_manager_secret_iam_member" "api_mongodb_uri" {
  secret_id = google_secret_manager_secret.mongodb_uri.id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${google_service_account.cloud_run_api.email}"
}
