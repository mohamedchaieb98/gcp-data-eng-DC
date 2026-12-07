locals {
  required_apis = toset([
    "artifactregistry.googleapis.com",
    "bigquery.googleapis.com",
    "billingbudgets.googleapis.com",
    "cloudscheduler.googleapis.com",
    "composer.googleapis.com",
    "dataflow.googleapis.com",
    "dataform.googleapis.com",
    "iam.googleapis.com",
    "logging.googleapis.com",
    "monitoring.googleapis.com",
    "pubsub.googleapis.com",
    "run.googleapis.com",
    "secretmanager.googleapis.com",
    "storage.googleapis.com",
  ])
}

provider "google" {
  project = var.project_id
  region  = var.region
}

resource "google_project_service" "enabled_apis" {
  for_each           = local.required_apis
  project            = var.project_id
  service            = each.value
  disable_on_destroy = false
}

# Terraform remote state bucket (uncomment backend "gcs" in versions.tf after first apply)
resource "google_storage_bucket" "tfstate" {
  name                        = "${var.project_id}-tfstate"
  location                    = var.region
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"

  versioning {
    enabled = true
  }

  depends_on = [google_project_service.enabled_apis]
}

# Artifact Registry repository for Dataflow Flex Templates & Cloud Run API images
resource "google_artifact_registry_repository" "data_platform" {
  location      = var.region
  repository_id = "data-platform-${var.env}"
  description   = "Docker images for Dataflow Flex Templates and Cloud Run APIs (${var.env})"
  format        = "DOCKER"

  depends_on = [google_project_service.enabled_apis]
}

# Optional billing budget alert for cost protection
resource "google_billing_budget" "monthly" {
  count           = var.billing_account != "" ? 1 : 0
  billing_account = var.billing_account
  display_name    = "data-platform-${var.env}-monthly-budget"

  budget_filter {
    projects = ["projects/${var.project_id}"]
  }

  amount {
    specified_amount {
      currency_code = "EUR"
      units         = var.monthly_budget_amount
    }
  }

  threshold_rules {
    threshold_percent = 0.5
  }
  threshold_rules {
    threshold_percent = 0.8
  }
  threshold_rules {
    threshold_percent = 1.0
  }

  depends_on = [google_project_service.enabled_apis]
}

module "iam" {
  source     = "../../modules/iam"
  project_id = var.project_id
  env        = var.env

  depends_on = [google_project_service.enabled_apis]
}

module "storage" {
  source                         = "../../modules/storage"
  project_id                     = var.project_id
  region                         = var.region
  env                            = var.env
  bucket_prefix                  = var.bucket_prefix
  dataflow_ingestion_sa_email    = module.iam.dataflow_ingestion_sa_email
  dataflow_propagation_sa_email  = module.iam.dataflow_propagation_sa_email
  composer_orchestrator_sa_email = module.iam.composer_orchestrator_sa_email
  ci_cd_sa_email                 = module.iam.ci_cd_sa_email

  depends_on = [google_project_service.enabled_apis]
}

module "pubsub" {
  source                        = "../../modules/pubsub"
  project_id                    = var.project_id
  env                           = var.env
  dataflow_ingestion_sa_email   = module.iam.dataflow_ingestion_sa_email
  dataflow_propagation_sa_email = module.iam.dataflow_propagation_sa_email
  cloud_run_api_sa_email        = module.iam.cloud_run_api_sa_email

  depends_on = [google_project_service.enabled_apis]
}

module "bigquery" {
  source                         = "../../modules/bigquery"
  project_id                     = var.project_id
  bq_location                    = var.bq_location
  env                            = var.env
  dataflow_ingestion_sa_email    = module.iam.dataflow_ingestion_sa_email
  dataflow_propagation_sa_email  = module.iam.dataflow_propagation_sa_email
  composer_orchestrator_sa_email = module.iam.composer_orchestrator_sa_email

  depends_on = [google_project_service.enabled_apis]
}

module "monitoring" {
  source                          = "../../modules/monitoring"
  project_id                      = var.project_id
  env                             = var.env
  alert_email                     = var.alert_email
  ecommerce_subscription_name     = "ecommerce-product-events-sub-${var.env}"
  ecommerce_dlq_subscription_name = "ecommerce-product-events-dlq-sub-${var.env}"

  depends_on = [module.pubsub]
}
