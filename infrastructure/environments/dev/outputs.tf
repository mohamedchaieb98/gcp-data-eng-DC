output "tfstate_bucket" {
  value = google_storage_bucket.tfstate.name
}

output "artifact_registry_repo" {
  value = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.data_platform.repository_id}"
}

output "landing_bucket" {
  value = module.storage.landing_bucket_name
}

output "dataflow_bucket" {
  value = module.storage.dataflow_bucket_name
}

output "ecommerce_topic_id" {
  value = module.pubsub.ecommerce_topic_id
}

output "ecommerce_subscription_id" {
  value = module.pubsub.ecommerce_subscription_id
}

output "ecommerce_dlq_topic_id" {
  value = module.pubsub.ecommerce_dlq_topic_id
}

output "product_updated_topic_id" {
  value = module.pubsub.product_updated_topic_id
}

output "ecommerce_customer_topic_id" {
  value = module.pubsub.ecommerce_customer_topic_id
}

output "ecommerce_customer_subscription_id" {
  value = module.pubsub.ecommerce_customer_subscription_id
}

output "ecommerce_customer_dlq_topic_id" {
  value = module.pubsub.ecommerce_customer_dlq_topic_id
}

output "customer_updated_topic_id" {
  value = module.pubsub.customer_updated_topic_id
}

output "service_accounts" {
  value = {
    dataflow_ingestion    = module.iam.dataflow_ingestion_sa_email
    dataflow_propagation  = module.iam.dataflow_propagation_sa_email
    cloud_run_api         = module.iam.cloud_run_api_sa_email
    composer_orchestrator = module.iam.composer_orchestrator_sa_email
    ci_cd                 = module.iam.ci_cd_sa_email
  }
}
