variable "project_id" {
  description = "GCP project ID"
  type        = string
}

variable "bq_location" {
  description = "BigQuery location"
  type        = string
  default     = "EU"
}

variable "env" {
  description = "Environment name"
  type        = string
}

variable "raw_partition_expiration_ms" {
  description = "Default partition expiration for raw tables in ms (90 days)"
  type        = number
  default     = 7776000000
}

variable "dataflow_ingestion_sa_email" {
  type = string
}

variable "dataflow_propagation_sa_email" {
  type = string
}

variable "composer_orchestrator_sa_email" {
  type = string
}
