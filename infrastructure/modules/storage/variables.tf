variable "project_id" {
  description = "GCP project ID"
  type        = string
}

variable "region" {
  description = "Bucket location"
  type        = string
}

variable "env" {
  description = "Environment name (dev, preprod, prod)"
  type        = string
}

variable "bucket_prefix" {
  description = "Global unique prefix for GCS buckets (defaults to project_id)"
  type        = string
  default     = ""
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

variable "ci_cd_sa_email" {
  type = string
}
