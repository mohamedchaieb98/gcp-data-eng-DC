variable "project_id" {
  description = "GCP project ID"
  type        = string
}

variable "env" {
  description = "Environment name"
  type        = string
}

variable "dataflow_ingestion_sa_email" {
  type = string
}

variable "dataflow_propagation_sa_email" {
  type = string
}

variable "cloud_run_api_sa_email" {
  type = string
}
