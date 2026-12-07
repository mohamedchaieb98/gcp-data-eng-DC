variable "project_id" {
  description = "GCP project ID"
  type        = string
}

variable "region" {
  description = "Default region for regional resources"
  type        = string
  default     = "europe-west1"
}

variable "bq_location" {
  description = "BigQuery dataset location"
  type        = string
  default     = "EU"
}

variable "env" {
  description = "Environment name"
  type        = string
  default     = "dev"
}

variable "bucket_prefix" {
  description = "Optional custom prefix for globally unique GCS buckets (defaults to project_id)"
  type        = string
  default     = ""
}

variable "billing_account" {
  description = "GCP billing account ID for budget alerts (optional; leave empty to skip budget resource)"
  type        = string
  default     = ""
}

variable "monthly_budget_amount" {
  description = "Monthly budget threshold in EUR for dev alerts"
  type        = string
  default     = "50"
}

variable "alert_email" {
  description = "Optional email address for Cloud Monitoring alert notifications"
  type        = string
  default     = ""
}
