variable "project_id" {
  type = string
}

variable "env" {
  type = string
}

variable "alert_email" {
  description = "Optional email address for Cloud Monitoring alert notifications"
  type        = string
  default     = ""
}

variable "ecommerce_subscription_name" {
  type = string
}

variable "ecommerce_dlq_subscription_name" {
  type = string
}
