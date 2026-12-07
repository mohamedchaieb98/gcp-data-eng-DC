resource "google_monitoring_notification_channel" "email" {
  count        = var.alert_email != "" ? 1 : 0
  display_name = "Data Platform Alerts (${var.env})"
  type         = "email"

  labels = {
    email_address = var.alert_email
  }
}

locals {
  channels = var.alert_email != "" ? [google_monitoring_notification_channel.email[0].name] : []
}

resource "google_monitoring_alert_policy" "pubsub_oldest_unacked_age" {
  display_name = "[${var.env}] Pub/Sub Oldest Unacked Message > 5m"
  combiner     = "OR"

  conditions {
    display_name = "Oldest unacked message age > 300s"
    condition_threshold {
      filter          = "resource.type = \"pubsub_subscription\" AND resource.labels.subscription_id = \"${var.ecommerce_subscription_name}\" AND metric.type = \"pubsub.googleapis.com/subscription/oldest_unacked_message_age\""
      duration        = "120s"
      comparison      = "COMPARISON_GT"
      threshold_value = 300

      aggregations {
        alignment_period   = "60s"
        per_series_aligner = "ALIGN_MAX"
      }
    }
  }

  notification_channels = local.channels
}

resource "google_monitoring_alert_policy" "pubsub_dlq_backlog" {
  display_name = "[${var.env}] Pub/Sub DLQ Messages Present"
  combiner     = "OR"

  conditions {
    display_name = "Undelivered messages in DLQ subscription > 0"
    condition_threshold {
      filter          = "resource.type = \"pubsub_subscription\" AND resource.labels.subscription_id = \"${var.ecommerce_dlq_subscription_name}\" AND metric.type = \"pubsub.googleapis.com/subscription/num_undelivered_messages\""
      duration        = "60s"
      comparison      = "COMPARISON_GT"
      threshold_value = 0

      aggregations {
        alignment_period   = "60s"
        per_series_aligner = "ALIGN_MAX"
      }
    }
  }

  notification_channels = local.channels
}

resource "google_monitoring_alert_policy" "dataflow_job_failed" {
  display_name = "[${var.env}] Dataflow Job Failed"
  combiner     = "OR"

  conditions {
    display_name = "Dataflow job is_failed > 0"
    condition_threshold {
      filter          = "resource.type = \"dataflow_job\" AND metric.type = \"dataflow.googleapis.com/job/is_failed\""
      duration        = "0s"
      comparison      = "COMPARISON_GT"
      threshold_value = 0

      aggregations {
        alignment_period   = "60s"
        per_series_aligner = "ALIGN_MAX"
      }
    }
  }

  notification_channels = local.channels
}
