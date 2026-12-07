output "alert_policy_names" {
  value = [
    google_monitoring_alert_policy.pubsub_oldest_unacked_age.name,
    google_monitoring_alert_policy.pubsub_dlq_backlog.name,
    google_monitoring_alert_policy.dataflow_job_failed.name,
  ]
}
