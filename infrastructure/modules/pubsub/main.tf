data "google_project" "current" {
  project_id = var.project_id
}

# Input topic for e-commerce product events
resource "google_pubsub_topic" "ecommerce_product_events" {
  name                       = "ecommerce-product-events-${var.env}"
  message_retention_duration = "604800s" # 7 days
}

# Dead-letter topic (delivery failures + invalid pipeline events)
resource "google_pubsub_topic" "ecommerce_product_events_dlq" {
  name                       = "ecommerce-product-events-dlq-${var.env}"
  message_retention_duration = "604800s" # 7 days
}

resource "google_pubsub_subscription" "ecommerce_product_events_sub" {
  name                       = "ecommerce-product-events-sub-${var.env}"
  topic                      = google_pubsub_topic.ecommerce_product_events.id
  ack_deadline_seconds       = 60
  message_retention_duration = "604800s"

  retry_policy {
    minimum_backoff = "10s"
    maximum_backoff = "600s"
  }

  dead_letter_policy {
    dead_letter_topic     = google_pubsub_topic.ecommerce_product_events_dlq.id
    max_delivery_attempts = 5
  }
}

resource "google_pubsub_subscription" "ecommerce_product_events_dlq_sub" {
  name                       = "ecommerce-product-events-dlq-sub-${var.env}"
  topic                      = google_pubsub_topic.ecommerce_product_events_dlq.id
  ack_deadline_seconds       = 60
  message_retention_duration = "604800s"
}

# Output topic for propagation of core changes
resource "google_pubsub_topic" "product_updated_events" {
  name                       = "product-updated-events-${var.env}"
  message_retention_duration = "604800s"
}

resource "google_pubsub_subscription" "product_updated_events_sub" {
  name                       = "product-updated-events-sub-${var.env}"
  topic                      = google_pubsub_topic.product_updated_events.id
  ack_deadline_seconds       = 60
  message_retention_duration = "604800s"
}

# Required by GCP Pub/Sub dead-letter delivery
resource "google_pubsub_topic_iam_member" "pubsub_sa_dlq_publisher" {
  topic  = google_pubsub_topic.ecommerce_product_events_dlq.id
  role   = "roles/pubsub.publisher"
  member = "serviceAccount:service-${data.google_project.current.number}@gcp-sa-pubsub.iam.gserviceaccount.com"
}

resource "google_pubsub_subscription_iam_member" "pubsub_sa_sub_subscriber" {
  subscription = google_pubsub_subscription.ecommerce_product_events_sub.id
  role         = "roles/pubsub.subscriber"
  member       = "serviceAccount:service-${data.google_project.current.number}@gcp-sa-pubsub.iam.gserviceaccount.com"
}

# Dataflow ingestion SA: pull input subscription + publish invalid events to DLQ
resource "google_pubsub_subscription_iam_member" "df_ingest_subscriber" {
  subscription = google_pubsub_subscription.ecommerce_product_events_sub.id
  role         = "roles/pubsub.subscriber"
  member       = "serviceAccount:${var.dataflow_ingestion_sa_email}"
}

resource "google_pubsub_subscription_iam_member" "df_ingest_viewer" {
  subscription = google_pubsub_subscription.ecommerce_product_events_sub.id
  role         = "roles/pubsub.viewer"
  member       = "serviceAccount:${var.dataflow_ingestion_sa_email}"
}

resource "google_pubsub_topic_iam_member" "df_ingest_dlq_publisher" {
  topic  = google_pubsub_topic.ecommerce_product_events_dlq.id
  role   = "roles/pubsub.publisher"
  member = "serviceAccount:${var.dataflow_ingestion_sa_email}"
}

# Dataflow propagation SA: publish core updates
resource "google_pubsub_topic_iam_member" "df_prop_publisher" {
  topic  = google_pubsub_topic.product_updated_events.id
  role   = "roles/pubsub.publisher"
  member = "serviceAccount:${var.dataflow_propagation_sa_email}"
}

# ---------------------------------------------------------------------------
# Customer Pub/Sub topics & subscriptions (e-commerce input, DLQ, core output)
# ---------------------------------------------------------------------------

resource "google_pubsub_topic" "ecommerce_customer_events" {
  name                       = "ecommerce-customer-events-${var.env}"
  message_retention_duration = "604800s" # 7 days
}

resource "google_pubsub_topic" "ecommerce_customer_events_dlq" {
  name                       = "ecommerce-customer-events-dlq-${var.env}"
  message_retention_duration = "604800s"
}

resource "google_pubsub_subscription" "ecommerce_customer_events_sub" {
  name                       = "ecommerce-customer-events-sub-${var.env}"
  topic                      = google_pubsub_topic.ecommerce_customer_events.id
  ack_deadline_seconds       = 60
  message_retention_duration = "604800s"

  retry_policy {
    minimum_backoff = "10s"
    maximum_backoff = "600s"
  }

  dead_letter_policy {
    dead_letter_topic     = google_pubsub_topic.ecommerce_customer_events_dlq.id
    max_delivery_attempts = 5
  }
}

resource "google_pubsub_subscription" "ecommerce_customer_events_dlq_sub" {
  name                       = "ecommerce-customer-events-dlq-sub-${var.env}"
  topic                      = google_pubsub_topic.ecommerce_customer_events_dlq.id
  ack_deadline_seconds       = 60
  message_retention_duration = "604800s"
}

resource "google_pubsub_topic" "customer_updated_events" {
  name                       = "customer-updated-events-${var.env}"
  message_retention_duration = "604800s"
}

resource "google_pubsub_subscription" "customer_updated_events_sub" {
  name                       = "customer-updated-events-sub-${var.env}"
  topic                      = google_pubsub_topic.customer_updated_events.id
  ack_deadline_seconds       = 60
  message_retention_duration = "604800s"
}

resource "google_pubsub_topic_iam_member" "pubsub_sa_customer_dlq_publisher" {
  topic  = google_pubsub_topic.ecommerce_customer_events_dlq.id
  role   = "roles/pubsub.publisher"
  member = "serviceAccount:service-${data.google_project.current.number}@gcp-sa-pubsub.iam.gserviceaccount.com"
}

resource "google_pubsub_subscription_iam_member" "pubsub_sa_customer_sub_subscriber" {
  subscription = google_pubsub_subscription.ecommerce_customer_events_sub.id
  role         = "roles/pubsub.subscriber"
  member       = "serviceAccount:service-${data.google_project.current.number}@gcp-sa-pubsub.iam.gserviceaccount.com"
}

resource "google_pubsub_subscription_iam_member" "df_ingest_customer_subscriber" {
  subscription = google_pubsub_subscription.ecommerce_customer_events_sub.id
  role         = "roles/pubsub.subscriber"
  member       = "serviceAccount:${var.dataflow_ingestion_sa_email}"
}

resource "google_pubsub_subscription_iam_member" "df_ingest_customer_viewer" {
  subscription = google_pubsub_subscription.ecommerce_customer_events_sub.id
  role         = "roles/pubsub.viewer"
  member       = "serviceAccount:${var.dataflow_ingestion_sa_email}"
}

resource "google_pubsub_topic_iam_member" "df_ingest_customer_dlq_publisher" {
  topic  = google_pubsub_topic.ecommerce_customer_events_dlq.id
  role   = "roles/pubsub.publisher"
  member = "serviceAccount:${var.dataflow_ingestion_sa_email}"
}

resource "google_pubsub_topic_iam_member" "df_prop_customer_publisher" {
  topic  = google_pubsub_topic.customer_updated_events.id
  role   = "roles/pubsub.publisher"
  member = "serviceAccount:${var.dataflow_propagation_sa_email}"
}

# Cloud Run API publishes transactional customer-created events to ecommerce-customer-events
resource "google_pubsub_topic_iam_member" "cloud_run_customer_event_publisher" {
  topic  = google_pubsub_topic.ecommerce_customer_events.id
  role   = "roles/pubsub.publisher"
  member = "serviceAccount:${var.cloud_run_api_sa_email}"
}
