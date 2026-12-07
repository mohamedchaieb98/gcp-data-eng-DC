output "ecommerce_topic_id" {
  value = google_pubsub_topic.ecommerce_product_events.id
}

output "ecommerce_subscription_id" {
  value = google_pubsub_subscription.ecommerce_product_events_sub.id
}

output "ecommerce_dlq_topic_id" {
  value = google_pubsub_topic.ecommerce_product_events_dlq.id
}

output "product_updated_topic_id" {
  value = google_pubsub_topic.product_updated_events.id
}

output "ecommerce_customer_topic_id" {
  value = google_pubsub_topic.ecommerce_customer_events.id
}

output "ecommerce_customer_subscription_id" {
  value = google_pubsub_subscription.ecommerce_customer_events_sub.id
}

output "ecommerce_customer_dlq_topic_id" {
  value = google_pubsub_topic.ecommerce_customer_events_dlq.id
}

output "customer_updated_topic_id" {
  value = google_pubsub_topic.customer_updated_events.id
}
