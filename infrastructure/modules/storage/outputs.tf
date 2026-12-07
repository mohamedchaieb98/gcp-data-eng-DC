output "landing_bucket_name" {
  value = google_storage_bucket.landing.name
}

output "landing_bucket_url" {
  value = google_storage_bucket.landing.url
}

output "dataflow_bucket_name" {
  value = google_storage_bucket.dataflow.name
}

output "dataflow_bucket_url" {
  value = google_storage_bucket.dataflow.url
}
