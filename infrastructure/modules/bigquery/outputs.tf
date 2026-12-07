output "raw_dataset_id" {
  value = google_bigquery_dataset.raw.dataset_id
}

output "core_dataset_id" {
  value = google_bigquery_dataset.core.dataset_id
}

output "datamart_dataset_id" {
  value = google_bigquery_dataset.datamart.dataset_id
}

output "ops_dataset_id" {
  value = google_bigquery_dataset.ops.dataset_id
}
