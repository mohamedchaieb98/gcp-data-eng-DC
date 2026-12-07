resource "google_bigquery_dataset" "raw" {
  dataset_id  = "raw"
  location    = var.bq_location
  description = "Untouched source data appended by ingestion pipelines (${var.env})"
}

resource "google_bigquery_dataset" "core" {
  dataset_id  = "core"
  location    = var.bq_location
  description = "Canonical deduplicated Core Model objects (${var.env})"
}

resource "google_bigquery_dataset" "datamart" {
  dataset_id  = "datamart"
  location    = var.bq_location
  description = "Business-ready aggregated tables for BI and AI (${var.env})"
}

resource "google_bigquery_dataset" "ops" {
  dataset_id  = "ops"
  location    = var.bq_location
  description = "Rejected records, operational audit and run logs (${var.env})"
}

# Raw tables
resource "google_bigquery_table" "raw_catalog_product" {
  dataset_id          = google_bigquery_dataset.raw.dataset_id
  table_id            = "catalog_product"
  deletion_protection = false

  time_partitioning {
    type          = "DAY"
    field         = "ingestion_ts"
    expiration_ms = var.raw_partition_expiration_ms
  }

  clustering = ["product_id", "ean"]

  schema = jsonencode([
    { name = "product_id", type = "STRING", mode = "NULLABLE" },
    { name = "ean", type = "STRING", mode = "NULLABLE" },
    { name = "name", type = "STRING", mode = "NULLABLE" },
    { name = "brand", type = "STRING", mode = "NULLABLE" },
    { name = "category", type = "STRING", mode = "NULLABLE" },
    { name = "specifications", type = "STRING", mode = "NULLABLE" },
    { name = "is_active", type = "BOOL", mode = "NULLABLE" },
    { name = "source_updated_at", type = "TIMESTAMP", mode = "NULLABLE" },
    { name = "load_type", type = "STRING", mode = "NULLABLE" },
    { name = "source_file", type = "STRING", mode = "NULLABLE" },
    { name = "ingestion_ts", type = "TIMESTAMP", mode = "REQUIRED" }
  ])
}

resource "google_bigquery_table" "raw_pricing_price" {
  dataset_id          = google_bigquery_dataset.raw.dataset_id
  table_id            = "pricing_price"
  deletion_protection = false

  time_partitioning {
    type          = "DAY"
    field         = "ingestion_ts"
    expiration_ms = var.raw_partition_expiration_ms
  }

  clustering = ["product_id"]

  schema = jsonencode([
    { name = "product_id", type = "STRING", mode = "NULLABLE" },
    { name = "price", type = "NUMERIC", mode = "NULLABLE" },
    { name = "currency", type = "STRING", mode = "NULLABLE" },
    { name = "valid_from", type = "DATE", mode = "NULLABLE" },
    { name = "valid_to", type = "DATE", mode = "NULLABLE" },
    { name = "source_file", type = "STRING", mode = "NULLABLE" },
    { name = "ingestion_ts", type = "TIMESTAMP", mode = "REQUIRED" }
  ])
}

resource "google_bigquery_table" "raw_ecommerce_product" {
  dataset_id          = google_bigquery_dataset.raw.dataset_id
  table_id            = "ecommerce_product"
  deletion_protection = false

  time_partitioning {
    type          = "DAY"
    field         = "ingestion_ts"
    expiration_ms = var.raw_partition_expiration_ms
  }

  clustering = ["ean", "event_id"]

  schema = jsonencode([
    { name = "event_id", type = "STRING", mode = "REQUIRED" },
    { name = "event_type", type = "STRING", mode = "REQUIRED" },
    { name = "event_version", type = "STRING", mode = "REQUIRED" },
    { name = "event_timestamp", type = "TIMESTAMP", mode = "REQUIRED" },
    { name = "source", type = "STRING", mode = "NULLABLE" },
    { name = "web_product_id", type = "STRING", mode = "NULLABLE" },
    { name = "ean", type = "STRING", mode = "REQUIRED" },
    { name = "availability", type = "STRING", mode = "NULLABLE" },
    { name = "promotion_flag", type = "BOOL", mode = "NULLABLE" },
    { name = "web_description", type = "STRING", mode = "NULLABLE" },
    { name = "ingestion_ts", type = "TIMESTAMP", mode = "REQUIRED" }
  ])
}

resource "google_bigquery_table" "ops_rejected_records" {
  dataset_id          = google_bigquery_dataset.ops.dataset_id
  table_id            = "rejected_records"
  deletion_protection = false

  time_partitioning {
    type          = "DAY"
    field         = "rejected_at"
    expiration_ms = var.raw_partition_expiration_ms
  }

  clustering = ["source", "interface_name"]

  schema = jsonencode([
    { name = "record_id", type = "STRING", mode = "NULLABLE" },
    { name = "source", type = "STRING", mode = "REQUIRED" },
    { name = "interface_name", type = "STRING", mode = "REQUIRED" },
    { name = "error_reason", type = "STRING", mode = "REQUIRED" },
    { name = "raw_payload", type = "STRING", mode = "NULLABLE" },
    { name = "source_file", type = "STRING", mode = "NULLABLE" },
    { name = "rejected_at", type = "TIMESTAMP", mode = "REQUIRED" }
  ])
}

resource "google_bigquery_table" "raw_crm_customer" {
  dataset_id          = google_bigquery_dataset.raw.dataset_id
  table_id            = "crm_customer"
  deletion_protection = false

  time_partitioning {
    type          = "DAY"
    field         = "ingestion_ts"
    expiration_ms = var.raw_partition_expiration_ms
  }

  clustering = ["customer_id", "email"]

  schema = jsonencode([
    { name = "customer_id", type = "STRING", mode = "NULLABLE" },
    { name = "first_name", type = "STRING", mode = "NULLABLE" },
    { name = "last_name", type = "STRING", mode = "NULLABLE" },
    { name = "email", type = "STRING", mode = "NULLABLE" },
    { name = "phone", type = "STRING", mode = "NULLABLE" },
    { name = "address", type = "STRING", mode = "NULLABLE" },
    { name = "is_active", type = "BOOL", mode = "NULLABLE" },
    { name = "source_updated_at", type = "TIMESTAMP", mode = "NULLABLE" },
    { name = "load_type", type = "STRING", mode = "NULLABLE" },
    { name = "source_file", type = "STRING", mode = "NULLABLE" },
    { name = "ingestion_ts", type = "TIMESTAMP", mode = "REQUIRED" }
  ])
}

resource "google_bigquery_table" "raw_ecommerce_customer" {
  dataset_id          = google_bigquery_dataset.raw.dataset_id
  table_id            = "ecommerce_customer"
  deletion_protection = false

  time_partitioning {
    type          = "DAY"
    field         = "ingestion_ts"
    expiration_ms = var.raw_partition_expiration_ms
  }

  clustering = ["email", "event_id"]

  schema = jsonencode([
    { name = "event_id", type = "STRING", mode = "REQUIRED" },
    { name = "event_type", type = "STRING", mode = "REQUIRED" },
    { name = "event_version", type = "STRING", mode = "REQUIRED" },
    { name = "event_timestamp", type = "TIMESTAMP", mode = "REQUIRED" },
    { name = "source", type = "STRING", mode = "NULLABLE" },
    { name = "web_account_id", type = "STRING", mode = "NULLABLE" },
    { name = "email", type = "STRING", mode = "REQUIRED" },
    { name = "account_created_at", type = "TIMESTAMP", mode = "NULLABLE" },
    { name = "account_status", type = "STRING", mode = "NULLABLE" },
    { name = "web_preferences", type = "STRING", mode = "NULLABLE" },
    { name = "ingestion_ts", type = "TIMESTAMP", mode = "REQUIRED" }
  ])
}

# Dataset-level IAM
resource "google_bigquery_dataset_iam_member" "df_ingest_raw_editor" {
  dataset_id = google_bigquery_dataset.raw.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${var.dataflow_ingestion_sa_email}"
}

resource "google_bigquery_dataset_iam_member" "df_ingest_ops_editor" {
  dataset_id = google_bigquery_dataset.ops.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${var.dataflow_ingestion_sa_email}"
}

resource "google_bigquery_dataset_iam_member" "df_prop_core_viewer" {
  dataset_id = google_bigquery_dataset.core.dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${var.dataflow_propagation_sa_email}"
}

resource "google_bigquery_dataset_iam_member" "df_prop_datamart_viewer" {
  dataset_id = google_bigquery_dataset.datamart.dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${var.dataflow_propagation_sa_email}"
}

resource "google_bigquery_dataset_iam_member" "composer_raw_viewer" {
  dataset_id = google_bigquery_dataset.raw.dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${var.composer_orchestrator_sa_email}"
}

resource "google_bigquery_dataset_iam_member" "composer_core_editor" {
  dataset_id = google_bigquery_dataset.core.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${var.composer_orchestrator_sa_email}"
}

resource "google_bigquery_dataset_iam_member" "composer_datamart_editor" {
  dataset_id = google_bigquery_dataset.datamart.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${var.composer_orchestrator_sa_email}"
}

resource "google_bigquery_dataset_iam_member" "composer_ops_editor" {
  dataset_id = google_bigquery_dataset.ops.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${var.composer_orchestrator_sa_email}"
}
