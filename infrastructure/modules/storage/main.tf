locals {
  prefix = var.bucket_prefix != "" ? var.bucket_prefix : var.project_id
}

resource "google_storage_bucket" "landing" {
  name                        = "${local.prefix}-${var.env}-dp-landing"
  location                    = var.region
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"

  versioning {
    enabled = true
  }

  # Archive tiering: Nearline after 30d, Coldline after 90d, Delete after 365d
  lifecycle_rule {
    condition {
      age            = 30
      matches_prefix = ["archive/"]
    }
    action {
      type          = "SetStorageClass"
      storage_class = "NEARLINE"
    }
  }

  lifecycle_rule {
    condition {
      age            = 90
      matches_prefix = ["archive/"]
    }
    action {
      type          = "SetStorageClass"
      storage_class = "COLDLINE"
    }
  }

  lifecycle_rule {
    condition {
      age            = 365
      matches_prefix = ["archive/"]
    }
    action {
      type = "Delete"
    }
  }

  # Incoming prefixes kept briefly since processed files move to archive/
  lifecycle_rule {
    condition {
      age            = 30
      matches_prefix = ["catalog/", "pricing/", "customer/"]
    }
    action {
      type = "Delete"
    }
  }
}

resource "google_storage_bucket" "dataflow" {
  name                        = "${local.prefix}-${var.env}-dp-dataflow"
  location                    = var.region
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"

  lifecycle_rule {
    condition {
      age            = 7
      matches_prefix = ["temp/", "staging/"]
    }
    action {
      type = "Delete"
    }
  }
}

resource "google_storage_bucket_iam_member" "df_ingest_landing" {
  bucket = google_storage_bucket.landing.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${var.dataflow_ingestion_sa_email}"
}

resource "google_storage_bucket_iam_member" "df_ingest_dataflow" {
  bucket = google_storage_bucket.dataflow.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${var.dataflow_ingestion_sa_email}"
}

resource "google_storage_bucket_iam_member" "df_prop_dataflow" {
  bucket = google_storage_bucket.dataflow.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${var.dataflow_propagation_sa_email}"
}

resource "google_storage_bucket_iam_member" "composer_landing_viewer" {
  bucket = google_storage_bucket.landing.name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${var.composer_orchestrator_sa_email}"
}

resource "google_storage_bucket_iam_member" "composer_dataflow_viewer" {
  bucket = google_storage_bucket.dataflow.name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${var.composer_orchestrator_sa_email}"
}

resource "google_storage_bucket_iam_member" "cicd_dataflow_admin" {
  bucket = google_storage_bucket.dataflow.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${var.ci_cd_sa_email}"
}
