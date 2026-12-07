terraform {
  required_version = ">= 1.5.0"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 6.0"
    }
  }

  # Remote state: enabled in step 1, once the state bucket exists.
  # backend "gcs" {
  #   bucket = "<project-id>-tfstate"
  #   prefix = "dev"
  # }
}
