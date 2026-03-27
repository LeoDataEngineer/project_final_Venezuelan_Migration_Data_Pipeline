terraform {
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "4.51.0"
    }
  }
}


provider "google" {
  project     = "dtc-de-course-484722"
  region      = "us-central1"
}

resource "google_bigquery_dataset" "project_data_talk_club" {
  dataset_id                 = "project_data_talk_club"
  project                    = "dtc-de-course-484722"
  location                   = "US"
  delete_contents_on_destroy = true
}