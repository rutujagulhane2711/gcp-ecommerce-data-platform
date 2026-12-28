terraform {
  required_version = ">= 1.8.0"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 7.0"
    }
  }
}

variable "project_id" { type = string }
variable "billing_account" { type = string }
variable "region" {
  type    = string
  default = "us-central1"
}
variable "budget_currency" {
  type    = string
  default = "USD"
}
variable "budget_units" {
  type    = number
  default = 50
  validation {
    condition     = var.budget_units > 0
    error_message = "Choose a positive budget in your billing account's currency."
  }
}

provider "google" {
  project = var.project_id
  region  = var.region
}

data "google_project" "this" { project_id = var.project_id }

resource "google_billing_budget" "assessment" {
  billing_account = var.billing_account
  display_name    = "Commerce assessment"
  budget_filter {
    projects               = ["projects/${data.google_project.this.number}"]
    credit_types_treatment = "EXCLUDE_ALL_CREDITS"
    calendar_period        = "MONTH"
  }
  amount {
    specified_amount {
      currency_code = var.budget_currency
      units         = tostring(var.budget_units)
    }
  }
  threshold_rules { threshold_percent = 0.5 }
  threshold_rules { threshold_percent = 0.9 }
  threshold_rules { threshold_percent = 1.0 }
}

resource "google_project_service" "apis" {
  for_each = toset([
    "artifactregistry.googleapis.com", "bigquery.googleapis.com", "bigquerystorage.googleapis.com",
    "cloudbuild.googleapis.com", "cloudscheduler.googleapis.com", "compute.googleapis.com",
    "datalineage.googleapis.com", "dataplex.googleapis.com", "dataproc.googleapis.com",
    "firestore.googleapis.com", "iam.googleapis.com", "iamcredentials.googleapis.com", "iap.googleapis.com",
    "logging.googleapis.com", "monitoring.googleapis.com", "run.googleapis.com",
    "secretmanager.googleapis.com", "storage.googleapis.com"
  ])
  service            = each.key
  disable_on_destroy = false
  depends_on         = [google_billing_budget.assessment]
}

resource "google_artifact_registry_repository" "images" {
  location      = var.region
  repository_id = "commerce-images"
  format        = "DOCKER"
  depends_on    = [google_project_service.apis]
}

resource "google_storage_bucket" "build" {
  name                        = "${var.project_id}-commerce-build"
  location                    = var.region
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = true
  soft_delete_policy { retention_duration_seconds = 0 }
  lifecycle_rule {
    action { type = "Delete" }
    condition { age = 3 }
  }
  depends_on = [google_project_service.apis]
}

resource "google_service_account" "build" {
  account_id   = "commerce-build"
  display_name = "Commerce Cloud Build"
  depends_on   = [google_project_service.apis]
}

resource "google_artifact_registry_repository_iam_member" "build" {
  repository = google_artifact_registry_repository.images.name
  location   = var.region
  role       = "roles/artifactregistry.writer"
  member     = "serviceAccount:${google_service_account.build.email}"
}

resource "google_storage_bucket_iam_member" "build" {
  bucket = google_storage_bucket.build.name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${google_service_account.build.email}"
}

resource "google_project_iam_member" "build_logs" {
  project = var.project_id
  role    = "roles/logging.logWriter"
  member  = "serviceAccount:${google_service_account.build.email}"
}

resource "google_secret_manager_secret" "secrets" {
  for_each  = toset(["orders-token", "token-key", "postgres-password", "airflow-fernet", "airflow-admin-password"])
  secret_id = each.key
  replication {
    auto {}
  }
  depends_on = [google_project_service.apis]
}

output "registry" { value = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.images.repository_id}" }
output "build_account" { value = google_service_account.build.name }
output "build_bucket" { value = google_storage_bucket.build.name }
