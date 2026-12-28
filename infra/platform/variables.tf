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
variable "region" {
  type    = string
  default = "us-central1"
}
variable "zone" {
  type    = string
  default = "us-central1-a"
}
variable "image_tag" { type = string }
variable "history_start" { type = string }
variable "alert_email" { type = string }
variable "support_members" {
  type    = set(string)
  default = []
}
variable "analyst_members" {
  type    = set(string)
  default = []
}
variable "schedules_enabled" {
  type    = bool
  default = false
}
variable "machine_type" {
  type    = string
  default = "e2-standard-2"
}
provider "google" {
  project = var.project_id
  region  = var.region
}
locals {
  registry = "${var.region}-docker.pkg.dev/${var.project_id}/commerce-images"
  services = ["orders-api", "orders-extractor", "file-generator", "status-api", "pii-lookup",
  "privacy", "airflow", "scheduler", "spark", "warehouse"]
  image = "${local.registry}/services:${var.image_tag}"
  common_env = {
    GCP_PROJECT          = var.project_id
    GOOGLE_CLOUD_PROJECT = var.project_id
    GCP_REGION           = var.region
    RAW_BUCKET           = google_storage_bucket.buckets["raw"].name
    SOURCE_BUCKET        = google_storage_bucket.buckets["source"].name
    PROCESSED_BUCKET     = google_storage_bucket.buckets["processed"].name
    CONTROL_BUCKET       = google_storage_bucket.buckets["control"].name
    HISTORY_START        = var.history_start
    FIRESTORE_DATABASE   = google_firestore_database.control.name
  }
}
