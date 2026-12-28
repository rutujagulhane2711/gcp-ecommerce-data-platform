resource "google_compute_network" "internal" {
  name                    = "commerce-network"
  auto_create_subnetworks = false
}

resource "google_compute_subnetwork" "airflow" {
  name                     = "commerce-airflow"
  network                  = google_compute_network.internal.id
  region                   = var.region
  ip_cidr_range            = "10.83.1.0/28"
  private_ip_google_access = true
}

resource "google_compute_subnetwork" "spark" {
  name                     = "commerce-spark"
  network                  = google_compute_network.internal.id
  region                   = var.region
  ip_cidr_range            = "10.83.2.0/24"
  private_ip_google_access = true
}

resource "google_compute_firewall" "iap_ssh" {
  name          = "commerce-iap-ssh"
  network       = google_compute_network.internal.name
  source_ranges = ["35.235.240.0/20"]
  target_tags   = ["commerce-airflow"]
  allow {
    protocol = "tcp"
    ports    = ["22"]
  }
}

resource "google_compute_firewall" "spark_peers" {
  name               = "commerce-spark-peers"
  network            = google_compute_network.internal.name
  source_ranges      = [google_compute_subnetwork.spark.ip_cidr_range]
  destination_ranges = [google_compute_subnetwork.spark.ip_cidr_range]
  allow { protocol = "tcp" }
  allow { protocol = "udp" }
}

data "google_compute_image" "cos" {
  project = "cos-cloud"
  family  = "cos-stable"
}

resource "google_artifact_registry_repository_iam_member" "airflow_pull" {
  location   = var.region
  repository = "commerce-images"
  role       = "roles/artifactregistry.reader"
  member     = google_service_account.runtime["airflow"].member
}

resource "google_compute_instance" "airflow" {
  name         = "commerce-airflow"
  machine_type = var.machine_type
  zone         = var.zone
  tags         = ["commerce-airflow"]

  boot_disk {
    initialize_params {
      image = data.google_compute_image.cos.self_link
      type  = "pd-balanced"
      size  = 25
    }
  }
  network_interface {
    subnetwork = google_compute_subnetwork.airflow.self_link
    access_config {} # Outbound image pulls. Ingress is SSH through IAP.
  }
  metadata = {
    enable-oslogin         = "TRUE"
    block-project-ssh-keys = "TRUE"
  }
  metadata_startup_script = templatefile("${path.module}/startup.sh.tftpl", {
    project_id = var.project_id
    hostname   = "${var.region}-docker.pkg.dev"
    image      = "${local.registry}/airflow:${var.image_tag}"
    environment = join("\n", [for key, value in merge(local.common_env, {
      ASSET_BUCKET       = google_storage_bucket.buckets["assets"].name
      SPARK_SUBNET       = google_compute_subnetwork.spark.self_link
      SPARK_SA           = google_service_account.runtime["spark"].email
      WAREHOUSE_SA       = google_service_account.runtime["warehouse"].email
      STRUCTURED_LOG_API = "true"
    }) : "${key}=${value}"])
  })
  service_account {
    email  = google_service_account.runtime["airflow"].email
    scopes = ["cloud-platform"]
  }
  depends_on = [google_artifact_registry_repository_iam_member.airflow_pull, google_secret_manager_secret_iam_member.runtime]
}

resource "google_storage_bucket_object" "spark_program" {
  for_each       = toset(["spark-run.py", "spark-package.zip"])
  bucket         = google_storage_bucket.buckets["assets"].name
  name           = each.key
  source         = "${path.module}/../../.deploy/${each.key}"
  detect_md5hash = filemd5("${path.module}/../../.deploy/${each.key}")
}

output "service_urls" { value = { for key, service in google_cloud_run_v2_service.runtime : key => service.uri } }
output "airflow_ssh" { value = "gcloud compute ssh commerce-airflow --project ${var.project_id} --zone ${var.zone} --tunnel-through-iap -- -L 8080:127.0.0.1:8080" }
