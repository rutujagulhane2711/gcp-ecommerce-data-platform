locals {
  app_entrypoints = {
    "orders-api" = "services.orders:cloud_app()"
    "status-api" = "services.consumer:status_app()"
    "pii-lookup" = "services.consumer:lookup_app()"
  }
  job_args = {
    "file-generator"   = ["-m", "services.generator", "tick"]
    "orders-extractor" = ["-m", "services.extractor"]
    "privacy"          = ["-m", "services.privacy"]
  }
  runtime_secrets = {
    "orders-api"       = { ORDERS_TOKEN = "orders-token", TOKEN_KEY = "token-key" }
    "orders-extractor" = { ORDERS_TOKEN = "orders-token" }
    "file-generator"   = { TOKEN_KEY = "token-key" }
    "privacy"          = { TOKEN_KEY = "token-key" }
    "pii-lookup"       = { TOKEN_KEY = "token-key" }
  }
}

resource "google_cloud_run_v2_service" "runtime" {
  for_each            = local.app_entrypoints
  name                = each.key
  location            = var.region
  deletion_protection = false
  ingress             = "INGRESS_TRAFFIC_ALL"

  template {
    service_account                  = google_service_account.runtime[each.key].email
    timeout                          = "60s"
    max_instance_request_concurrency = 8
    scaling {
      min_instance_count = 0
      max_instance_count = 2
    }
    containers {
      name    = "app"
      image   = local.image
      command = ["gunicorn"]
      args    = ["--bind=0.0.0.0:8080", "--workers=1", "--threads=8", "--timeout=55", each.value]
      startup_probe {
        http_get { path = "/health" }
        period_seconds    = 5
        failure_threshold = 6
        timeout_seconds   = 2
      }
      dynamic "env" {
        for_each = local.common_env
        content {
          name  = env.key
          value = env.value
        }
      }
      dynamic "env" {
        for_each = lookup(local.runtime_secrets, each.key, {})
        content {
          name = env.key
          value_source {
            secret_key_ref {
              secret  = env.value
              version = "latest"
            }
          }
        }
      }
    }
  }
  depends_on = [google_secret_manager_secret_iam_member.runtime, google_bigquery_dataset_access.runtime]
}

resource "google_cloud_run_v2_job" "runtime" {
  for_each            = local.job_args
  name                = each.key
  location            = var.region
  deletion_protection = false
  template {
    task_count  = 1
    parallelism = 1
    template {
      service_account = google_service_account.runtime[each.key].email
      max_retries     = 0
      timeout         = "2400s"
      containers {
        name    = "worker"
        image   = local.image
        command = ["python"]
        args    = each.value
        resources {
          limits = { cpu = "2", memory = "2Gi" }
        }
        dynamic "env" {
          for_each = merge(local.common_env, each.key == "orders-extractor" ?
          { ORDERS_URL = google_cloud_run_v2_service.runtime["orders-api"].uri } : {})
          content {
            name  = env.key
            value = env.value
          }
        }
        dynamic "env" {
          for_each = lookup(local.runtime_secrets, each.key, {})
          content {
            name = env.key
            value_source {
              secret_key_ref {
                secret  = env.value
                version = "latest"
              }
            }
          }
        }
      }
    }
  }
  depends_on = [google_secret_manager_secret_iam_member.runtime, google_storage_bucket_iam_member.runtime]
}

resource "google_cloud_run_v2_service_iam_member" "extractor" {
  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_service.runtime["orders-api"].name
  role     = "roles/run.invoker"
  member   = google_service_account.runtime["orders-extractor"].member
}

resource "google_cloud_run_v2_service_iam_member" "support" {
  for_each = var.support_members
  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_service.runtime["pii-lookup"].name
  role     = "roles/run.invoker"
  member   = each.value
}

resource "google_cloud_run_v2_service_iam_member" "status_readers" {
  for_each = var.analyst_members
  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_service.runtime["status-api"].name
  role     = "roles/run.invoker"
  member   = each.value
}

resource "google_cloud_run_v2_job_iam_member" "jobs_airflow" {
  for_each = toset(["file-generator", "orders-extractor"])
  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_job.runtime[each.key].name
  role     = "roles/run.jobsExecutorWithOverrides"
  member   = google_service_account.runtime["airflow"].member
}

resource "google_cloud_run_v2_job_iam_member" "scheduler_job" {
  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_job.runtime["file-generator"].name
  role     = "roles/run.invoker"
  member   = google_service_account.runtime["scheduler"].member
}

resource "google_cloud_scheduler_job" "files" {
  name      = "commerce-file-generator"
  region    = var.region
  schedule  = "*/15 2-8 * * *"
  time_zone = "Etc/UTC"
  paused    = !var.schedules_enabled
  http_target {
    uri         = "https://run.googleapis.com/v2/projects/${var.project_id}/locations/${var.region}/jobs/${google_cloud_run_v2_job.runtime["file-generator"].name}:run"
    http_method = "POST"
    body        = base64encode("{}")
    oauth_token {
      service_account_email = google_service_account.runtime["scheduler"].email
    }
  }
  retry_config {
    retry_count          = 2
    min_backoff_duration = "20s"
    max_backoff_duration = "120s"
  }
  depends_on = [google_cloud_run_v2_job_iam_member.scheduler_job]
}

# Airflow's provider polls LROs and fetches the executed job after it completes.
resource "google_project_iam_member" "airflow_run_poll" {
  project = var.project_id
  role    = "roles/run.viewer"
  member  = google_service_account.runtime["airflow"].member
}
