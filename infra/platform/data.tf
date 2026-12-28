resource "google_service_account" "runtime" {
  for_each     = toset(local.services)
  account_id   = "commerce-${each.key}"
  display_name = "Commerce ${each.key}"
}

resource "google_storage_bucket" "buckets" {
  for_each                    = toset(["raw", "source", "processed", "control", "assets"])
  name                        = "${var.project_id}-commerce-${each.key}"
  location                    = var.region
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = true
  soft_delete_policy { retention_duration_seconds = 0 }
  dynamic "lifecycle_rule" {
    for_each = each.key == "raw" ? { "landing/customers/" = 3, "vault_runs/" = 1 } : {}
    content {
      action { type = "Delete" }
      condition {
        age            = lifecycle_rule.value
        matches_prefix = [lifecycle_rule.key]
      }
    }
  }
  dynamic "lifecycle_rule" {
    for_each = each.key == "processed" ? toset([14]) : toset([])
    content {
      action { type = "Delete" }
      condition { age = lifecycle_rule.value }
    }
  }
}

resource "google_firestore_database" "control" {
  name                              = "commerce-control"
  location_id                       = var.region
  type                              = "FIRESTORE_NATIVE"
  concurrency_mode                  = "PESSIMISTIC"
  app_engine_integration_mode       = "DISABLED"
  point_in_time_recovery_enablement = "POINT_IN_TIME_RECOVERY_DISABLED"
  delete_protection_state           = "DELETE_PROTECTION_DISABLED"
  deletion_policy                   = "DELETE"
}

resource "google_bigquery_dataset" "datasets" {
  for_each                    = toset(["staging", "curated", "marts", "vault", "ops"])
  dataset_id                  = each.key
  location                    = var.region
  max_time_travel_hours       = "48"
  delete_contents_on_destroy  = true
  default_table_expiration_ms = each.key == "staging" ? 86400000 : null
  labels                      = { owner = "data-engineering", classification = each.key == "vault" ? "restricted" : "internal" }
}

locals {
  catalog = jsondecode(file("${path.module}/../../sql/catalog.json"))
  tables  = { for key, value in local.catalog : key => value if !contains(keys(value), "sql") }
  views   = { for key, value in local.catalog : key => value if contains(keys(value), "sql") }
  dataset_grants = flatten([
    for dataset, bindings in {
      staging = { DATA_EDITOR = ["warehouse", "privacy"] }
      curated = { DATA_VIEWER = ["spark"], DATA_EDITOR = ["warehouse", "privacy"] }
      marts   = { DATA_VIEWER = ["warehouse"] }
      vault   = { DATA_EDITOR = ["warehouse", "privacy"] }
      ops     = { DATA_VIEWER = ["status-api"], DATA_EDITOR = ["warehouse", "privacy"] }
      } : [
      for role, identities in bindings : [
        for identity in identities : { dataset = dataset, role = role, identity = identity }
      ]
    ]
  ])
}

resource "google_bigquery_table" "managed" {
  for_each            = local.tables
  dataset_id          = google_bigquery_dataset.datasets[each.value.dataset].dataset_id
  table_id            = each.value.table
  deletion_protection = false
  description         = "Grain ${each.value.grain}. Load pattern ${each.value.pattern}."
  labels              = { owner = each.value.owner, classification = each.value.classification }
  schema              = jsonencode(each.value.schema)
  clustering          = each.value.clustering
  dynamic "time_partitioning" {
    for_each = each.value.partition == null ? [] : [each.value.partition]
    content {
      type  = "DAY"
      field = time_partitioning.value
    }
  }
}

resource "google_bigquery_table" "dimensions" {
  for_each            = { for key, value in local.views : key => value if value.dataset == "curated" }
  dataset_id          = google_bigquery_dataset.datasets["curated"].dataset_id
  table_id            = each.value.table
  deletion_protection = false
  description         = "Grain ${each.value.grain}. Column governance is versioned in sql/catalog.json."
  labels              = { owner = each.value.owner, classification = each.value.classification }
  view {
    query          = templatefile("${path.module}/../../sql/${each.value.sql}", { project = var.project_id })
    use_legacy_sql = false
  }
  depends_on = [google_bigquery_table.managed]
}

resource "google_bigquery_table" "marts" {
  for_each            = { for key, value in local.views : key => value if value.dataset == "marts" }
  dataset_id          = google_bigquery_dataset.datasets["marts"].dataset_id
  table_id            = each.value.table
  deletion_protection = false
  description         = "Grain ${each.value.grain}. Column governance is versioned in sql/catalog.json."
  labels              = { owner = each.value.owner, classification = each.value.classification }
  view {
    query          = templatefile("${path.module}/../../sql/${each.value.sql}", { project = var.project_id })
    use_legacy_sql = false
  }
  depends_on = [google_bigquery_table.dimensions]
}

resource "google_bigquery_dataset_access" "runtime" {
  for_each      = { for value in local.dataset_grants : "${value.dataset}-${value.role}-${value.identity}" => value }
  dataset_id    = google_bigquery_dataset.datasets[each.value.dataset].dataset_id
  role          = each.value.role == "DATA_VIEWER" ? "READER" : "WRITER"
  user_by_email = google_service_account.runtime[each.value.identity].email
}

resource "google_bigquery_dataset_access" "authorize_marts" {
  for_each   = toset(["curated", "ops"])
  dataset_id = google_bigquery_dataset.datasets[each.key].dataset_id
  dataset {
    dataset {
      project_id = var.project_id
      dataset_id = google_bigquery_dataset.datasets["marts"].dataset_id
    }
    target_types = ["VIEWS"]
  }
}

resource "google_bigquery_dataset_access" "analysts" {
  for_each   = var.analyst_members
  dataset_id = google_bigquery_dataset.datasets["marts"].dataset_id
  role       = "READER"
  iam_member = each.value
}

resource "google_project_iam_member" "analyst_jobs" {
  for_each = var.analyst_members
  project  = var.project_id
  role     = "roles/bigquery.jobUser"
  member   = each.value
}

locals {
  bucket_grants = {
    raw = { "objectUser" = ["file-generator", "orders-extractor", "spark", "privacy"],
    "objectViewer" = ["warehouse", "airflow"] }
    source    = { "objectUser" = ["file-generator", "privacy"], "objectViewer" = ["orders-api"] }
    processed = { "objectUser" = ["spark", "privacy"], "objectViewer" = ["warehouse", "airflow"] }
    control   = { "objectUser" = ["airflow", "spark"] }
    assets    = { "objectUser" = ["spark"], "objectViewer" = ["airflow"] }
  }
  storage_grants = flatten([
    for bucket, bindings in local.bucket_grants : [
      for role, identities in bindings : [
        for identity in identities : { bucket = bucket, role = role, identity = identity }
      ]
    ]
  ])
  project_grants = {
    "roles/datastore.user"           = ["orders-api", "orders-extractor", "file-generator", "spark", "airflow", "privacy"]
    "roles/bigquery.jobUser"         = ["warehouse", "spark", "status-api", "pii-lookup", "privacy"]
    "roles/bigquery.readSessionUser" = ["spark"]
    "roles/dataproc.worker"          = ["spark"]
    "roles/dataproc.editor"          = ["airflow"]
    "roles/logging.logWriter"        = ["airflow", "spark"]
    "roles/monitoring.metricWriter"  = ["spark"]
  }
  project_iam = flatten([
    for role, identities in local.project_grants : [
      for identity in identities : { role = role, identity = identity }
    ]
  ])
  secret_grants = {
    "orders-token"           = ["orders-api", "orders-extractor"]
    "token-key"              = ["orders-api", "file-generator", "spark", "pii-lookup", "privacy"]
    "postgres-password"      = ["airflow"]
    "airflow-fernet"         = ["airflow"]
    "airflow-admin-password" = ["airflow"]
  }
  secret_iam = flatten([
    for secret, identities in local.secret_grants : [
      for identity in identities : { secret = secret, identity = identity }
    ]
  ])
}

resource "google_storage_bucket_iam_member" "runtime" {
  for_each = { for grant in local.storage_grants : "${grant.bucket}-${grant.role}-${grant.identity}" => grant }
  bucket   = google_storage_bucket.buckets[each.value.bucket].name
  role     = "roles/storage.${each.value.role}"
  member   = google_service_account.runtime[each.value.identity].member
}

resource "google_project_iam_member" "runtime" {
  for_each = { for grant in local.project_iam : "${grant.role}-${grant.identity}" => grant }
  project  = var.project_id
  role     = each.value.role
  member   = google_service_account.runtime[each.value.identity].member
}

resource "google_secret_manager_secret_iam_member" "runtime" {
  for_each  = { for grant in local.secret_iam : "${grant.secret}-${grant.identity}" => grant }
  secret_id = each.value.secret
  role      = "roles/secretmanager.secretAccessor"
  member    = google_service_account.runtime[each.value.identity].member
}

resource "google_service_account_iam_member" "submit_spark" {
  service_account_id = google_service_account.runtime["spark"].name
  role               = "roles/iam.serviceAccountUser"
  member             = google_service_account.runtime["airflow"].member
}

resource "google_service_account_iam_member" "impersonate_warehouse" {
  service_account_id = google_service_account.runtime["warehouse"].name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = google_service_account.runtime["airflow"].member
}

resource "google_project_iam_audit_config" "bigquery" {
  project = var.project_id
  service = "bigquery.googleapis.com"
  audit_log_config { log_type = "DATA_READ" }
  audit_log_config { log_type = "DATA_WRITE" }
}

resource "google_bigquery_table_iam_member" "lookup_contacts" {
  project    = var.project_id
  dataset_id = google_bigquery_dataset.datasets["vault"].dataset_id
  table_id   = google_bigquery_table.managed["vault.people"].table_id
  role       = "roles/bigquery.dataViewer"
  member     = google_service_account.runtime["pii-lookup"].member
}

resource "google_bigquery_table_iam_member" "lookup_audit" {
  project    = var.project_id
  dataset_id = google_bigquery_dataset.datasets["vault"].dataset_id
  table_id   = google_bigquery_table.managed["vault.lookup_audit"].table_id
  role       = "roles/bigquery.dataEditor"
  member     = google_service_account.runtime["pii-lookup"].member
}
