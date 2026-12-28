resource "google_monitoring_notification_channel" "email" {
  display_name = "Commerce assessment email"
  type         = "email"
  labels       = { email_address = var.alert_email }
}

locals {
  log_alerts = {
    freshness = { event = "freshness_breach", label = "Freshness SLO breach" }
    failed    = { event = "task_failed", label = "Pipeline task failed" }
    quality   = { event = "quality_alert", label = "Data quality failure or quarantine spike" }
  }
  counters = {
    runs         = "jsonPayload.event=\"pipeline_published\""
    api_requests = "jsonPayload.event=\"orders_request\""
    api_429      = "jsonPayload.event=\"orders_request\" AND jsonPayload.status=429"
    api_errors   = "jsonPayload.event=\"orders_request\" AND jsonPayload.status>=500"
  }
  distributions = {
    processed_rows    = { event = "pipeline_published", field = "rows", growth = 4, scale = 1 }
    quarantined_rows  = { event = "pipeline_published", field = "quarantined", growth = 4, scale = 1 }
    freshness_minutes = { event = "freshness_sample", field = "lag_minutes", growth = 2, scale = 1 }
  }
}

resource "google_monitoring_alert_policy" "logs" {
  for_each              = local.log_alerts
  display_name          = "Commerce ${each.value.label}"
  combiner              = "OR"
  notification_channels = [google_monitoring_notification_channel.email.id]
  conditions {
    display_name = each.value.label
    condition_matched_log {
      filter = "jsonPayload.event=\"${each.value.event}\""
      label_extractors = {
        run_id = "EXTRACT(jsonPayload.run_id)"
      }
    }
  }
  alert_strategy {
    auto_close = "3600s"
    notification_rate_limit { period = "300s" }
  }
  documentation {
    mime_type = "text/markdown"
    content   = "Open the matched Cloud Logging event for the DAG, task, logical date, run ID and log URL."
  }
}

resource "google_logging_metric" "counters" {
  for_each = local.counters
  name     = "commerce_${each.key}"
  filter   = each.value
  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
    unit        = "1"
  }
}

resource "google_logging_metric" "distributions" {
  for_each        = local.distributions
  name            = "commerce_${each.key}"
  filter          = "jsonPayload.event=\"${each.value.event}\""
  value_extractor = "EXTRACT(jsonPayload.${each.value.field})"
  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "DISTRIBUTION"
    unit        = each.key == "freshness_minutes" ? "min" : "1"
    dynamic "labels" {
      for_each = each.key == "freshness_minutes" ? [1] : []
      content {
        key         = "dataset"
        value_type  = "STRING"
        description = "Consumer data product."
      }
    }
  }
  label_extractors = each.key == "freshness_minutes" ? { dataset = "EXTRACT(jsonPayload.dataset)" } : {}
  bucket_options {
    exponential_buckets {
      num_finite_buckets = 15
      growth_factor      = each.value.growth
      scale              = each.value.scale
    }
  }
}

locals {
  dashboard_metrics = concat([
    for key, metric in google_logging_metric.counters : { name = key, metric = metric.name, align = "ALIGN_RATE" }
    ], [
    for key, metric in google_logging_metric.distributions : { name = key, metric = metric.name, align = "ALIGN_PERCENTILE_95" }
  ])
}

resource "google_monitoring_dashboard" "commerce" {
  dashboard_json = jsonencode({
    displayName = "Commerce pipeline"
    gridLayout = { columns = 2, widgets = [
      for item in local.dashboard_metrics : {
        title = replace(item.name, "_", " ")
        xyChart = { dataSets = [{
          timeSeriesQuery = { timeSeriesFilter = {
            filter      = "metric.type=\"logging.googleapis.com/user/${item.metric}\""
            aggregation = { alignmentPeriod = "300s", perSeriesAligner = item.align }
          } }
          plotType = "LINE"
        }] }
      }
    ] }
  })
}
