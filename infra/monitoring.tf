# Telemetry: logs are structured JSON, log-based metrics turn the important events into time series,
# alert policies page on the failure modes that lose data or freshness, and a dashboard shows the whole path.

resource "google_monitoring_notification_channel" "email" {
  count        = var.alert_email == "" ? 0 : 1
  display_name = "${var.prefix} on-call"
  type         = "email"
  labels = {
    email_address = var.alert_email
  }
}

locals {
  channels = google_monitoring_notification_channel.email[*].id
}

# Ingester heartbeat: one log line per minute carrying counters since the previous heartbeat.
resource "google_logging_metric" "ingester_published" {
  name   = "${var.prefix}/ingester_trades_published"
  filter = "resource.type=\"cloud_run_revision\" AND resource.labels.service_name=\"${var.prefix}-ingester\" AND jsonPayload.event=\"heartbeat\""

  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "DISTRIBUTION"
    unit        = "1"
  }
  value_extractor = "EXTRACT(jsonPayload.published)"
  bucket_options {
    exponential_buckets {
      num_finite_buckets = 20
      growth_factor      = 2
      scale              = 1
    }
  }
}

# Heartbeats that carried at least one trade: the liveness signal the "silent ingester" alert watches.
resource "google_logging_metric" "ingester_active" {
  name   = "${var.prefix}/ingester_active_heartbeats"
  filter = "resource.type=\"cloud_run_revision\" AND resource.labels.service_name=\"${var.prefix}-ingester\" AND jsonPayload.event=\"heartbeat\" AND jsonPayload.published>0"
  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
  }
}

# A new log-based metric takes up to 10 minutes to become usable in alert policies; waiting here means a
# fresh replay succeeds on the first apply (this runs in parallel with Kafka and Composer, so costs no time).
resource "time_sleep" "log_metrics_propagate" {
  create_duration = "6m"
  triggers = {
    active   = google_logging_metric.ingester_active.id
    rejected = google_logging_metric.ingester_rejected.id
    dq       = google_logging_metric.dq_failures.id
    slo      = google_logging_metric.slo_alerts.id
  }
}

resource "google_logging_metric" "ingester_rejected" {
  name   = "${var.prefix}/ingester_trades_rejected"
  filter = "resource.type=\"cloud_run_revision\" AND resource.labels.service_name=\"${var.prefix}-ingester\" AND jsonPayload.event=\"rejected\""
  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
  }
}

# Every failed data quality check. Serverless Spark ships driver stdout as a string in jsonPayload.message,
# so the fields are pulled out of that JSON text with regular expressions.
resource "google_logging_metric" "dq_failures" {
  name   = "${var.prefix}/dq_check_failures"
  filter = "resource.type=\"cloud_dataproc_batch\" AND jsonPayload.message:\"\\\"event\\\": \\\"dq_check\\\"\" AND jsonPayload.message:\"\\\"passed\\\": false\""
  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
    labels {
      key        = "check"
      value_type = "STRING"
    }
    labels {
      key        = "severity"
      value_type = "STRING"
    }
  }
  label_extractors = {
    check    = "REGEXP_EXTRACT(jsonPayload.message, \"\\\"check\\\": \\\"([a-z_]+)\\\"\")"
    severity = "REGEXP_EXTRACT(jsonPayload.message, \"\\\"check_severity\\\": \\\"([a-z]+)\\\"\")"
  }
}

# Every SLO evaluation that crossed a burn-rate threshold (lakehouse/slo.py decides; this only counts).
resource "google_logging_metric" "slo_alerts" {
  name   = "${var.prefix}/slo_alerts"
  filter = "resource.type=\"cloud_dataproc_batch\" AND jsonPayload.message:\"\\\"event\\\": \\\"slo_status\\\"\" AND (jsonPayload.message:\"\\\"alert\\\": \\\"page\\\"\" OR jsonPayload.message:\"\\\"alert\\\": \\\"ticket\\\"\")"
  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
    labels {
      key        = "slo"
      value_type = "STRING"
    }
    labels {
      key        = "alert"
      value_type = "STRING"
    }
  }
  label_extractors = {
    slo   = "REGEXP_EXTRACT(jsonPayload.message, \"\\\"slo\\\": \\\"([a-z_]+)\\\"\")"
    alert = "REGEXP_EXTRACT(jsonPayload.message, \"\\\"alert\\\": \\\"([a-z]+)\\\"\")"
  }
}

resource "google_monitoring_alert_policy" "slo_burn" {
  for_each = {
    page   = "burning error budget fast (6h and 1h burn rate >= 6): act now"
    ticket = "burning error budget steadily (3d and 6h burn rate >= 1): act this week"
  }
  depends_on   = [time_sleep.log_metrics_propagate]
  display_name = "${var.prefix}: SLO ${each.key}"
  combiner     = "OR"
  conditions {
    display_name = "SLO ${each.value}"
    condition_threshold {
      filter          = "metric.type=\"logging.googleapis.com/user/${google_logging_metric.slo_alerts.name}\" AND resource.type=\"cloud_dataproc_batch\" AND metric.label.alert=\"${each.key}\""
      comparison      = "COMPARISON_GT"
      threshold_value = 0
      duration        = "0s"
      aggregations {
        alignment_period   = "1800s" # one pipeline run
        per_series_aligner = "ALIGN_SUM"
      }
    }
  }
  notification_channels = local.channels
  documentation {
    content   = "An SLO is ${each.value}. `docs/queries/slo_status.sql` shows every SLO's budget and burn rates; the runbook row *SLO page / ticket* says what to do."
    mime_type = "text/markdown"
  }
}

resource "google_monitoring_alert_policy" "ingester_silent" {
  depends_on   = [time_sleep.log_metrics_propagate]
  display_name = "${var.prefix}: ingester published nothing for 10 minutes"
  combiner     = "OR"
  conditions {
    display_name = "no heartbeat with published trades"
    condition_absent {
      filter   = "metric.type=\"logging.googleapis.com/user/${google_logging_metric.ingester_active.name}\" AND resource.type=\"cloud_run_revision\""
      duration = "600s"
      aggregations {
        alignment_period   = "300s"
        per_series_aligner = "ALIGN_SUM"
      }
    }
  }
  notification_channels = local.channels
  documentation {
    content   = "Trades stopped reaching Kafka. Check the ingester logs (`make logs-ingester`): websocket disconnects, Kafka auth, or Coinbase outage. Gaps are detected by the trade_id continuity check and recovered with `make backfill`."
    mime_type = "text/markdown"
  }
}

resource "google_monitoring_alert_policy" "ingester_rejects" {
  depends_on   = [time_sleep.log_metrics_propagate]
  display_name = "${var.prefix}: ingester rejecting messages (contract break?)"
  combiner     = "OR"
  conditions {
    display_name = "rejected messages > 0"
    condition_threshold {
      filter          = "metric.type=\"logging.googleapis.com/user/${google_logging_metric.ingester_rejected.name}\" AND resource.type=\"cloud_run_revision\""
      comparison      = "COMPARISON_GT"
      threshold_value = 0
      duration        = "0s"
      aggregations {
        alignment_period   = "300s"
        per_series_aligner = "ALIGN_SUM"
      }
    }
  }
  notification_channels = local.channels
  documentation {
    content   = "Coinbase sent messages that failed validation; they are in the DLQ topic. Inspect them before changing the contract in `ingest/events.py`."
    mime_type = "text/markdown"
  }
}

resource "google_monitoring_alert_policy" "dq_failed" {
  depends_on   = [time_sleep.log_metrics_propagate]
  display_name = "${var.prefix}: data quality check failed"
  combiner     = "OR"
  conditions {
    display_name = "error-severity DQ failure"
    condition_threshold {
      filter          = "metric.type=\"logging.googleapis.com/user/${google_logging_metric.dq_failures.name}\" AND resource.type=\"cloud_dataproc_batch\" AND metric.label.severity=\"error\""
      comparison      = "COMPARISON_GT"
      threshold_value = 0
      duration        = "0s"
      aggregations {
        alignment_period   = "300s"
        per_series_aligner = "ALIGN_SUM"
      }
    }
  }
  notification_channels = local.channels
  documentation {
    content   = "A blocking data quality check failed, so gold was not published for this run. Query `ops.dq_results` for the failing check and its details."
    mime_type = "text/markdown"
  }
}

resource "google_monitoring_alert_policy" "dag_failed" {
  # Composer metric descriptors appear once the environment exists.
  depends_on   = [google_composer_environment.main]
  display_name = "${var.prefix}: Airflow DAG run failed"
  combiner     = "OR"
  conditions {
    display_name = "failed DAG runs"
    condition_threshold {
      filter          = "metric.type=\"composer.googleapis.com/workflow/run_count\" AND resource.type=\"cloud_composer_workflow\" AND metric.label.state=\"failed\" AND resource.label.workflow_name=starts_with(\"lakehouse_\")"
      comparison      = "COMPARISON_GT"
      threshold_value = 0
      duration        = "0s"
      aggregations {
        alignment_period   = "300s"
        per_series_aligner = "ALIGN_SUM"
      }
    }
  }
  notification_channels = local.channels
}

resource "google_monitoring_dashboard" "pipeline" {
  # Written the way the API returns it (defaults explicit, zero positions omitted), or every plan shows drift.
  dashboard_json = jsonencode({
    displayName = "${var.prefix}: Coinbase lakehouse"
    mosaicLayout = {
      columns = 12
      tiles = [
        {
          width = 6, height = 4
          widget = {
            title = "Trades published to Kafka (per minute)"
            xyChart = { dataSets = [{ plotType = "LINE", targetAxis = "Y1", timeSeriesQuery = { timeSeriesFilter = {
              filter      = "metric.type=\"logging.googleapis.com/user/${google_logging_metric.ingester_published.name}\""
              aggregation = { alignmentPeriod = "60s", perSeriesAligner = "ALIGN_DELTA", crossSeriesReducer = "REDUCE_SUM" }
            } } }] }
          }
        },
        {
          width = 6, height = 4, xPos = 6
          widget = {
            title = "Kafka bytes in (per topic)"
            xyChart = { dataSets = [{ plotType = "LINE", targetAxis = "Y1", timeSeriesQuery = { timeSeriesFilter = {
              filter      = "metric.type=\"managedkafka.googleapis.com/byte_in_count\""
              aggregation = { alignmentPeriod = "60s", perSeriesAligner = "ALIGN_RATE", crossSeriesReducer = "REDUCE_SUM", groupByFields = ["resource.label.topic_id"] }
            } } }] }
          }
        },
        {
          width = 6, height = 4, yPos = 4
          widget = {
            title = "Data quality failures by check"
            xyChart = { dataSets = [{ plotType = "LINE", targetAxis = "Y1", timeSeriesQuery = { timeSeriesFilter = {
              filter      = "metric.type=\"logging.googleapis.com/user/${google_logging_metric.dq_failures.name}\""
              aggregation = { alignmentPeriod = "300s", perSeriesAligner = "ALIGN_SUM", crossSeriesReducer = "REDUCE_SUM", groupByFields = ["metric.label.check"] }
            } } }] }
          }
        },
        {
          width = 6, height = 4, xPos = 6, yPos = 4
          widget = {
            title = "Airflow DAG runs by state"
            xyChart = { dataSets = [{ plotType = "LINE", targetAxis = "Y1", timeSeriesQuery = { timeSeriesFilter = {
              filter      = "metric.type=\"composer.googleapis.com/workflow/run_count\" AND resource.type=\"cloud_composer_workflow\" AND resource.label.workflow_name=starts_with(\"lakehouse_\")"
              aggregation = { alignmentPeriod = "300s", perSeriesAligner = "ALIGN_SUM", crossSeriesReducer = "REDUCE_SUM", groupByFields = ["metric.label.state"] }
            } } }] }
          }
        },
      ]
    }
  })
}
