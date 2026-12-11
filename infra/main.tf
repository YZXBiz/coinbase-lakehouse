# Deployed by GitHub Actions (deploy.yml) or `make up`; both share the state in gs://<project>-lake-tfstate.
locals {
  labels = {
    app        = "coinbase-lakehouse"
    managed-by = "terraform"
  }

  kafka_cluster_id = "${var.prefix}-kafka"
  # Contains generated ids, so it is only known once the cluster exists. The provider returns it without a
  # port: librdkafka (Python) defaults to 9092 but the Java client (Spark) rejects it, so always add it.
  kafka_bootstrap = (
    strcontains(google_managed_kafka_cluster.main.bootstrap_address, ":")
    ? google_managed_kafka_cluster.main.bootstrap_address
    : "${google_managed_kafka_cluster.main.bootstrap_address}:9092"
  )

  runtime_config_object = "config/runtime.json"

  topics = {
    raw = "coinbase.trades.raw"
    dlq = "coinbase.trades.dlq"
  }

  # Everything the Spark jobs and DAGs need to know about the deployment, in one place. Published as a GCS
  # object the DAGs read at run time, so Composer neither waits for Kafka to exist nor needs a slow update
  # whenever a value changes.
  runtime_config = {
    project_id            = var.project_id
    region                = var.region
    catalog               = google_biglake_iceberg_catalog.lake.name
    warehouse             = "gs://${google_storage_bucket.lake.name}"
    ops_bucket            = google_storage_bucket.ops.name
    subnet                = google_compute_subnetwork.main.id
    spark_service_account = google_service_account.spark.email
    spark_runtime_version = var.spark_runtime_version
    marts_image           = var.marts_image
    kafka_bootstrap       = local.kafka_bootstrap
    topic_raw             = local.topics.raw
    cdc_topic_pattern     = "trading\\.public\\..+"
    pii_key_secret        = "${google_secret_manager_secret.pii_key.id}/versions/latest"
    lineage_parent        = "projects/${var.project_id}/locations/${var.region}" # Dataplex lineage (Data Lineage API)
    source_jdbc_url       = local.source_jdbc_url                                # empty when CDC is off: the pipeline skips reconciliation
    stream_ttl_seconds    = var.stream_ttl_seconds
  }
}

resource "google_project_service" "apis" {
  for_each = toset([
    "artifactregistry.googleapis.com",
    "bigquery.googleapis.com",
    "biglake.googleapis.com",
    "cloudbuild.googleapis.com",
    "composer.googleapis.com",
    "compute.googleapis.com",
    "datalineage.googleapis.com",
    "dataproc.googleapis.com",
    "logging.googleapis.com",
    "managedkafka.googleapis.com",
    "monitoring.googleapis.com",
    "run.googleapis.com",
    "secretmanager.googleapis.com",
    "sqladmin.googleapis.com",
    "storage.googleapis.com",
  ])
  service = each.value

  # The project is shared with other stacks: destroying this one must never switch an API off for them.
  disable_on_destroy = false
}

data "google_project" "this" {}
