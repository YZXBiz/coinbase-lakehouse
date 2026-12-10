# One service account per workload, each with only what it uses.
# Only bindings on principals created here: the project is shared, and destroying a binding on a
# shared principal could remove access another stack relies on.

resource "google_service_account" "ingester" {
  account_id   = "${var.prefix}-ingester"
  display_name = "Coinbase ingester (Cloud Run)"
}

resource "google_service_account" "spark" {
  account_id   = "${var.prefix}-spark"
  display_name = "Serverless Spark jobs"
}

resource "google_service_account" "composer" {
  account_id   = "${var.prefix}-composer"
  display_name = "Airflow (Composer) environment"
}

locals {
  project_roles = {
    ingester = [
      "roles/managedkafka.client",
      "roles/logging.logWriter",
      "roles/monitoring.metricWriter",
    ]
    spark = [
      "roles/dataproc.worker",
      "roles/managedkafka.client",
      "roles/biglake.editor",
      "roles/serviceusage.serviceUsageConsumer",
      "roles/bigquery.dataEditor",
      "roles/bigquery.jobUser",
      "roles/logging.logWriter",
      "roles/monitoring.metricWriter",
      "roles/datalineage.producer", # the jobs report lineage (lakehouse/lineage.py)
    ]
    composer = [
      "roles/composer.worker",
      "roles/dataproc.editor",
      "roles/bigquery.jobUser",
    ]
  }

  members = {
    ingester = google_service_account.ingester.member
    spark    = google_service_account.spark.member
    composer = google_service_account.composer.member
  }

  project_bindings = merge([
    for sa, roles in local.project_roles : {
      for role in roles : "${sa}/${role}" => { member = local.members[sa], role = role }
    }
  ]...)
}

resource "google_project_iam_member" "workloads" {
  for_each = local.project_bindings
  project  = var.project_id
  role     = each.value.role
  member   = each.value.member
}

# Spark reads and writes table files directly (end-user credential mode) and its own checkpoints.
resource "google_storage_bucket_iam_member" "spark_lake" {
  bucket = google_storage_bucket.lake.name
  role   = "roles/storage.objectUser"
  member = google_service_account.spark.member
}

resource "google_storage_bucket_iam_member" "spark_ops" {
  bucket = google_storage_bucket.ops.name
  role   = "roles/storage.objectUser"
  member = google_service_account.spark.member
}

# Airflow uploads nothing but must read job code locations it submits.
resource "google_storage_bucket_iam_member" "composer_ops" {
  bucket = google_storage_bucket.ops.name
  role   = "roles/storage.objectViewer"
  member = google_service_account.composer.member
}

# Airflow submits Spark batches that run as the Spark service account.
resource "google_service_account_iam_member" "composer_acts_as_spark" {
  service_account_id = google_service_account.spark.name
  role               = "roles/iam.serviceAccountUser"
  member             = google_service_account.composer.member
}

# Composer 3 requires its service agent to hold this on the environment's service account.
resource "google_service_account_iam_member" "composer_agent" {
  service_account_id = google_service_account.composer.name
  role               = "roles/composer.ServiceAgentV2Ext"
  member             = "serviceAccount:service-${data.google_project.this.number}@cloudcomposer-accounts.iam.gserviceaccount.com"
}
