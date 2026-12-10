# Lakehouse warehouse: every Iceberg data and metadata file lives here. The catalog is named after it.
resource "google_storage_bucket" "lake" {
  name                        = "${var.project_id}-${var.prefix}-warehouse"
  location                    = var.region
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  # The stack is meant to be torn down and replayed; production would set this to false.
  force_destroy = true

  # Iceberg owns file lifecycle (snapshot expiry, orphan removal). A bucket lifecycle rule
  # deleting files behind its back would corrupt tables, so there is deliberately none here.
}

# Code, streaming checkpoints and Spark event logs. Kept apart from the warehouse so table data never mixes with ops files.
resource "google_storage_bucket" "ops" {
  name                        = "${var.project_id}-${var.prefix}-ops"
  location                    = var.region
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = true

  lifecycle_rule {
    condition {
      age            = 14
      matches_prefix = ["spark-events/", "tmp/"]
    }
    action {
      type = "Delete"
    }
  }
}

resource "google_storage_bucket_object" "runtime_config" {
  bucket       = google_storage_bucket.ops.name
  name         = local.runtime_config_object
  content      = jsonencode(local.runtime_config)
  content_type = "application/json"
}
