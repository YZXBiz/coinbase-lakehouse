# Iceberg REST catalog (BigLake / "Lakehouse runtime catalog"). Spark reads and writes through it;
# BigQuery queries the same tables as `project.catalog.namespace.table`.
resource "google_biglake_iceberg_catalog" "lake" {
  name         = google_storage_bucket.lake.name
  catalog_type = "CATALOG_TYPE_GCS_BUCKET"
  # End-user mode: each caller uses its own IAM access to the bucket. Simpler than credential vending,
  # and access stays visible in ordinary bucket IAM.
  credential_mode = "CREDENTIAL_MODE_END_USER"
  depends_on      = [google_project_service.apis]
}
