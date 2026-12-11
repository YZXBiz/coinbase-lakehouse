resource "google_composer_environment" "main" {
  name   = "${var.prefix}-airflow"
  region = var.region

  config {
    environment_size = "ENVIRONMENT_SIZE_SMALL"

    software_config {
      image_version = var.composer_image_version

      # Env vars named AIRFLOW_VAR_* become Airflow Variables. Only the config's location goes here; the
      # config itself is a GCS object, so changing it never triggers a 10+ minute environment update.
      env_variables = {
        AIRFLOW_VAR_LAKEHOUSE_CONFIG_URI = "gs://${google_storage_bucket.ops.name}/${local.runtime_config_object}"
      }

      # Product DAGs read their inputs from the contracts' SQL (governance/contracts.py).
      pypi_packages = {
        sqlglot = ">=30"
      }

      airflow_config_overrides = {
        "core-dags_are_paused_at_creation" = "False"
        "core-max_active_runs_per_dag"     = "1"
      }
    }

    node_config {
      service_account = google_service_account.composer.email
    }
  }

  depends_on = [
    google_project_iam_member.workloads,
    google_service_account_iam_member.composer_agent,
  ]
}
