output "runtime_config" {
  description = "Deployment facts the Makefile and jobs read (also published to Airflow as a Variable)."
  value       = local.runtime_config
}

output "artifact_registry" {
  value = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.images.repository_id}"
}

output "composer_dag_prefix" {
  value = google_composer_environment.main.config[0].dag_gcs_prefix
}

output "composer_bucket" {
  description = "Composer creates this bucket itself and does not delete it with the environment; `make down` removes it."
  value       = split("/", trimprefix(google_composer_environment.main.config[0].dag_gcs_prefix, "gs://"))[0]
}

output "airflow_uri" {
  value = google_composer_environment.main.config[0].airflow_uri
}
