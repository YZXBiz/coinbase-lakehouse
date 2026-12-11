variable "project_id" {
  description = "GCP project to deploy into. The project is shared, so every resource here is prefixed and labelled."
  type        = string
}

variable "region" {
  type    = string
  default = "us-central1"
}

variable "prefix" {
  description = "Name prefix for every resource, so this stack never collides with others in the project."
  type        = string
  default     = "lake"

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{1,14}$", var.prefix))
    error_message = "prefix must be 2-15 chars of lowercase letters, digits or hyphens, starting with a letter."
  }
}

variable "marts_image" {
  description = "Serverless Spark container image for the dbt marts job (make marts-image). Empty: the marts DAG skips."
  type        = string
  default     = ""
}

variable "ingester_image" {
  description = "Full Artifact Registry image reference for the ingester. Empty means the Cloud Run service is not created yet."
  type        = string
  default     = ""
}

variable "alert_email" {
  description = "Where alerts are sent. Empty means alert policies exist but notify nobody (incidents still show in the console)."
  type        = string
  default     = ""
}

variable "composer_image_version" {
  type    = string
  default = "composer-3-airflow-3.3.1-build.12"
}

variable "spark_runtime_version" {
  description = "Serverless Spark runtime. 4.0 is LTS and ships Spark 4.2 with the Iceberg catalog built in."
  type        = string
  default     = "4.0"
}

variable "products" {
  description = "Coinbase products to ingest. Two by default: the run is about the system, not data volume."
  type        = string
  default     = "BTC-USD,ETH-USD"
}

variable "stream_ttl_seconds" {
  description = "Maximum lifetime of one streaming batch; the supervisor DAG starts the next. Short by default to cap test spend."
  type        = number
  default     = 10800
}

variable "cdc_enabled" {
  description = "Create the trading source: Cloud SQL, Managed Kafka Connect with Debezium, the simulator. Bills per hour (~$0.4/h), so off unless asked for."
  type        = bool
  default     = false
}

variable "trading_image" {
  description = "Trading simulator image. Empty means the worker pool is not created yet (`make trading-image` builds it)."
  type        = string
  default     = ""
}
