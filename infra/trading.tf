# The trading data product's source side: a Postgres database that a simulator trades against, captured by
# Debezium on Managed Kafka Connect into the same Kafka cluster as the market data.
#
#   trading worker pool -> Cloud SQL Postgres -> (logical decoding) -> Connect: Debezium -> trading.public.* topics
#                                    ^ Spark pipeline reconciles against it over JDBC (IAM auth)
#
# Off by default (var.cdc_enabled): Cloud SQL and the Connect cluster bill per hour while they exist.
#
# Network choice: public IP with no authorized networks and connector_enforcement = REQUIRED, so the instance
# accepts only Cloud SQL connector/proxy connections: IAM-authorized and TLS-encrypted. Private IP would need
# private services access (VPC peering), whose teardown is known to fail and hold the VPC; nothing here needs it.
# Connect workers reach the public IP through the VPC's Cloud NAT.
#
# Who authenticates how:
#   simulator    built-in user trading_app (owns the tables), password from Secret Manager
#   Debezium     IAM: the Managed Kafka service agent, as a Cloud SQL IAM user with REPLICATION
#   Spark        IAM: the Spark service account, as a Cloud SQL IAM user with SELECT
# The grants are SQL only the tables' owner can run, so the simulator applies them at start (trading/simulator.py).

locals {
  cdc       = var.cdc_enabled ? 1 : 0
  kafka_sa  = "service-${data.google_project.this.number}@gcp-sa-managedkafka.iam.gserviceaccount.com"
  trading_c = var.cdc_enabled ? google_sql_database_instance.trading[0].connection_name : ""
  # Cloud SQL IAM user names are the service account email without its domain suffix.
  db_user = {
    kafka = trimsuffix(local.kafka_sa, ".gserviceaccount.com")
    spark = trimsuffix(google_service_account.spark.email, ".gserviceaccount.com")
  }
  # The socket factory logs in with the batch's token; pgjdbc still insists on a password, which is ignored.
  source_jdbc_url = var.cdc_enabled ? join("", [
    "jdbc:postgresql:///trading?cloudSqlInstance=${local.trading_c}",
    "&socketFactory=com.google.cloud.sql.postgres.SocketFactory&enableIamAuth=true&sslmode=disable",
    "&user=${local.db_user.spark}&password=unused",
  ]) : ""
}

# --- PII tokenization key: always present, the pipeline refuses to run without it -------------------------

resource "google_secret_manager_secret" "pii_key" {
  secret_id = "${var.prefix}-pii-key"
  replication {
    auto {}
  }
  depends_on = [google_project_service.apis]
}

# Write-only: generated during apply and sent to Secret Manager, never stored in Terraform state.
# shortcut: destroying the stack destroys the key (and every token with it), fine while the lake goes too;
# a lake that outlives its stack needs prevent_destroy here and key rotation with re-tokenization.
ephemeral "random_password" "pii_key" {
  length  = 64
  special = false
}

resource "google_secret_manager_secret_version" "pii_key" {
  secret                 = google_secret_manager_secret.pii_key.id
  secret_data_wo         = ephemeral.random_password.pii_key.result
  secret_data_wo_version = 1 # bump to rotate
}

resource "google_secret_manager_secret_iam_member" "spark_pii_key" {
  secret_id = google_secret_manager_secret.pii_key.id
  role      = "roles/secretmanager.secretAccessor"
  member    = google_service_account.spark.member
}

# --- The trading database -------------------------------------------------------------------------------

# Instance names have been reported unusable for days after deletion; a suffix keeps `make down && make up` safe.
resource "random_id" "trading_db" {
  count       = local.cdc
  byte_length = 2
}

resource "google_sql_database_instance" "trading" {
  count               = local.cdc
  name                = "${var.prefix}-trading-${random_id.trading_db[0].hex}"
  database_version    = "POSTGRES_17"
  region              = var.region
  deletion_protection = false

  settings {
    tier              = "db-f1-micro" # shared core, ~$0.01/h: the simulator writes a few rows a second
    edition           = "ENTERPRISE"
    availability_type = "ZONAL"
    disk_type         = "PD_HDD"
    disk_size         = 10
    user_labels       = local.labels

    connector_enforcement = "REQUIRED"
    ip_configuration {
      ipv4_enabled = true
      ssl_mode     = "ENCRYPTED_ONLY"
    }

    database_flags {
      name  = "cloudsql.logical_decoding" # wal_level=logical, what Debezium's pgoutput needs
      value = "on"
    }
    database_flags {
      name  = "cloudsql.iam_authentication"
      value = "on"
    }

    # Point-in-time recovery is the source system's concern; the lake's own replay comes from Kafka and bronze.
    backup_configuration {
      enabled = false
    }
  }

  depends_on = [google_project_service.apis]
}

resource "google_sql_database" "trading" {
  count    = local.cdc
  name     = "trading"
  instance = google_sql_database_instance.trading[0].name
}

resource "google_secret_manager_secret" "trading_db_password" {
  count     = local.cdc
  secret_id = "${var.prefix}-trading-db-password"
  replication {
    auto {}
  }
  depends_on = [google_project_service.apis]
}

ephemeral "random_password" "trading_db" {
  length  = 32
  special = false
}

# The same ephemeral value goes to the database user and the secret in one apply; neither lands in state.
# If an apply fails between the two, they diverge: bump both *_wo_version values and apply again.
resource "google_sql_user" "trading_app" {
  count               = local.cdc
  name                = "trading_app"
  instance            = google_sql_database_instance.trading[0].name
  password_wo         = ephemeral.random_password.trading_db.result
  password_wo_version = 1 # bump together with the secret's version to rotate
  # Postgres refuses to drop a role that owns tables or holds grants; deleting the instance removes it anyway.
  deletion_policy = "ABANDON"
}

resource "google_secret_manager_secret_version" "trading_db_password" {
  count                  = local.cdc
  secret                 = google_secret_manager_secret.trading_db_password[0].id
  secret_data_wo         = ephemeral.random_password.trading_db.result
  secret_data_wo_version = 1
}

resource "google_sql_user" "iam" {
  for_each = var.cdc_enabled ? local.db_user : {}
  name     = each.value
  instance = google_sql_database_instance.trading[0].name
  type     = "CLOUD_IAM_SERVICE_ACCOUNT"
  # holds grants on the trading tables, so Postgres refuses DROP ROLE; the instance delete removes it
  deletion_policy = "ABANDON"
}

# --- IAM ------------------------------------------------------------------------------------------------

resource "google_service_account" "trading" {
  account_id   = "${var.prefix}-trading"
  display_name = "Trading simulator (Cloud Run worker pool)"
}

locals {
  # The Managed Kafka service agent is project-wide (other stacks' connectors run as it too), so its bindings
  # are added member by member, never authoritatively.
  cdc_bindings = var.cdc_enabled ? {
    "kafka/client"       = { member = "serviceAccount:${local.kafka_sa}", role = "roles/cloudsql.client" }
    "kafka/instanceUser" = { member = "serviceAccount:${local.kafka_sa}", role = "roles/cloudsql.instanceUser" }
    "spark/client"       = { member = google_service_account.spark.member, role = "roles/cloudsql.client" }
    "spark/instanceUser" = { member = google_service_account.spark.member, role = "roles/cloudsql.instanceUser" }
    "trading/client"     = { member = google_service_account.trading.member, role = "roles/cloudsql.client" }
    "trading/logWriter"  = { member = google_service_account.trading.member, role = "roles/logging.logWriter" }
  } : {}
}

resource "google_project_iam_member" "cdc" {
  for_each = local.cdc_bindings
  project  = var.project_id
  role     = each.value.role
  member   = each.value.member
}

resource "google_secret_manager_secret_iam_member" "trading_db_password" {
  count     = local.cdc
  secret_id = google_secret_manager_secret.trading_db_password[0].id
  role      = "roles/secretmanager.secretAccessor"
  member    = google_service_account.trading.member
}

# --- Debezium on Managed Kafka Connect ------------------------------------------------------------------

resource "google_managed_kafka_connect_cluster" "main" {
  count              = local.cdc
  connect_cluster_id = "${var.prefix}-connect"
  kafka_cluster      = google_managed_kafka_cluster.main.id
  location           = var.region

  capacity_config {
    vcpu_count   = 3
    memory_bytes = 3221225472
  }

  gcp_config {
    access_config {
      network_configs {
        primary_subnet = google_compute_subnetwork.main.id
      }
    }
  }
}

resource "google_managed_kafka_connector" "trading" {
  count           = local.cdc
  connector_id    = "trading-postgres"
  connect_cluster = google_managed_kafka_connect_cluster.main[0].connect_cluster_id
  location        = var.region

  # One connector definition for compose and the cloud; only how it reaches the database differs.
  configs = merge(jsondecode(file("${path.module}/../connect/trading-postgres.json")), {
    "database.dbname"         = "trading"
    "driver.cloudSqlInstance" = local.trading_c
    "driver.enableIamAuth"    = "true"
    "driver.ipTypes"          = "PUBLIC"
    "driver.sslmode"          = "disable" # the connector library encrypts; Postgres-level TLS would be double
  })

  # The publication and grants appear only once the simulator has started: until then the task fails, and
  # retries with backoff instead of staying failed.
  task_restart_policy {
    minimum_backoff = "60s"
    maximum_backoff = "1800s"
  }

  depends_on = [google_sql_database.trading, google_sql_user.iam, google_project_iam_member.cdc]
}

# --- The trading simulator ------------------------------------------------------------------------------

# A worker pool, not a service: the simulator serves no HTTP, it trades in a loop.
resource "google_cloud_run_v2_worker_pool" "trading" {
  count               = var.cdc_enabled && var.trading_image != "" ? 1 : 0
  name                = "${var.prefix}-trading"
  location            = var.region
  deletion_protection = false

  scaling {
    scaling_mode          = "MANUAL"
    manual_instance_count = 1
  }

  template {
    service_account = google_service_account.trading.email

    volumes {
      name = "cloudsql"
      cloud_sql_instance {
        instances = [local.trading_c]
      }
    }

    containers {
      image = var.trading_image

      resources {
        limits = {
          cpu    = "1"
          memory = "512Mi"
        }
      }

      volume_mounts {
        name       = "cloudsql"
        mount_path = "/cloudsql"
      }

      env {
        name  = "DATABASE_URL"
        value = "postgresql://trading_app@/trading?host=/cloudsql/${local.trading_c}"
      }
      env {
        name = "PGPASSWORD" # libpq reads it; the URL stays password-free
        value_source {
          secret_key_ref {
            secret  = google_secret_manager_secret.trading_db_password[0].secret_id
            version = "latest"
          }
        }
      }
      env {
        name  = "REPLICATION_USER"
        value = local.db_user.kafka
      }
      env {
        name  = "READER_USER"
        value = local.db_user.spark
      }
      env {
        name  = "PRODUCTS"
        value = var.products
      }
    }
  }

  depends_on = [
    google_sql_database.trading,
    google_sql_user.trading_app,
    google_sql_user.iam,
    google_secret_manager_secret_version.trading_db_password,
    google_secret_manager_secret_iam_member.trading_db_password,
    google_project_iam_member.cdc,
  ]
}
